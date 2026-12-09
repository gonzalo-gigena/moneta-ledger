//! Processor role (PLAN §3.3): owns partitions through DB leases, applies batches of
//! consecutive offsets in one lock-first transaction that stores the next offset.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, Utc};
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Message, Timestamp};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Offset, TopicPartitionList};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::core::{self, Ctx, Effect};
use crate::db::{self, BatchEnd};
use crate::model::{
    Command, Decision, PARTITIONS, TOPIC_COMMANDS, TOPIC_DECISIONS, decode_command,
};

const BATCH_MAX: usize = 2_000;
const BATCH_WINDOW: Duration = Duration::from_millis(5);
const IDLE_RENEW: Duration = Duration::from_secs(5);
/// Above this many cached companies the partition cache is dropped and rebuilt from SQL on demand.
// ponytail: drop-all, not LRU; a hot partition past this pays one reload burst per overflow.
const CACHE_MAX_COMPANIES: usize = 20_000;

struct Shared {
    me: Uuid,
    pool: PgPool,
    brokers: String,
    decisions: FutureProducer,
}

pub async fn run(brokers: String, pool: PgPool) -> Result<()> {
    let me = Uuid::new_v4();
    tracing::info!(%me, "processor starting");
    let decisions = crate::producer(&brokers, 5_000)?;
    let shared = Arc::new(Shared {
        me,
        pool,
        brokers,
        decisions,
    });
    let mut owned: HashMap<i32, (CancellationToken, JoinHandle<()>)> = HashMap::new();
    let watch: Arc<BaseConsumer> = Arc::new(crate::kafka_config(&shared.brokers).create()?);
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    for round in 0u64.. {
        if round % 30 == 0 {
            // pg_partman keeps 3 future months; alert below 2 (PLAN §4).
            match db::future_ledger_partitions(&shared.pool).await {
                Ok(n) => metrics::gauge!("moneta_ledger_future_partitions").set(n as f64),
                Err(e) => tracing::warn!(error = %e, "partition count failed"),
            }
            // PLAN A14: 1 while the last WAL archive attempt failed (WAL piles up on the primary).
            match db::wal_archive_failing(&shared.pool).await {
                Ok(f) => metrics::gauge!("moneta_wal_archive_failing").set(f64::from(u8::from(f))),
                Err(e) => tracing::warn!(error = %e, "archiver status failed"),
            }
        }
        if round % 5 == 0 {
            // Seen from outside the owner, so a dead, stuck or unowned partition still shows up.
            if let Err(e) = partition_health(&shared.pool, &watch).await {
                tracing::warn!(error = %e, "partition health failed");
            }
        }
        owned.retain(|_, (_, h)| !h.is_finished());
        match rebalance(&shared, &mut owned).await {
            Ok(()) => {}
            Err(e) => tracing::warn!(error = %e, "heartbeat/claim failed"),
        }
        metrics::gauge!("moneta_partitions_owned").set(owned.len() as f64);
        tokio::select! {
            _ = &mut shutdown => break,
            _ = sleep(Duration::from_secs(2)) => {}
        }
    }
    tracing::info!("shutting down: releasing partitions");
    for (_, (tok, h)) in owned.drain() {
        tok.cancel();
        let _ = h.await;
    }
    Ok(())
}

/// Every 10 s, from every processor: per partition, messages in Kafka not yet applied
/// (`moneta_partition_backlog`), the stored offset (`moneta_partition_next_offset`) and whether a live lease covers it (`moneta_partition_unowned`).
async fn partition_health(pool: &PgPool, watch: &Arc<BaseConsumer>) -> Result<()> {
    let rows: Vec<(i32, i64, bool)> = sqlx::query_as(
        "SELECT partition, next_offset, owner IS NULL OR lease_until < now() FROM partition_state",
    )
    .fetch_all(pool)
    .await?;
    let watch = watch.clone();
    let highs = tokio::task::spawn_blocking(move || {
        (0..PARTITIONS)
            .map(|p| {
                watch
                    .fetch_watermarks(TOPIC_COMMANDS, p, Duration::from_secs(2))
                    .map(|(_, high)| (p, high))
            })
            .collect::<Result<HashMap<i32, i64>, _>>()
    })
    .await??;
    for (p, next, unowned) in rows {
        let label = p.to_string();
        if let Some(high) = highs.get(&p) {
            metrics::gauge!("moneta_partition_backlog", "partition" => label.clone())
                .set((high - next).max(0) as f64);
        }
        metrics::gauge!("moneta_partition_next_offset", "partition" => label.clone())
            .set(next as f64);
        metrics::gauge!("moneta_partition_unowned", "partition" => label)
            .set(f64::from(u8::from(unowned)));
    }
    Ok(())
}

async fn rebalance(
    s: &Arc<Shared>,
    owned: &mut HashMap<i32, (CancellationToken, JoinHandle<()>)>,
) -> Result<()> {
    let live = db::heartbeat(&s.pool, s.me).await?.max(1);
    let want = (PARTITIONS as i64 + live - 1) / live;
    let have = owned.len() as i64;
    if have < want {
        for c in db::claim(&s.pool, s.me, want - have).await? {
            tracing::info!(partition = c.partition, offset = c.next_offset, "claimed");
            let tok = CancellationToken::new();
            let h = tokio::spawn(partition_task(
                s.clone(),
                c.partition,
                c.next_offset,
                tok.clone(),
            ));
            owned.insert(c.partition, (tok, h));
        }
    } else if have > want {
        let mut ps: Vec<i32> = owned.keys().copied().collect();
        ps.sort_unstable_by(|a, b| b.cmp(a));
        for p in ps.into_iter().take((have - want) as usize) {
            tracing::info!(partition = p, "releasing surplus");
            owned[&p].0.cancel(); // the task releases after its in-flight batch
        }
    }
    Ok(())
}

enum Exit {
    /// Ownership lost (zombie check or lease taken): drop everything, do not release.
    Lost,
    Cancelled,
    /// Any error, including commit-uncertain: drop the cache and re-assign from the stored offset.
    Error(anyhow::Error),
    Halt(String),
}

async fn partition_task(s: Arc<Shared>, p: i32, mut next: i64, cancel: CancellationToken) {
    let mut state: Option<core::Partition> = None;
    loop {
        let exit = match consumer(&s.brokers, p, next) {
            Ok(c) => drive(&s, p, &c, &mut next, &mut state, &cancel).await,
            Err(e) => Exit::Error(e),
        };
        match exit {
            Exit::Lost => {
                tracing::warn!(partition = p, "ownership lost");
                return;
            }
            Exit::Cancelled => break,
            Exit::Error(e) => {
                tracing::warn!(partition = p, error = %e, "batch failed; dropping cache and re-assigning");
                state = None;
                sleep(Duration::from_millis(500)).await;
                match reread(&s, p).await {
                    Ok(Some(n)) => next = n,
                    Ok(None) => return,
                    Err(e) => tracing::warn!(partition = p, error = %e, "re-read failed"),
                }
            }
            Exit::Halt(reason) => {
                tracing::error!(partition = p, offset = next, %reason, "PARTITION HALTED");
                metrics::gauge!("moneta_partition_halted", "partition" => p.to_string()).set(1.0);
                // Keep the lease so nobody else loops on the same poison; wait for an operator
                // (who moves `next_offset` past the message: the renew below then fails and we let go).
                let lost = loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break false,
                        _ = sleep(IDLE_RENEW) => {
                            if !matches!(db::renew(&s.pool, s.me, p, next).await, Ok(true)) { break true; }
                        }
                    }
                };
                metrics::gauge!("moneta_partition_halted", "partition" => p.to_string()).set(0.0);
                if lost {
                    return;
                }
                break;
            }
        }
        if cancel.is_cancelled() {
            break;
        }
    }
    if let Err(e) = db::release(&s.pool, s.me, p).await {
        tracing::warn!(partition = p, error = %e, "release failed (lease will expire)");
    }
}

async fn reread(s: &Shared, p: i32) -> Result<Option<i64>> {
    let mut tx = s.pool.begin().await?;
    let row = db::lock_partition(&mut tx, p).await?;
    tx.commit().await?;
    Ok((row.owner == Some(s.me)).then_some(row.next_offset))
}

fn consumer(brokers: &str, p: i32, offset: i64) -> Result<StreamConsumer> {
    let c: StreamConsumer = crate::kafka_config(brokers)
        .set("group.id", "moneta-processor") // required by librdkafka; never joined (assign only)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error") // an offset outside retention halts, never skips
        .set("fetch.wait.max.ms", "5")
        .set("enable.partition.eof", "false")
        .create()?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(TOPIC_COMMANDS, p, Offset::Offset(offset))?;
    c.assign(&tpl)?;
    Ok(c)
}

fn is_out_of_range(e: &KafkaError) -> bool {
    matches!(
        e.rdkafka_error_code(),
        Some(RDKafkaErrorCode::AutoOffsetReset | RDKafkaErrorCode::OffsetOutOfRange)
    )
}

async fn drive(
    s: &Shared,
    p: i32,
    c: &StreamConsumer,
    next: &mut i64,
    state: &mut Option<core::Partition>,
    cancel: &CancellationToken,
) -> Exit {
    loop {
        let first = tokio::select! {
            _ = cancel.cancelled() => return Exit::Cancelled,
            r = timeout(IDLE_RENEW, c.recv()) => r,
        };
        let first = match first {
            Err(_) => match db::renew(&s.pool, s.me, p, *next).await {
                Ok(true) => continue,
                Ok(false) => return Exit::Lost,
                Err(e) => return Exit::Error(e),
            },
            Ok(Err(e)) if is_out_of_range(&e) => {
                return Exit::Halt(format!("offset {next} out of range: {e}"));
            }
            Ok(Err(e)) => return Exit::Error(e.into()),
            Ok(Ok(m)) => m,
        };
        let mut batch = vec![first];
        let deadline = Instant::now() + BATCH_WINDOW;
        while batch.len() < BATCH_MAX {
            match tokio::time::timeout_at(deadline, c.recv()).await {
                Err(_) => break,
                Ok(Ok(m)) => batch.push(m),
                Ok(Err(e)) if is_out_of_range(&e) => {
                    return Exit::Halt(format!("offset out of range: {e}"));
                }
                Ok(Err(e)) => return Exit::Error(e.into()),
            }
        }
        match process_batch(s, p, &batch, next, state).await {
            Ok(None) => {}
            Ok(Some(reason)) => return Exit::Halt(reason),
            Err(BatchError::Lost) => return Exit::Lost,
            Err(BatchError::Other(e)) => return Exit::Error(e),
        }
    }
}

pub enum BatchError {
    /// The partition row has another owner or a moved offset (zombie): nothing was written.
    Lost,
    Other(anyhow::Error),
}

impl std::fmt::Debug for BatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BatchError::Lost => f.write_str("Lost"),
            BatchError::Other(e) => write!(f, "Other({e:#})"),
        }
    }
}

impl<E: Into<anyhow::Error>> From<E> for BatchError {
    fn from(e: E) -> Self {
        BatchError::Other(e.into())
    }
}

pub struct Decoded {
    pub offset: i64,
    /// Kafka LogAppendTime.
    pub log_ts: DateTime<Utc>,
    pub cmd: Command,
}

/// Outcome of a committed (or empty) batch.
pub struct Applied {
    /// `Some(reason)`: the prefix is committed and the partition must halt at `*next` (poison).
    pub halt: Option<String>,
    pub effects: Vec<Effect>,
}

/// Returns `Some(reason)` when the partition must halt at `*next` (poison).
async fn process_batch(
    s: &Shared,
    p: i32,
    batch: &[BorrowedMessage<'_>],
    next: &mut i64,
    cache: &mut Option<core::Partition>,
) -> Result<Option<String>, BatchError> {
    // Decode up to the first poison message.
    let mut msgs = Vec::with_capacity(batch.len());
    let mut poison = None;
    for m in batch {
        if m.offset() < *next {
            continue; // already applied (cannot happen after a fresh assign; defensive)
        }
        let log_ts = match m.timestamp() {
            Timestamp::LogAppendTime(ms) => DateTime::<Utc>::from_timestamp_millis(ms),
            _ => None,
        };
        let decoded = log_ts
            .ok_or_else(|| "message without LogAppendTime".to_string())
            .and_then(|t| decode_command(m.payload().unwrap_or_default()).map(|cmd| (t, cmd)));
        match decoded {
            Ok((log_ts, cmd)) => msgs.push(Decoded {
                offset: m.offset(),
                log_ts,
                cmd,
            }),
            Err(reason) => {
                poison = Some((m.offset(), reason));
                break;
            }
        }
    }

    let a = apply_batch(&s.pool, s.me, p, msgs, poison, next, cache).await?;
    // After the commit (also for a committed prefix before a poison message).
    // Fire-and-forget so a slow decisions topic never stalls the partition; a lost publish is
    // covered by the gateway's fenced lookup.
    let decisions: Vec<_> = a
        .effects
        .into_iter()
        .filter_map(|e| match e {
            Effect::Decision(d) => Some(d),
            _ => None,
        })
        .collect();
    if !decisions.is_empty() {
        tokio::spawn(publish_decisions(s.decisions.clone(), decisions));
    }
    Ok(a.halt)
}

/// The lock-first batch transaction (PLAN §3.3), without Kafka: verifies ownership and offset,
/// loads state, applies `msgs` in order, writes effects + next offset, commits.
/// `poison` = a message that failed to decode right after `msgs`.
pub async fn apply_batch(
    pool: &PgPool,
    me: Uuid,
    p: i32,
    msgs: Vec<Decoded>,
    mut poison: Option<(i64, String)>,
    next: &mut i64,
    cache: &mut Option<core::Partition>,
) -> Result<Applied, BatchError> {
    let started = Instant::now();
    let mut tx = pool.begin().await?;
    let row = db::lock_partition(&mut tx, p).await?;
    if row.owner != Some(me) || row.next_offset != *next {
        *cache = None;
        return Err(BatchError::Lost);
    }
    let mut work = match cache.take() {
        Some(c) if c.cerrado_hasta == row.cerrado_hasta => c,
        _ => core::Partition::new(p, row.cerrado_hasta, row.last_procesada_en),
    };

    // Load, under the lock, everything the batch touches.
    let ids: Vec<Uuid> = msgs
        .iter()
        .filter_map(|m| match &m.cmd {
            Command::Transaccion(t) => Some(t.transaction_id),
            _ => None,
        })
        .collect();
    work.known = db::load_known(&mut tx, &ids).await?;
    let mut need: Vec<String> = Vec::new();
    let mut resolved: Vec<(String, String)> = Vec::new(); // (company, dispersion)
    let mut max_corte = None;
    for m in &msgs {
        match &m.cmd {
            Command::Transaccion(t) => need.push(t.company_id.clone()),
            Command::DispersionResuelta(r) => {
                need.push(r.company_id.clone());
                resolved.push((r.company_id.clone(), r.dispersion_id.clone()));
            }
            Command::Corte(c) => max_corte = max_corte.max(Some(c.fecha)),
        }
    }
    if let Some(d) = max_corte.filter(|d| *d > work.cerrado_hasta) {
        need.extend(db::corte_companies(&mut tx, p, d).await?);
    }
    need.sort_unstable();
    need.dedup();
    need.retain(|c| !work.companies.contains_key(c));
    work.companies
        .extend(db::load_companies(&mut tx, &need).await?);
    // Resolutions are looked up by their company, not by scanning every cached one.
    let missing: Vec<String> = resolved
        .iter()
        .filter(|(c, id)| {
            !work
                .companies
                .get(c)
                .is_some_and(|c| c.closed.contains_key(id))
        })
        .map(|(_, id)| id.clone())
        .collect();
    if !missing.is_empty() {
        for d in db::load_dispersions(&mut tx, &missing).await? {
            if let Some(c) = work.companies.get_mut(&d.company_id)
                && d.estado != crate::model::EstadoDsp::Proyectada
            {
                c.closed.insert(d.dispersion_id.clone(), d);
            }
        }
    }

    // Apply in offset order.
    let mut effects: Vec<Effect> = Vec::new();
    let mut end = BatchEnd {
        partition: p,
        next_offset: *next,
        cerrado_hasta: work.cerrado_hasta,
        last_procesada_en: work.last_procesada_en,
    };
    for m in &msgs {
        match core::apply(
            &mut work,
            &m.cmd,
            Ctx {
                offset: m.offset,
                log_ts: m.log_ts,
            },
        ) {
            Ok(fx) => {
                effects.extend(fx);
                end = BatchEnd {
                    partition: p,
                    next_offset: m.offset + 1,
                    cerrado_hasta: work.cerrado_hasta,
                    last_procesada_en: work.last_procesada_en,
                };
            }
            Err(core::Poison(reason)) => {
                poison = Some((m.offset, reason));
                break;
            }
        }
    }
    if let Some((off, _)) = &poison {
        end.next_offset = *off; // commit the prefix; halt at the poison message
    }
    if end.next_offset == *next {
        tx.rollback().await?;
    } else {
        db::write_effects(&mut tx, &effects, &end).await?;
        tx.commit().await?;
    }
    metrics::histogram!("moneta_batch_commit_seconds").record(started.elapsed().as_secs_f64());
    metrics::counter!("moneta_messages_applied_total").increment((end.next_offset - *next) as u64);
    if let Some(last) = msgs.last() {
        let lag = (Utc::now() - last.log_ts).num_milliseconds().max(0);
        metrics::gauge!("moneta_partition_lag_ms", "partition" => p.to_string()).set(lag as f64);
    }
    *next = end.next_offset;

    if let Some((_, reason)) = poison {
        *cache = None; // the working state may include the poison message's partial mutation
        return Ok(Applied {
            halt: Some(reason),
            effects,
        });
    }
    work.known.clear();
    // Bound the cache: a resolved dispersion only matters to a redelivered resolution, which
    // reloads it from SQL (above); past CACHE_MAX_COMPANIES the whole cache is rebuilt on demand.
    for (c, id) in &resolved {
        if let Some(c) = work.companies.get_mut(c)
            && c.closed
                .get(id)
                .is_some_and(|d| d.estado != crate::model::EstadoDsp::Cerrada)
        {
            c.closed.remove(id);
        }
    }
    if work.companies.len() > CACHE_MAX_COMPANIES {
        metrics::counter!("moneta_partition_cache_dropped_total").increment(1);
        *cache = None;
    } else {
        *cache = Some(work);
    }
    Ok(Applied {
        halt: None,
        effects,
    })
}

/// After the commit. A lost publish is covered by the gateway's fenced lookup at 950 ms.
async fn publish_decisions(producer: FutureProducer, decisions: Vec<Decision>) {
    let sends = decisions.iter().map(|d| {
        let producer = &producer;
        async move {
            let payload = serde_json::to_vec(d).expect("serializable");
            let key = d.transaction_id.to_string();
            let r = producer.send(FutureRecord::to(TOPIC_DECISIONS).key(&key).payload(&payload), Duration::from_secs(1)).await;
            if let Err((e, _)) = r {
                tracing::warn!(error = %e, transaction_id = %d.transaction_id, "decision publish failed");
            }
        }
    });
    futures::future::join_all(sends).await;
}
