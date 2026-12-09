//! Pools, LSN-fenced replica reads (PLAN §3.6) and the processor's SQL (§3.3).
//! Every write transaction starts with its `SELECT … FOR UPDATE` (D5).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgRow};
use sqlx::{PgConnection, PgPool, Postgres, Row};
use uuid::Uuid;

use crate::core::{Company, Dsp, Effect, Known, LedgerRow};
use crate::model::{EstadoDsp, EstadoTx};

/// Bound on acquiring a replica connection and checking its replay position.
const REPLICA_FENCE_TIMEOUT: Duration = Duration::from_millis(150);
/// A replica that failed the fence in time is skipped for this long.
const REPLICA_BACKOFF: Duration = Duration::from_secs(5);
/// Bound on asking the primary for its WAL position; past it the last position seen is used.
const PRIMARY_LSN_TIMEOUT: Duration = Duration::from_millis(250);

pub struct Db {
    pub primary: PgPool,
    replicas: Vec<PgPool>,
    /// Per replica: unix millis until which it is skipped (0 = healthy).
    skip_until: Vec<AtomicU64>,
    rr: AtomicUsize,
    /// Last WAL position read from the primary: the fence while the primary is unreachable.
    last_lsn: std::sync::Mutex<Option<String>>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub async fn pool(url: &str, max: u32, read_role: bool) -> Result<PgPool> {
    let mut opts: PgConnectOptions = url.parse().context("database url")?;
    if read_role {
        opts = opts.options([("plan_cache_mode", "force_custom_plan")]);
    }
    Ok(PgPoolOptions::new()
        .max_connections(max)
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy_with(opts))
}

impl Db {
    pub async fn connect(primary: &str, replicas: &[String], max: u32) -> Result<Db> {
        let mut r = Vec::new();
        for url in replicas {
            r.push(pool(url, max, true).await?);
        }
        let skip_until = r.iter().map(|_| AtomicU64::new(0)).collect();
        Ok(Db {
            primary: pool(primary, max, false).await?,
            replicas: r,
            skip_until,
            rr: AtomicUsize::new(0),
            last_lsn: std::sync::Mutex::new(None),
        })
    }

    /// The primary's current WAL position: everything committed before this call is at or before it.
    pub async fn current_lsn(&self) -> Result<String> {
        Ok(sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
            .fetch_one(&self.primary)
            .await?)
    }

    /// Runs `f` on a replica that has replayed `lsn` (round-robin), retrying once on a
    /// replay-conflict cancel, falling back to the primary. Never returns data older than `lsn`.
    pub async fn read_at<T, F, Fut>(&self, lsn: &str, f: F) -> Result<T>
    where
        F: Fn(PoolConnection<Postgres>) -> Fut,
        Fut: Future<Output = sqlx::Result<T>>,
    {
        let n = self.replicas.len();
        let start = self.rr.fetch_add(1, Ordering::Relaxed);
        let mut conflict_retried = false;
        let mut i = 0;
        while i < n {
            let idx = (start + i) % n;
            i += 1;
            if self.skip_until[idx].load(Ordering::Relaxed) > now_ms() {
                continue;
            }
            let replica = &self.replicas[idx];
            // Acquire + fence are time-bounded so a frozen replica costs at most one timeout,
            // then is skipped for REPLICA_BACKOFF. The caller's query `f` is not bounded here.
            let fenced = tokio::time::timeout(REPLICA_FENCE_TIMEOUT, async {
                let mut conn = replica.acquire().await?;
                // A node promoted to primary is skipped here (it is reached through the primary pool).
                let fresh: bool = sqlx::query_scalar(
                    "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= $1::pg_lsn",
                )
                .bind(lsn)
                .fetch_one(&mut *conn)
                .await?;
                Ok::<_, sqlx::Error>(fresh.then_some(conn))
            })
            .await;
            let conn = match fenced {
                Ok(Ok(Some(conn))) => conn,
                Ok(Ok(None)) => continue, // lagging: normal, no backoff
                Ok(Err(_)) | Err(_) => {
                    metrics::counter!("moneta_replica_skipped_total").increment(1);
                    self.skip_until[idx].store(
                        now_ms() + REPLICA_BACKOFF.as_millis() as u64,
                        Ordering::Relaxed,
                    );
                    continue;
                }
            };
            match f(conn).await {
                Ok(v) => return Ok(v),
                Err(e) if is_replay_conflict(&e) && !conflict_retried => {
                    conflict_retried = true;
                    metrics::counter!("moneta_replica_conflict_total").increment(1);
                }
                Err(e) if is_replay_conflict(&e) => break,
                Err(e) => {
                    tracing::warn!(error = %e, "replica read failed");
                }
            }
        }
        metrics::counter!("moneta_read_primary_fallback_total").increment(1);
        Ok(f(self.primary.acquire().await?).await?)
    }

    /// `read_at` with a fresh fence. If the primary does not answer within PRIMARY_LSN_TIMEOUT
    /// (failover), the fence is the last position seen: every commit acknowledged before then
    /// is on the replicas (`remote_apply`), and no new commit can be acknowledged with no primary.
    // ponytail: two windows can miss a commit: one acked by a freshly promoted primary before this
    // gateway reaches it, and one acked while the primary answers slower than 250 ms. A cluster-wide
    // LSN source (e.g. a poller shared by all gateways) would close both.
    pub async fn read<T, F, Fut>(&self, f: F) -> Result<T>
    where
        F: Fn(PoolConnection<Postgres>) -> Fut,
        Fut: Future<Output = sqlx::Result<T>>,
    {
        let lsn = match tokio::time::timeout(PRIMARY_LSN_TIMEOUT, self.current_lsn()).await {
            Ok(Ok(lsn)) => {
                *self.last_lsn.lock().expect("poisoned") = Some(lsn.clone());
                lsn
            }
            Ok(Err(e)) => self.fallback_lsn(&e.to_string())?,
            Err(_) => self.fallback_lsn("timed out")?,
        };
        self.read_at(&lsn, f).await
    }

    fn fallback_lsn(&self, why: &str) -> Result<String> {
        metrics::counter!("moneta_read_lsn_fallback_total").increment(1);
        tracing::warn!(
            why,
            "primary WAL position unavailable; fencing at the last one seen"
        );
        self.last_lsn
            .lock()
            .expect("poisoned")
            .clone()
            .context("primary unreachable and no WAL position seen yet")
    }
}

fn is_replay_conflict(e: &sqlx::Error) -> bool {
    matches!(
        e.as_database_error().and_then(|d| d.code()).as_deref(),
        Some("40001" | "57P01" | "57P04")
    )
}

/// Monthly ledger partitions that start in the future.
/// The primary's last WAL archive attempt failed (`pg_stat_archiver`, readable by any role).
pub async fn wal_archive_failing(pool: &PgPool) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT coalesce(last_failed_time > coalesce(last_archived_time, '-infinity'), false) FROM pg_stat_archiver",
    )
    .fetch_one(pool)
    .await?)
}

pub async fn future_ledger_partitions(pool: &PgPool) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM partman.show_partitions('public.transactions') s,
                LATERAL partman.show_partition_info(s.partition_schemaname || '.' || s.partition_tablename) i
          WHERE i.child_start_time > now()",
    )
    .fetch_one(pool)
    .await?)
}

// ---------- processor: liveness, claim, release ----------

/// Heartbeat (lock-first) and the number of live processors.
pub async fn heartbeat(pool: &PgPool, me: Uuid) -> Result<i64> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO processors (id, heartbeat_at) VALUES ($1, now()) ON CONFLICT DO NOTHING",
    )
    .bind(me)
    .execute(&mut *tx)
    .await?;
    sqlx::query("SELECT 1 FROM processors WHERE id=$1 FOR UPDATE")
        .bind(me)
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE processors SET heartbeat_at=now() WHERE id=$1")
        .bind(me)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    sqlx::query("DELETE FROM processors WHERE heartbeat_at < now() - interval '1 hour'")
        .execute(pool)
        .await?;
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM processors WHERE heartbeat_at > now() - interval '10 seconds'",
    )
    .fetch_one(pool)
    .await?)
}

pub struct Claimed {
    pub partition: i32,
    pub next_offset: i64,
}

pub async fn claim(pool: &PgPool, me: Uuid, n: i64) -> Result<Vec<Claimed>> {
    let mut tx = pool.begin().await?;
    let free: Vec<i32> = sqlx::query_scalar(
        "SELECT partition FROM partition_state
          WHERE owner IS NULL OR lease_until < now()
          ORDER BY (owner IS NULL) DESC, partition
          LIMIT $1 FOR UPDATE SKIP LOCKED",
    )
    .bind(n)
    .fetch_all(&mut *tx)
    .await?;
    let rows = sqlx::query(
        "UPDATE partition_state SET owner=$1, lease_until=now()+interval '15 seconds'
          WHERE partition = ANY($2) RETURNING partition, next_offset",
    )
    .bind(me)
    .bind(&free)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(rows
        .iter()
        .map(|r| Claimed {
            partition: r.get(0),
            next_offset: r.get(1),
        })
        .collect())
}

pub async fn release(pool: &PgPool, me: Uuid, p: i32) -> Result<()> {
    let mut tx = pool.begin().await?;
    let owner: Option<Option<Uuid>> =
        sqlx::query_scalar("SELECT owner FROM partition_state WHERE partition=$1 FOR UPDATE")
            .bind(p)
            .fetch_optional(&mut *tx)
            .await?;
    if owner == Some(Some(me)) {
        sqlx::query(
            "UPDATE partition_state SET owner=NULL, lease_until='-infinity' WHERE partition=$1",
        )
        .bind(p)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Idle lease renewal. `false` = we no longer own it (or the offset moved): drop the partition.
pub async fn renew(pool: &PgPool, me: Uuid, p: i32, expected_offset: i64) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let row = lock_partition(&mut tx, p).await?;
    let ok = row.owner == Some(me) && row.next_offset == expected_offset;
    if ok {
        sqlx::query(
            "UPDATE partition_state SET lease_until=now()+interval '15 seconds' WHERE partition=$1",
        )
        .bind(p)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(ok)
}

pub struct PartitionRow {
    pub next_offset: i64,
    pub owner: Option<Uuid>,
    pub cerrado_hasta: NaiveDate,
    pub last_procesada_en: DateTime<Utc>,
}

pub async fn lock_partition(conn: &mut PgConnection, p: i32) -> Result<PartitionRow> {
    // '-infinity' does not fit chrono: clamp to the epoch.
    let r = sqlx::query(
        "SELECT next_offset, owner, cerrado_hasta, greatest(last_procesada_en, 'epoch')
           FROM partition_state WHERE partition=$1 FOR UPDATE",
    )
    .bind(p)
    .fetch_one(conn)
    .await?;
    Ok(PartitionRow {
        next_offset: r.get(0),
        owner: r.get(1),
        cerrado_hasta: r.get(2),
        last_procesada_en: r.get(3),
    })
}

// ---------- processor: state loading (under the partition lock, on the primary) ----------

pub async fn load_known(conn: &mut PgConnection, ids: &[Uuid]) -> Result<HashMap<Uuid, Known>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        "SELECT transaction_id, company_id, payload_hash, estado::text, motivo, saldo_total_resultante
           FROM transactions
          WHERE transaction_id = ANY($1) AND payload_hash IS NOT NULL
            AND procesada_en >= now() - interval '35 days'",
    )
    .bind(ids)
    .fetch_all(conn)
    .await?;
    rows.iter()
        .map(|r| {
            let hash: Vec<u8> = r.get(2);
            let estado: String = r.get(3);
            Ok((
                r.get(0),
                Known {
                    company_id: r.get(1),
                    payload_hash: hash
                        .try_into()
                        .map_err(|_| anyhow::anyhow!("bad stored hash"))?,
                    estado: EstadoTx::parse(&estado).context("estado")?,
                    motivo: r.get(4),
                    saldo_total_resultante: r.get(5),
                },
            ))
        })
        .collect()
}

pub const DSP_COLS: &str = "dispersion_id, company_id, partition, fecha, estado::text, monto_centavos, transacciones,
    cargos_en_fecha_centavos, hasta_seq, prev_fecha, prev_hasta_seq, creada_en, cerrada_en, resuelta_en, payout_id";

pub fn dsp_from_row(r: &PgRow) -> Result<Dsp> {
    let estado: String = r.get(4);
    let partition: i16 = r.get(2);
    Ok(Dsp {
        dispersion_id: r.get(0),
        company_id: r.get(1),
        partition: partition.into(),
        fecha: r.get(3),
        estado: EstadoDsp::parse(&estado).context("estado_dsp")?,
        monto: r.get(5),
        transacciones: r.get(6),
        cargos_en_fecha: r.get(7),
        hasta_seq: r.get(8),
        prev_fecha: r.get(9),
        prev_hasta_seq: r.get(10),
        creada_en: r.get(11),
        cerrada_en: r.get(12),
        resuelta_en: r.get(13),
        payout_id: r.get(14),
    })
}

/// Full state of companies not yet cached (PLAN §3.3 step 3).
pub async fn load_companies(
    conn: &mut PgConnection,
    ids: &[String],
) -> Result<BTreeMap<String, Company>> {
    let mut out: BTreeMap<String, Company> = ids
        .iter()
        .map(|c| (c.clone(), Company::default()))
        .collect();
    if ids.is_empty() {
        return Ok(out);
    }
    let latest = sqlx::query(
        "SELECT c, t.seq, t.saldo_total_resultante, t.ultima_transaccion_id
           FROM unnest($1::text[]) c
           CROSS JOIN LATERAL (SELECT seq, saldo_total_resultante, ultima_transaccion_id
                                 FROM transactions WHERE company_id = c ORDER BY seq DESC LIMIT 1) t",
    )
    .bind(ids)
    .fetch_all(&mut *conn)
    .await?;
    for r in &latest {
        let c = out.get_mut(&r.get::<String, _>(0)).expect("requested id");
        (c.seq, c.saldo, c.ultima_tx) = (r.get(1), r.get(2), r.get(3));
    }
    let dsps = sqlx::query(&format!(
        "SELECT {DSP_COLS} FROM dispersions WHERE company_id = ANY($1) AND estado IN ('proyectada','cerrada')"
    ))
    .bind(ids)
    .fetch_all(&mut *conn)
    .await?;
    for r in &dsps {
        let d = dsp_from_row(r)?;
        let c = out.get_mut(&d.company_id).expect("requested id");
        if d.estado == EstadoDsp::Proyectada {
            c.buckets.insert(d.fecha, d);
        } else {
            c.closed.insert(d.dispersion_id.clone(), d);
        }
    }
    let prev = sqlx::query(
        "SELECT DISTINCT ON (company_id) company_id, fecha, hasta_seq FROM dispersions
          WHERE company_id = ANY($1) AND hasta_seq IS NOT NULL ORDER BY company_id, fecha DESC",
    )
    .bind(ids)
    .fetch_all(&mut *conn)
    .await?;
    for r in &prev {
        out.get_mut(&r.get::<String, _>(0))
            .expect("requested id")
            .prev = (r.get(1), r.get(2));
    }
    Ok(out)
}

/// Dispersions referenced by resolutions (any estado: needed for same/opposite checks).
pub async fn load_dispersions(conn: &mut PgConnection, ids: &[String]) -> Result<Vec<Dsp>> {
    let rows = sqlx::query(&format!(
        "SELECT {DSP_COLS} FROM dispersions WHERE dispersion_id = ANY($1)"
    ))
    .bind(ids)
    .fetch_all(conn)
    .await?;
    rows.iter().map(dsp_from_row).collect()
}

/// Every company of the partition with an open bucket a `corte(fecha)` will close.
pub async fn corte_companies(
    conn: &mut PgConnection,
    p: i32,
    fecha: NaiveDate,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT DISTINCT company_id FROM dispersions WHERE partition=$1 AND estado='proyectada' AND fecha <= $2",
    )
    .bind(p as i16)
    .bind(fecha)
    .fetch_all(conn)
    .await?)
}

// ---------- processor: batch write ----------

pub struct BatchEnd {
    pub partition: i32,
    pub next_offset: i64,
    pub cerrado_hasta: NaiveDate,
    pub last_procesada_en: DateTime<Utc>,
}

/// Writes a batch's effects and the next offset in the caller's transaction (already locked).
pub async fn write_effects(conn: &mut PgConnection, fx: &[Effect], end: &BatchEnd) -> Result<()> {
    let rows: Vec<&LedgerRow> = fx
        .iter()
        .filter_map(|e| {
            if let Effect::Ledger(r) = e {
                Some(r)
            } else {
                None
            }
        })
        .collect();
    let mut dsps: BTreeMap<&str, &Dsp> = BTreeMap::new();
    for e in fx {
        if let Effect::Dispersion(d) = e {
            dsps.insert(&d.dispersion_id, d); // one absolute row per dispersion; last wins
        }
    }

    if !rows.is_empty() {
        sqlx::query(
            "INSERT INTO transactions (company_id, seq, procesada_en, transaction_id, tipo, monto_centavos, estado,
                 motivo, saldo_total_resultante, ultima_transaccion_id, fecha_creacion, fecha_disponibilidad,
                 fecha_efectiva, dispersion_ref, payload_hash, recibida_en, kafka_offset)
             SELECT a, b, c, d, e::tipo_tx, f, g::estado_tx, h, i, j, k, l, m, n, o, p, q
               FROM UNNEST($1::text[], $2::int8[], $3::timestamptz[], $4::uuid[], $5::text[], $6::int8[], $7::text[],
                           $8::text[], $9::int8[], $10::uuid[], $11::timestamptz[], $12::date[], $13::date[],
                           $14::text[], $15::bytea[], $16::timestamptz[], $17::int8[])
                    AS x(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q)",
        )
        .bind(rows.iter().map(|r| r.company_id.clone()).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.seq).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.procesada_en).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.transaction_id).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.tipo.as_str()).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.monto).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.estado.as_str()).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.motivo.clone()).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.saldo_total_resultante).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.ultima_transaccion_id).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.fecha_creacion).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.fecha_disponibilidad).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.fecha_efectiva).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.dispersion_ref.clone()).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.payload_hash.map(|h| h.to_vec())).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.recibida_en).collect::<Vec<_>>())
        .bind(rows.iter().map(|r| r.kafka_offset).collect::<Vec<_>>())
        .execute(&mut *conn)
        .await?;
    }

    if !dsps.is_empty() {
        let d: Vec<&Dsp> = dsps.into_values().collect();
        sqlx::query(
            "INSERT INTO dispersions (dispersion_id, company_id, partition, fecha, estado, monto_centavos, transacciones,
                 cargos_en_fecha_centavos, hasta_seq, prev_fecha, prev_hasta_seq, creada_en, cerrada_en, resuelta_en, payout_id)
             SELECT a, b, c, d, e::estado_dsp, f, g, h, i, j, k, l, m, n, o
               FROM UNNEST($1::text[], $2::text[], $3::int2[], $4::date[], $5::text[], $6::int8[], $7::int8[], $8::int8[],
                           $9::int8[], $10::date[], $11::int8[], $12::timestamptz[], $13::timestamptz[], $14::timestamptz[], $15::text[])
                    AS x(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o)
             ON CONFLICT (company_id, fecha) DO UPDATE SET
                 estado = EXCLUDED.estado, monto_centavos = EXCLUDED.monto_centavos,
                 transacciones = EXCLUDED.transacciones, cargos_en_fecha_centavos = EXCLUDED.cargos_en_fecha_centavos,
                 hasta_seq = EXCLUDED.hasta_seq, prev_fecha = EXCLUDED.prev_fecha, prev_hasta_seq = EXCLUDED.prev_hasta_seq,
                 cerrada_en = EXCLUDED.cerrada_en, resuelta_en = EXCLUDED.resuelta_en, payout_id = EXCLUDED.payout_id",
        )
        .bind(d.iter().map(|x| x.dispersion_id.clone()).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.company_id.clone()).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.partition as i16).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.fecha).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.estado.as_str()).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.monto).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.transacciones).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.cargos_en_fecha).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.hasta_seq).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.prev_fecha).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.prev_hasta_seq).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.creada_en).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.cerrada_en).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.resuelta_en).collect::<Vec<_>>())
        .bind(d.iter().map(|x| x.payout_id.clone()).collect::<Vec<_>>())
        .execute(&mut *conn)
        .await?;
    }

    for e in fx {
        match e {
            Effect::Carry {
                source,
                target,
                at_seq,
            } => {
                sqlx::query("UPDATE carries SET target=$2, at_seq=$3 WHERE target=$1")
                    .bind(source)
                    .bind(target)
                    .bind(at_seq)
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("INSERT INTO carries (target, source, at_seq) VALUES ($2, $1, $3)")
                    .bind(source)
                    .bind(target)
                    .bind(at_seq)
                    .execute(&mut *conn)
                    .await?;
            }
            Effect::Payout {
                dispersion_id,
                proximo_intento_en,
            } => {
                sqlx::query("INSERT INTO payouts (dispersion_id, proximo_intento_en) VALUES ($1, $2) ON CONFLICT DO NOTHING")
                    .bind(dispersion_id)
                    .bind(proximo_intento_en)
                    .execute(&mut *conn)
                    .await?;
            }
            Effect::Conflicto {
                transaction_id,
                company_id,
                payload_hash,
                recibida_en,
                kafka_offset,
            } => {
                sqlx::query("INSERT INTO conflictos VALUES ($1, $2, $3, $4, $5)")
                    .bind(transaction_id)
                    .bind(company_id)
                    .bind(payload_hash.to_vec())
                    .bind(recibida_en)
                    .bind(kafka_offset)
                    .execute(&mut *conn)
                    .await?;
                metrics::counter!("moneta_conflictos_total").increment(1);
            }
            _ => {}
        }
    }

    sqlx::query(
        "UPDATE partition_state SET next_offset=$2, cerrado_hasta=$3, last_procesada_en=$4,
                lease_until=now()+interval '15 seconds' WHERE partition=$1",
    )
    .bind(end.partition)
    .bind(end.next_offset)
    .bind(end.cerrado_hasta)
    .bind(end.last_procesada_en)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
