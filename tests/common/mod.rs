//! Shared helpers for the database-backed suites (TESTING §1.3).
#![allow(dead_code)] // each test binary uses a subset

use chrono::{DateTime, NaiveDate, Utc};
use moneta::core::{self, Ctx, Partition, oracle::Model};
use moneta::model::Command;
use moneta::processor::{Applied, BatchError, Decoded, apply_batch};
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub const ADMIN_URL: &str = "postgres://postgres:postgres@localhost:15430/postgres";
pub const BROKERS: &str = "localhost:19092,localhost:29092,localhost:39092";

/// A database of its own, copied from a migrated template: no live processor or payout
/// worker ever sees it. Call `drop` at the end (a failed test leaks `t_*`; `fresh_db` sweeps them).
pub struct TestDb {
    /// Superuser: setup and assertions.
    pub pool: PgPool,
    /// Logged in as the least-privilege `moneta_processor` / `moneta_dispersions` (migration 0002).
    pub processor: PgPool,
    pub dispersions: PgPool,
    pub url: String,
    name: String,
}

pub async fn fresh_db() -> TestDb {
    let admin = moneta::db::pool(ADMIN_URL, 2, false).await.unwrap();
    // Template name follows the migrations, so a schema change builds a new one.
    let migrator = sqlx::migrate!();
    let sum = migrator.iter().fold(0u64, |h, m| {
        xxhash_rust::xxh3::xxh3_64_with_seed(&m.checksum, h)
    });
    let tpl = format!("moneta_tpl_{sum:016x}");
    let mut conn = admin.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(7171)")
        .execute(&mut *conn)
        .await
        .unwrap();
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)")
            .bind(&tpl)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    if !exists {
        // Leaked databases of earlier failed runs.
        let old: Vec<String> = sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE 't\\_%' OR datname LIKE 'moneta\\_tpl\\_%'")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        for d in old {
            sqlx::query(&format!("DROP DATABASE IF EXISTS \"{d}\" WITH (FORCE)"))
                .execute(&mut *conn)
                .await
                .unwrap();
        }
        sqlx::query(&format!("CREATE DATABASE \"{tpl}\""))
            .execute(&mut *conn)
            .await
            .unwrap();
        let p = moneta::db::pool(&db_url(&tpl), 1, false).await.unwrap();
        migrator.run(&p).await.unwrap();
        p.close().await;
    }
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{name}\" TEMPLATE \"{tpl}\""))
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_unlock(7171)")
        .execute(&mut *conn)
        .await
        .unwrap();
    let url = db_url(&name);
    TestDb {
        pool: moneta::db::pool(&url, 8, false).await.unwrap(),
        processor: moneta::db::pool(&role_url(&url, "moneta_processor"), 8, false)
            .await
            .unwrap(),
        dispersions: moneta::db::pool(&role_url(&url, "moneta_dispersions"), 8, false)
            .await
            .unwrap(),
        url,
        name,
    }
}

/// `url` with the session switched to `role` at connect, so the test runs with only its grants.
pub fn role_url(url: &str, role: &str) -> String {
    format!("{url}?options=-c%20role%3D{role}")
}

pub fn db_url(name: &str) -> String {
    format!("postgres://postgres:postgres@localhost:15430/{name}")
}

impl TestDb {
    pub async fn drop(self) {
        self.pool.close().await;
        self.processor.close().await;
        self.dispersions.close().await;
        let admin = moneta::db::pool(ADMIN_URL, 1, false).await.unwrap();
        sqlx::query(&format!(
            "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
            self.name
        ))
        .execute(&admin)
        .await
        .unwrap();
    }

    /// Empties the ledger tables and gives partition `p` to `me` at offset 0, `cerrado_hasta`.
    pub async fn reset(&self, p: i32, me: Uuid, cerrado_hasta: NaiveDate) {
        sqlx::query("TRUNCATE transactions, carries, payouts, conflictos, dispersions CASCADE")
            .execute(&self.pool)
            .await
            .unwrap();
        own(&self.pool, p, me, 0, cerrado_hasta).await;
    }
}

pub async fn own(pool: &PgPool, p: i32, me: Uuid, next: i64, cerrado_hasta: NaiveDate) {
    sqlx::query(
        "UPDATE partition_state SET owner=$2, next_offset=$3, cerrado_hasta=$4, last_procesada_en='-infinity',
                lease_until=now()+interval '1 hour' WHERE partition=$1",
    )
    .bind(p)
    .bind(me)
    .bind(next)
    .bind(cerrado_hasta)
    .execute(pool)
    .await
    .unwrap();
}

/// Feeds `msgs` (offsets from 0) through the real batch transaction, `batch` messages at a time.
/// `drop_cache_every`: forget the in-memory state after every n-th batch (forces a reload from SQL).
pub async fn feed(
    pool: &PgPool,
    me: Uuid,
    p: i32,
    msgs: &[(Command, DateTime<Utc>)],
    batch: usize,
    drop_cache_every: Option<usize>,
) {
    let mut next = 0i64;
    let mut cache: Option<Partition> = None;
    for (i, chunk) in msgs.chunks(batch).enumerate() {
        let decoded = chunk
            .iter()
            .enumerate()
            .map(|(j, (cmd, at))| Decoded {
                offset: (i * batch + j) as i64,
                log_ts: *at,
                cmd: cmd.clone(),
            })
            .collect();
        let a: Applied = apply_batch(pool, me, p, decoded, None, &mut next, &mut cache)
            .await
            .unwrap();
        assert!(a.halt.is_none(), "unexpected halt: {:?}", a.halt);
        if drop_cache_every.is_some_and(|n| (i + 1) % n == 0) {
            cache = None;
        }
    }
    assert_eq!(next, msgs.len() as i64);
}

pub async fn feed_one(
    pool: &PgPool,
    me: Uuid,
    p: i32,
    next: &mut i64,
    cache: &mut Option<Partition>,
    msgs: Vec<(Command, DateTime<Utc>)>,
) -> Result<Applied, BatchError> {
    let decoded = msgs
        .into_iter()
        .enumerate()
        .map(|(j, (cmd, at))| Decoded {
            offset: *next + j as i64,
            log_ts: at,
            cmd,
        })
        .collect();
    apply_batch(pool, me, p, decoded, None, next, cache).await
}

/// The pure run of a history: final partition state and the effects folded like db.rs.
pub fn pure(msgs: &[(Command, DateTime<Utc>)], start: NaiveDate) -> (Partition, Model) {
    let mut p = Partition::new(0, start.pred_opt().unwrap(), DateTime::<Utc>::MIN_UTC);
    let mut m = Model::default();
    for (i, (cmd, at)) in msgs.iter().enumerate() {
        m.fold(
            &core::apply(
                &mut p,
                cmd,
                Ctx {
                    offset: i as i64,
                    log_ts: *at,
                },
            )
            .unwrap(),
        );
    }
    (p, m)
}

/// Ledger, dispersions and carries as comparable text rows, ordered.
pub async fn dump(pool: &PgPool) -> Vec<String> {
    let mut out = vec![];
    for q in [
        "SELECT concat_ws('|', company_id, seq, procesada_en, transaction_id, tipo, monto_centavos, estado, motivo, saldo_total_resultante,
                ultima_transaccion_id, fecha_creacion, fecha_disponibilidad, fecha_efectiva, dispersion_ref, encode(payload_hash,'hex'), kafka_offset)
           FROM transactions ORDER BY company_id, seq",
        "SELECT concat_ws('|', dispersion_id, partition, fecha, estado, monto_centavos, transacciones, cargos_en_fecha_centavos, hasta_seq,
                prev_fecha, prev_hasta_seq, creada_en, cerrada_en, resuelta_en, payout_id) FROM dispersions ORDER BY dispersion_id",
        "SELECT concat_ws('|', 'carry', source, target, at_seq) FROM carries ORDER BY source",
        "SELECT concat_ws('|', 'payout', dispersion_id, proximo_intento_en) FROM payouts ORDER BY dispersion_id",
        "SELECT concat_ws('|', 'ps', next_offset, cerrado_hasta, last_procesada_en) FROM partition_state WHERE partition = 0",
    ] {
        out.extend(sqlx::query(q).fetch_all(pool).await.unwrap().iter().map(|r| r.get::<String, _>(0)));
    }
    out
}

/// Serves the real read API over `db` (no replicas: reads go to the primary) on a random port.
pub async fn serve_reads(db_url: &str) -> String {
    let db = moneta::db::Db::connect(db_url, &[], 8).await.unwrap();
    let app = moneta::http::App::new(BROKERS, db).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, moneta::http::router(app))
            .await
            .unwrap()
    });
    format!("http://{addr}")
}
