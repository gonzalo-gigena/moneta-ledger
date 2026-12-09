//! L1: the real SQL against Postgres (TESTING §3). Each test gets its own database copied from a
//! migrated template, so the stack's processors and payout worker never see its rows.
//! Needs only the compose primary: `cargo test --test db -- --ignored`.

mod common;

use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use common::*;
use moneta::core::oracle::{Op, history};
use moneta::core::{self, Ctx, Dsp, Effect, Partition};
use moneta::db::{self, BatchEnd, DSP_COLS, dsp_from_row};
use moneta::model::{Command, CorteMsg, EstadoDsp, SCHEMA_V, Tipo, TxIn, TxMsg};
use moneta::processor::{BatchError, Decoded, apply_batch};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};
use sqlx::{PgPool, Row};
use uuid::Uuid;

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0..8usize, 0..3u8, 1..2000i64, -3..4i64).prop_map(|(company, tipo, monto, fe_days)| Op::Tx { company, tipo, monto, fe_days }),
        1 => (0..50usize).prop_map(|back| Op::Dup { back }),
        2 => prop_oneof![4 => Just(0u8), 1 => 1..3u8].prop_map(|skip| Op::Corte { skip }),
        2 => (0..10usize, any::<bool>()).prop_map(|(pick, pagada)| Op::Resolve { pick, pagada }),
        1 => (0..10usize).prop_map(|pick| Op::Redeliver { pick }),
    ]
}

fn today() -> NaiveDate {
    Utc::now().date_naive()
}

/// Histories start two days ago so every `procesada_en` lands in a premade ledger partition
/// and inside the 35-day dedup window.
fn start() -> NaiveDate {
    today() - TimeDelta::days(2)
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().unwrap()
}

fn tx_msg(
    id: u128,
    company: &str,
    tipo: Tipo,
    monto: i64,
    fd: NaiveDate,
    at: DateTime<Utc>,
) -> Command {
    let tx = TxIn {
        transaction_id: Uuid::from_u128(id),
        company_id: company.into(),
        tipo,
        monto_centavos: monto,
        fecha_creacion: at,
        fecha_disponibilidad: fd,
    };
    Command::Transaccion(TxMsg::new(&tx, at))
}

fn corte(fecha: NaiveDate, at: DateTime<Utc>) -> Command {
    Command::Corte(CorteMsg {
        v: SCHEMA_V,
        fecha,
        emitido_en: at,
    })
}

fn at(day: NaiveDate, ms: i64) -> DateTime<Utc> {
    day.and_hms_opt(1, 0, 0).unwrap().and_utc() + TimeDelta::milliseconds(ms)
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

fn cents(s: &str) -> i64 {
    let (neg, s) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
    let (int, dec) = s.split_once('.').expect("two decimals");
    let v = int.parse::<i64>().unwrap() * 100 + dec.parse::<i64>().unwrap();
    if neg { -v } else { v }
}

// ---------- D13: least-privilege roles (migration 0002) ----------

/// The roles can do their job (D1 feeds as `moneta_processor` and reads as `moneta_gateway`; the
/// payout tests run the worker as `moneta_dispersions`) and nothing outside it.
#[tokio::test]
#[ignore = "needs the compose primary"]
async fn d13_roles_cannot_write_outside_their_job() {
    let db = fresh_db().await;
    let gateway = db::pool(&role_url(&db.url, "moneta_gateway"), 1, false)
        .await
        .unwrap();
    for (pool, sql) in [
        (
            &gateway,
            "UPDATE partition_state SET next_offset = next_offset",
        ),
        (&gateway, "DELETE FROM transactions"),
        (&db.dispersions, "UPDATE dispersions SET estado = estado"),
        (&db.dispersions, "DELETE FROM payouts"),
        (&db.processor, "DELETE FROM transactions"),
        (&db.processor, "UPDATE payouts SET intentos = intentos"),
    ] {
        let e = sqlx::query(sql).execute(pool).await.unwrap_err();
        assert!(e.to_string().contains("permission denied"), "{sql}: {e}");
    }
    assert!(db::future_ledger_partitions(&db.processor).await.unwrap() >= 2);
    gateway.close().await;
    db.drop().await;
}

// ---------- D1: what the processor writes and what the report selects == the pure oracle ----------

/// `open_issues`: also assert the two properties that fail today (TESTING §10 decisions 2 and 3).
async fn d1_case(
    db: &TestDb,
    base: &str,
    http: &reqwest::Client,
    ops: &[Op],
    batch: usize,
    open_issues: bool,
) {
    let me = Uuid::new_v4();
    let msgs = history(ops, start());
    db.reset(0, me, start().pred_opt().unwrap()).await;
    feed(&db.processor, me, 0, &msgs, batch, None).await;
    let (p, model) = pure(&msgs, start());

    // stored state == the folded pure effects
    type Row = (
        String,
        i64,
        Uuid,
        i64,
        i64,
        Option<NaiveDate>,
        Option<String>,
    );
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT company_id, seq, transaction_id, monto_centavos, saldo_total_resultante, fecha_efectiva, dispersion_ref FROM transactions ORDER BY company_id, seq",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let mut want: Vec<_> = model
        .rows
        .iter()
        .map(|r| {
            (
                r.company_id.clone(),
                r.seq,
                r.transaction_id,
                r.monto,
                r.saldo_total_resultante,
                r.fecha_efectiva,
                r.dispersion_ref.clone(),
            )
        })
        .collect();
    want.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    assert_eq!(rows, want, "ledger rows");
    let dsps: Vec<Dsp> = sqlx::query(&format!(
        "SELECT {DSP_COLS} FROM dispersions ORDER BY dispersion_id"
    ))
    .fetch_all(&db.pool)
    .await
    .unwrap()
    .iter()
    .map(|r| dsp_from_row(r).unwrap())
    .collect();
    assert_eq!(
        dsps,
        model.dsp.values().cloned().collect::<Vec<_>>(),
        "dispersions"
    );
    let carries: BTreeMap<String, (String, i64)> =
        sqlx::query_as::<_, (String, String, i64)>("SELECT source, target, at_seq FROM carries")
            .fetch_all(&db.pool)
            .await
            .unwrap()
            .into_iter()
            .map(|(s, t, a)| (s, (t, a)))
            .collect();
    assert_eq!(carries, model.carries, "carries (flattened in SQL)");
    assert!(
        carries.values().all(|(t, _)| !carries.contains_key(t)),
        "carry chains are one level deep"
    );

    // the report of every dispersion
    let n = p.n();
    for d in model.dsp.values() {
        let url = format!(
            "{base}/v1/companies/{}/dispersions/{}/report.csv",
            d.company_id, d.dispersion_id
        );
        let r = http.get(&url).send().await.unwrap();
        assert_eq!(r.status(), 200, "{url}");
        let header = cents(r.headers()["x-monto-total"].to_str().unwrap());
        let body = r.text().await.unwrap();
        let mut got: Vec<(String, i64)> = body
            .lines()
            .skip(1)
            .map(|l| {
                let f: Vec<&str> = l.split(',').collect();
                (f[0].to_owned(), cents(f[2]))
            })
            .collect();
        let unpaid = matches!(d.estado, EstadoDsp::Omitida | EstadoDsp::Fallida);
        if unpaid && !open_issues {
            continue; // decision 3: flattening re-points their carried-in members away
        }
        assert_eq!(
            got.iter().map(|x| x.1).sum::<i64>(),
            header,
            "Σ csv == X-Monto-Total for {} ({:?})",
            d.dispersion_id,
            d.estado
        );
        let paid = matches!(d.estado, EstadoDsp::Cerrada | EstadoDsp::Pagada);
        if paid || (open_issues && d.estado == EstadoDsp::Proyectada) {
            let mut members: Vec<&Dsp> = model
                .carries
                .iter()
                .filter(|(_, (t, _))| t == &d.dispersion_id)
                .map(|(s, _)| &model.dsp[s])
                .collect();
            members.push(d);
            let mut want: Vec<(String, i64)> = members
                .iter()
                .flat_map(|x| model.own_rows(x, n))
                .map(|r| (r.transaction_id.to_string(), r.tipo.sign() * r.monto))
                .collect();
            got.sort();
            want.sort();
            assert_eq!(
                got, want,
                "report rows of {} ({:?})",
                d.dispersion_id, d.estado
            );
            assert_eq!(
                header, d.monto,
                "report total == dispersion monto for {}",
                d.dispersion_id
            );
        }
    }
}

#[test]
#[ignore = "needs the compose primary"]
fn d1_sql_matches_oracle() {
    let rt = rt();
    let db = rt.block_on(fresh_db());
    let base = rt.block_on(serve_reads(&role_url(&db.url, "moneta_gateway")));
    let http = reqwest::Client::new();
    let mut runner = TestRunner::new(Config {
        cases: std::env::var("D1_CASES").map_or(30, |v| v.parse().unwrap()),
        failure_persistence: None,
        ..Config::default()
    });
    let result = runner.run(
        &(prop::collection::vec(op(), 1..80), 1..8usize),
        |(ops, batch)| {
            rt.block_on(d1_case(&db, &base, &http, &ops, batch, false));
            Ok(())
        },
    );
    rt.block_on(db.drop());
    result.unwrap();
}

/// FAILS until TESTING §10 decisions 2 and 3 are made: an open bucket's report total equals its
/// `monto` even right after an omitida carry, and an unpaid dispersion's CSV sums to its header.
#[test]
#[ignore = "needs the compose primary; known failure (TESTING §10)"]
fn d1_open_issues_report_total_equals_monto() {
    let rt = rt();
    let db = rt.block_on(fresh_db());
    let base = rt.block_on(serve_reads(&role_url(&db.url, "moneta_gateway")));
    let http = reqwest::Client::new();
    let mut runner = TestRunner::new(Config {
        cases: 30,
        failure_persistence: None,
        ..Config::default()
    });
    let result = runner.run(
        &(prop::collection::vec(op(), 1..80), 1..8usize),
        |(ops, batch)| {
            rt.block_on(d1_case(&db, &base, &http, &ops, batch, true));
            Ok(())
        },
    );
    rt.block_on(db.drop());
    result.unwrap();
}

// ---------- D11: state reloaded from SQL behaves exactly like the in-memory cache ----------

#[test]
#[ignore = "needs the compose primary"]
fn d11_reload_fidelity() {
    let rt = rt();
    let db = rt.block_on(fresh_db());
    let mut runner = TestRunner::new(Config {
        cases: 20,
        failure_persistence: None,
        ..Config::default()
    });
    let result = runner.run(
        &(prop::collection::vec(op(), 1..80), 1..6usize),
        |(ops, batch)| {
            rt.block_on(async {
                let msgs = history(&ops, start());
                let me = Uuid::new_v4();
                db.reset(0, me, start().pred_opt().unwrap()).await;
                feed(&db.pool, me, 0, &msgs, batch, None).await;
                let cached = dump(&db.pool).await;
                db.reset(0, me, start().pred_opt().unwrap()).await;
                feed(&db.pool, me, 0, &msgs, batch, Some(1)).await;
                assert_eq!(dump(&db.pool).await, cached);
            });
            Ok(())
        },
    );
    rt.block_on(db.drop());
    result.unwrap();
}

// ---------- D2: report pages use index range scans ----------

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn d2_report_plans_use_indexes() {
    let db = fresh_db().await;
    sqlx::query(
        "INSERT INTO transactions (company_id, seq, procesada_en, transaction_id, tipo, monto_centavos, estado,
                saldo_total_resultante, ultima_transaccion_id, fecha_creacion, fecha_disponibilidad, fecha_efectiva, kafka_offset)
         SELECT 'cmp_' || (g % 20), g / 20 + 1, now(), gen_random_uuid(), 'cargo', 100, 'aplicada', 0, gen_random_uuid(),
                now(), current_date + (g % 30), current_date + (g % 30), g
           FROM generate_series(0, 99999) g",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE transactions")
        .execute(&db.pool)
        .await
        .unwrap();
    let mut c = db.pool.acquire().await.unwrap();
    sqlx::query("SET enable_seqscan = off")
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query("SET plan_cache_mode = force_custom_plan")
        .execute(&mut *c)
        .await
        .unwrap();
    let t = today();
    let plan = |rows: Vec<sqlx::postgres::PgRow>| {
        rows.iter()
            .map(|r| r.get::<String, _>(0))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let b = plan(
        sqlx::query(&format!("EXPLAIN {}", moneta::report::B_PAGE_SQL))
            .bind("cmp_3")
            .bind(t)
            .bind(t + TimeDelta::days(10))
            .bind(4000i64)
            .bind(t)
            .bind(0i64)
            .fetch_all(&mut *c)
            .await
            .unwrap(),
    );
    let a = plan(
        sqlx::query(&format!("EXPLAIN {}", moneta::report::A_PAGE_SQL))
            .bind("cmp_3")
            .bind(1000i64)
            .bind(3000i64)
            .bind(t + TimeDelta::days(20))
            .fetch_all(&mut *c)
            .await
            .unwrap(),
    );
    for (name, p) in [("B", &b), ("A", &a)] {
        assert!(!p.contains("Seq Scan"), "part {name} plan:\n{p}");
        assert!(p.contains("Index"), "part {name} plan:\n{p}");
    }
    drop(c);
    db.drop().await;
}

// ---------- D3, D4: the batch transaction's guards ----------

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn d3_zombie_and_moved_offset_write_nothing() {
    let db = fresh_db().await;
    let (me, zombie) = (Uuid::new_v4(), Uuid::new_v4());
    db.reset(0, me, start().pred_opt().unwrap()).await;
    let msg = vec![(
        tx_msg(1, "cmp_a", Tipo::Cargo, 10, start(), at(start(), 0)),
        at(start(), 0),
    )];
    let (mut next, mut cache) = (0, None);
    assert!(
        matches!(
            feed_one(&db.pool, zombie, 0, &mut next, &mut cache, msg.clone()).await,
            Err(BatchError::Lost)
        ),
        "other owner"
    );
    let (mut next, mut cache) = (5, Some(Partition::new(0, start(), Utc::now())));
    assert!(
        matches!(
            feed_one(&db.pool, me, 0, &mut next, &mut cache, msg).await,
            Err(BatchError::Lost)
        ),
        "moved offset"
    );
    assert!(cache.is_none(), "a lost batch drops the cache");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM transactions").await,
        0
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT next_offset FROM partition_state WHERE partition=0"
        )
        .await,
        0
    );
    db.drop().await;
}

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn d4_double_write_fails_on_primary_key() {
    let db = fresh_db().await;
    let me = Uuid::new_v4();
    db.reset(0, me, start().pred_opt().unwrap()).await;
    let mut p = Partition::new(0, start().pred_opt().unwrap(), DateTime::<Utc>::MIN_UTC);
    let fx = core::apply(
        &mut p,
        &tx_msg(1, "cmp_a", Tipo::Cargo, 10, start(), at(start(), 0)),
        Ctx {
            offset: 0,
            log_ts: at(start(), 0),
        },
    )
    .unwrap();
    let end = BatchEnd {
        partition: 0,
        next_offset: 1,
        cerrado_hasta: p.cerrado_hasta,
        last_procesada_en: p.last_procesada_en,
    };
    let mut tx = db.pool.begin().await.unwrap();
    db::lock_partition(&mut tx, 0).await.unwrap();
    db::write_effects(&mut tx, &fx, &end).await.unwrap();
    tx.commit().await.unwrap();
    let end2 = BatchEnd {
        next_offset: 2,
        ..end
    };
    let mut tx = db.pool.begin().await.unwrap();
    db::lock_partition(&mut tx, 0).await.unwrap();
    assert!(
        db::write_effects(&mut tx, &fx, &end2).await.is_err(),
        "re-applying the same rows must fail"
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM transactions").await,
        1
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT next_offset FROM partition_state WHERE partition=0"
        )
        .await,
        1
    );
    db.drop().await;
}

// ---------- D5: dedup through the real load_known ----------

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn d5_dedup_and_conflicts() {
    let db = fresh_db().await;
    let me = Uuid::new_v4();
    let s = start();
    db.reset(0, me, s.pred_opt().unwrap()).await;
    let (mut next, mut cache) = (0, None);
    let t = at(s, 0);
    feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![
            (tx_msg(1, "cmp_a", Tipo::Cargo, 100, s, t), t),
            (tx_msg(2, "cmp_a", Tipo::Devolucion, 40, s, t), t),
        ],
    )
    .await
    .unwrap();
    cache = None; // force the dedup set to come from SQL
    let dup = feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![(tx_msg(1, "cmp_a", Tipo::Cargo, 100, s, t), t)],
    )
    .await
    .unwrap();
    assert!(
        dup.effects.is_empty(),
        "identical redelivery is silent: {:?}",
        dup.effects
    );
    // same id, different payload: a cargo is recorded in conflictos, a refund re-sends the stored decision
    feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![(tx_msg(1, "cmp_a", Tipo::Cargo, 999, s, t), t)],
    )
    .await
    .unwrap();
    let stored = match &tx_msg(2, "cmp_a", Tipo::Devolucion, 40, s, t) {
        Command::Transaccion(m) => m.payload_hash.clone(),
        _ => unreachable!(),
    };
    let r = feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![(tx_msg(2, "cmp_a", Tipo::Devolucion, 41, s, t), t)],
    )
    .await
    .unwrap();
    let decision = r
        .effects
        .iter()
        .find_map(|e| {
            if let Effect::Decision(d) = e {
                Some(d)
            } else {
                None
            }
        })
        .expect("stored decision re-sent");
    assert_eq!(
        (decision.estado.as_str(), decision.payload_hash.as_str()),
        ("aceptada", stored.as_str()),
        "gateway compares this hash → 409"
    );
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM transactions").await,
        2
    );
    assert_eq!(count(&db.pool, "SELECT count(*) FROM conflictos").await, 2);
    db.drop().await;
}

// ---------- P5 / C11: future corte is skipped; poison halts at its offset after committing the prefix ----------

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn p5_poison_commits_prefix_and_halts_at_offset() {
    let db = fresh_db().await;
    let me = Uuid::new_v4();
    let s = start();
    db.reset(0, me, s.pred_opt().unwrap()).await;
    let (mut next, mut cache) = (0, None);
    let t = at(s, 0);
    // C11 (TESTING §10.1 option b): a corte dated after its log date is ignored, not poison
    let future = corte(s + TimeDelta::days(1), t);
    let r = feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![
            (tx_msg(1, "cmp_a", Tipo::Cargo, 10, s, t), t),
            (tx_msg(2, "cmp_a", Tipo::Cargo, 10, s, t), t),
            (future, t),
            (tx_msg(3, "cmp_a", Tipo::Cargo, 10, s, t), t),
        ],
    )
    .await
    .unwrap();
    assert!(r.halt.is_none(), "{:?}", r.halt);
    assert_eq!(next, 4, "the future corte's offset is consumed");
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM transactions").await,
        3
    );
    assert_eq!(
        count(
            &db.pool,
            "SELECT next_offset FROM partition_state WHERE partition=0"
        )
        .await,
        4
    );
    // undecodable message right after a good one (the decode step hands it over as `poison`)
    let d = vec![Decoded {
        offset: 4,
        log_ts: t,
        cmd: tx_msg(4, "cmp_a", Tipo::Cargo, 10, s, t),
    }];
    let r = apply_batch(
        &db.pool,
        me,
        0,
        d,
        Some((5, "bad json".into())),
        &mut next,
        &mut cache,
    )
    .await
    .unwrap();
    assert_eq!(
        (r.halt.as_deref(), next),
        (Some("bad json"), 5),
        "halts AT the poison offset"
    );
    assert!(cache.is_none());
    assert_eq!(
        count(&db.pool, "SELECT count(*) FROM transactions").await,
        4
    );
    db.drop().await;
}

// ---------- P8: corte closes idle companies (loaded from SQL) over several dates ----------

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn p8_idle_company_multi_date_catch_up() {
    let db = fresh_db().await;
    let me = Uuid::new_v4();
    let s = start();
    db.reset(0, me, s.pred_opt().unwrap()).await;
    let (mut next, mut cache) = (0, None);
    let t = at(s, 0);
    feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![
            (tx_msg(1, "cmp_idle", Tipo::Cargo, 500, s, t), t),
            (
                tx_msg(2, "cmp_later", Tipo::Cargo, 300, s + TimeDelta::days(2), t),
                t,
            ),
            (tx_msg(3, "cmp_neg", Tipo::Contracargo, 70, s, t), t),
        ],
    )
    .await
    .unwrap();
    cache = None; // the corte batch touches none of them: they must come from SQL
    let d = s + TimeDelta::days(2);
    feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![(corte(d, at(d, 0)), at(d, 0))],
    )
    .await
    .unwrap();
    let estados: Vec<(String, String, i64)> = sqlx::query_as("SELECT dispersion_id, estado::text, monto_centavos FROM dispersions ORDER BY dispersion_id").fetch_all(&db.pool).await.unwrap();
    let f = |x: NaiveDate| x.format("%Y%m%d").to_string();
    let mut want = vec![
        (format!("dsp_{}_cmp_idle", f(s)), "cerrada".into(), 500),
        (format!("dsp_{}_cmp_later", f(d)), "cerrada".into(), 300),
        (format!("dsp_{}_cmp_neg", f(s)), "omitida".into(), -70),
        (
            format!("dsp_{}_cmp_neg", f(s + TimeDelta::days(1))),
            "omitida".into(),
            -70,
        ),
        (format!("dsp_{}_cmp_neg", f(d)), "omitida".into(), -70),
        (
            format!("dsp_{}_cmp_neg", f(d + TimeDelta::days(1))),
            "proyectada".into(),
            -70,
        ),
    ];
    want.sort();
    assert_eq!(estados, want);
    assert_eq!(count(&db.pool, "SELECT count(*) FROM payouts").await, 2);
    assert_eq!(count(&db.pool, "SELECT (cerrado_hasta - '2000-01-01'::date)::int8 FROM partition_state WHERE partition=0").await, (d - NaiveDate::from_ymd_opt(2000, 1, 1).unwrap()).num_days());
    db.drop().await;
}

// ---------- D12: the balance split does not depend on the session time zone ----------

#[tokio::test]
#[ignore = "needs the compose primary"]
async fn d12_balance_is_utc_whatever_the_session_timezone() {
    let db = fresh_db().await;
    let me = Uuid::new_v4();
    let t = today();
    db.reset(0, me, t.pred_opt().unwrap()).await;
    let (mut next, mut cache) = (0, None);
    let now = Utc::now();
    feed_one(
        &db.pool,
        me,
        0,
        &mut next,
        &mut cache,
        vec![
            (tx_msg(1, "cmp_a", Tipo::Cargo, 1000, t, now), now),
            (
                tx_msg(2, "cmp_a", Tipo::Cargo, 300, t + TimeDelta::days(1), now),
                now,
            ),
        ],
    )
    .await
    .unwrap();
    // a zone whose local date differs from the UTC date right now
    let tz = if now.format("%H").to_string().parse::<u32>().unwrap() >= 12 {
        "Pacific/Kiritimati"
    } else {
        "Etc/GMT+12"
    };
    let mut c = db.pool.acquire().await.unwrap();
    sqlx::query(&format!("SET timezone = '{tz}'"))
        .execute(&mut *c)
        .await
        .unwrap();
    let local: NaiveDate = sqlx::query_scalar("SELECT CURRENT_DATE")
        .fetch_one(&mut *c)
        .await
        .unwrap();
    assert_ne!(
        local, t,
        "the zone must shift the date, or the test proves nothing"
    );
    let r = sqlx::query(moneta::http::BALANCE_SQL)
        .bind("cmp_a")
        .fetch_one(&mut *c)
        .await
        .unwrap();
    assert_eq!(
        (r.get::<i64, _>(0), r.get::<i64, _>(3)),
        (1300, 300),
        "total, pendiente under {tz}"
    );
    drop(c);
    db.drop().await;
}

// ---------- D6–D10: the payout worker against fake APIs and a real database ----------

mod payouts {
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::{NaiveDate, TimeDelta, Utc};
    use moneta::dispersions::{Apis, Worker};
    use moneta::model::{Command, decode_command, dispersion_id, partition_for};
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::consumer::{Consumer, StreamConsumer};
    use rdkafka::message::Message;
    use rdkafka::{ClientConfig, Offset, TopicPartitionList};
    use serde_json::{Value, json};
    use sqlx::{PgPool, Row};
    use uuid::Uuid;
    use wiremock::matchers::{body_partial_json, body_string, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::common::*;

    const GOOD_CLABE: &str = "012180001234567899";

    fn worker(pool: &PgPool, apis: &str, brokers: &str, topic: &str) -> Arc<Worker> {
        // A dead broker makes every publish fail after the latch: enough for DB-level assertions.
        let producer = moneta::producer(brokers, 300).unwrap();
        Arc::new(Worker::new(
            Uuid::new_v4(),
            pool.clone(),
            producer,
            Apis::new(apis.into(), apis.into()).unwrap(),
            topic,
        ))
    }

    fn dead(pool: &PgPool, apis: &str) -> Arc<Worker> {
        worker(pool, apis, "127.0.0.1:9", "unused")
    }

    /// A `cerrada` dispersion with a due payout. `enviada`: as if a POST already went out with this body.
    async fn seed(pool: &PgPool, company: &str, fecha: NaiveDate, enviada: Option<&str>) -> String {
        let id = dispersion_id(fecha, company);
        sqlx::query(
            "INSERT INTO dispersions (dispersion_id, company_id, partition, fecha, estado, monto_centavos, transacciones, hasta_seq, creada_en, cerrada_en)
             VALUES ($1, $2, 0, $3, 'cerrada', 12345, 1, 1, now(), now())",
        )
        .bind(&id)
        .bind(company)
        .bind(fecha)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO payouts (dispersion_id, proximo_intento_en, fase, request_body, intentos, enviada_en, lease_owner, lease_until)
             VALUES ($1, now() - interval '1 second', $2::fase_po, $3, $4, $5, $6, now() - interval '1 second')",
        )
        .bind(&id)
        .bind(if enviada.is_some() { "enviada" } else { "pendiente" })
        .bind(enviada)
        .bind(i32::from(enviada.is_some()))
        .bind(enviada.map(|_| Utc::now()))
        .bind(enviada.map(|_| Uuid::new_v4())) // a crashed worker's expired lease
        .execute(pool)
        .await
        .unwrap();
        id
    }

    #[derive(Debug, PartialEq)]
    struct State {
        fase: String,
        intentos: i32,
        reintentos: i32,
        resolucion: Option<String>,
        error: Option<String>,
        payout_id: Option<String>,
        leased: bool,
        due: bool,
    }

    async fn state(pool: &PgPool, id: &str) -> State {
        let r = sqlx::query(
            "SELECT fase::text, intentos, reintentos, resolucion_publicada::text, ultimo_error, payout_id,
                    lease_owner IS NOT NULL, proximo_intento_en <= now() FROM payouts WHERE dispersion_id=$1",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();
        State {
            fase: r.get(0),
            intentos: r.get(1),
            reintentos: r.get(2),
            resolucion: r.get(3),
            error: r.get(4),
            payout_id: r.get(5),
            leased: r.get(6),
            due: r.get(7),
        }
    }

    fn account(company: &str, clabe: &str) -> Value {
        json!({"company_id": company, "clabe": clabe, "banco": "BBVA", "titular": "X", "actualizada_en": "2026-11-15T10:00:00-06:00"})
    }

    async fn mount_account(s: &MockServer, company: &str, r: ResponseTemplate) {
        Mock::given(method("GET"))
            .and(path(format!("/companies/{company}/bank-account")))
            .respond_with(r)
            .mount(s)
            .await;
    }

    async fn mount_post(s: &MockServer, company: &str, r: ResponseTemplate, times: u64) {
        Mock::given(method("POST"))
            .and(path("/payouts"))
            .and(body_partial_json(json!({"company_id": company})))
            .respond_with(r)
            .expect(times)
            .mount(s)
            .await;
    }

    async fn mount_check(s: &MockServer, id: &str, estado: &str) {
        Mock::given(method("GET"))
            .and(path(format!("/payouts/{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"estado": estado})))
            .mount(s)
            .await;
    }

    fn pending(fase: &str, intentos: i32, reintentos: i32, error: Option<&str>) -> State {
        State {
            fase: fase.into(),
            intentos,
            reintentos,
            resolucion: None,
            error: error.map(Into::into),
            payout_id: None,
            leased: false,
            due: false,
        }
    }

    fn resolved(
        fase: &str,
        intentos: i32,
        r: &str,
        error: Option<&str>,
        payout_id: Option<&str>,
    ) -> State {
        // the failed publish (dead broker) leaves the lease held until it expires
        State {
            fase: fase.into(),
            intentos,
            reintentos: 0,
            resolucion: Some(r.into()),
            error: error.map(Into::into),
            payout_id: payout_id.map(Into::into),
            leased: true,
            due: true,
        }
    }

    fn ok200(v: Value) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(v)
    }

    /// D6 (every §3.5 branch), D7 (no POST without a good account), D9 (unknown POST → reconcile, one payment).
    #[tokio::test]
    #[ignore = "needs the compose primary"]
    async fn d6_d7_d9_state_machine() {
        let db = fresh_db().await;
        let s = MockServer::start().await;
        let today = Utc::now().date_naive();
        let (past, future) = (today - TimeDelta::days(2), today + TimeDelta::days(30));
        let body = |c: &str, id: &str| {
            json!({"idempotency_key": id, "company_id": c, "monto": 123.45, "moneda": "MXN"})
                .to_string()
        };

        mount_account(&s, "cmp_nobank", ResponseTemplate::new(404)).await;
        mount_account(
            &s,
            "cmp_badclabe",
            ok200(account("cmp_badclabe", "012180001234567891")),
        )
        .await;
        mount_account(&s, "cmp_downpast", ResponseTemplate::new(503)).await;
        mount_account(&s, "cmp_downfuture", ResponseTemplate::new(503)).await;
        for c in [
            "cmp_nobank",
            "cmp_badclabe",
            "cmp_downpast",
            "cmp_downfuture",
            "cmp_recok",
            "cmp_recerr",
            "cmp_recproc",
        ] {
            mount_post(&s, c, ResponseTemplate::new(200), 0).await; // D7: never POSTed
        }
        for c in ["cmp_ok", "cmp_err", "cmp_unknown", "cmp_firstrej"] {
            mount_account(&s, c, ok200(account(c, GOOD_CLABE))).await;
        }
        mount_post(
            &s,
            "cmp_ok",
            ok200(json!({"payout_id": "po_ok", "estado": "ok"})),
            1,
        )
        .await;
        mount_post(
            &s,
            "cmp_err",
            ok200(json!({"estado": "error", "motivo": "x"})),
            1,
        )
        .await;
        mount_post(&s, "cmp_unknown", ResponseTemplate::new(500), 1).await;
        mount_post(&s, "cmp_firstrej", ResponseTemplate::new(422), 1).await;

        let mut ids = std::collections::HashMap::new();
        for c in [
            "cmp_nobank",
            "cmp_badclabe",
            "cmp_downpast",
            "cmp_ok",
            "cmp_err",
            "cmp_unknown",
            "cmp_firstrej",
        ] {
            ids.insert(c, seed(&db.pool, c, past, None).await);
        }
        ids.insert(
            "cmp_downfuture",
            seed(&db.pool, "cmp_downfuture", future, None).await,
        );
        for c in [
            "cmp_recok",
            "cmp_recerr",
            "cmp_recproc",
            "cmp_recmiss",
            "cmp_recrej",
        ] {
            let id = dispersion_id(past, c);
            ids.insert(c, seed(&db.pool, c, past, Some(&body(c, &id))).await);
            mount_check(
                &s,
                &id,
                match c {
                    "cmp_recok" => "ok",
                    "cmp_recerr" => "error",
                    "cmp_recproc" => "en_proceso",
                    _ => "no_encontrado",
                },
            )
            .await;
        }
        // no_encontrado → the stored body is re-sent byte for byte
        let miss = body("cmp_recmiss", &ids["cmp_recmiss"]);
        Mock::given(method("POST"))
            .and(path("/payouts"))
            .and(body_string(miss))
            .respond_with(ok200(json!({"payout_id": "po_again", "estado": "ok"})))
            .expect(1)
            .mount(&s)
            .await;
        mount_post(&s, "cmp_recrej", ResponseTemplate::new(422), 1).await;

        let w = dead(&db.dispersions, &s.uri());
        let claimed = w.claim().await.unwrap();
        assert_eq!(claimed.len(), ids.len());
        w.work(claimed).await;

        let st = |c: &'static str| {
            let (pool, id) = (db.pool.clone(), ids[c].clone());
            async move { state(&pool, &id).await }
        };
        assert_eq!(
            st("cmp_nobank").await,
            resolved("pendiente", 0, "fallida", Some("sin_cuenta_bancaria"), None)
        );
        assert_eq!(
            st("cmp_badclabe").await,
            resolved("pendiente", 0, "fallida", Some("cuenta_invalida"), None)
        );
        assert_eq!(
            st("cmp_downpast").await,
            resolved(
                "pendiente",
                0,
                "fallida",
                Some("cuenta_no_disponible"),
                None
            ),
            "after 23:00 of fecha"
        );
        let df = st("cmp_downfuture").await;
        assert_eq!(
            df,
            State {
                error: df.error.clone(),
                ..pending("pendiente", 0, 1, None)
            },
            "backoff before 23:00, lease released"
        );
        assert!(df.error.unwrap().starts_with("cuenta_no_disponible"));
        assert_eq!(
            st("cmp_ok").await,
            resolved("enviada", 1, "pagada", None, Some("po_ok"))
        );
        assert_eq!(
            st("cmp_err").await,
            resolved("enviada", 1, "fallida", Some("payout_error: x"), None)
        );
        let un = st("cmp_unknown").await;
        assert_eq!(
            un,
            State {
                error: un.error.clone(),
                ..pending("enviada", 1, 1, None)
            }
        );
        let rej = st("cmp_firstrej").await;
        assert_eq!(
            rej,
            State {
                error: rej.error.clone(),
                ..pending("enviada", 1, 1, None)
            },
            "a first 400/422 reconciles, never fails blindly"
        );
        assert_eq!(
            st("cmp_recok").await,
            resolved("enviada", 1, "pagada", None, None)
        );
        assert_eq!(
            st("cmp_recerr").await,
            resolved("enviada", 1, "fallida", Some("payout_error"), None)
        );
        assert_eq!(
            st("cmp_recproc").await,
            pending("enviada", 1, 1, Some("en_proceso"))
        );
        assert_eq!(
            st("cmp_recmiss").await,
            resolved("enviada", 2, "pagada", None, Some("po_again"))
        );
        assert_eq!(
            st("cmp_recrej").await,
            pending(
                "enviada",
                2,
                1,
                Some("payout_rechazado 422: revision_manual")
            ),
            "a rejected re-POST is parked for manual review, never failed and carried"
        );
        let stored: String =
            sqlx::query_scalar("SELECT request_body FROM payouts WHERE dispersion_id=$1")
                .bind(&ids["cmp_ok"])
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let v: Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(
            (
                v["monto"].to_string(),
                v["cuenta_bancaria"]["clabe"].as_str()
            ),
            ("123.45".into(), Some(GOOD_CLABE))
        );

        // D9: the POST with an unknown outcome is reconciled with GET, never POSTed again
        mount_check(&s, &ids["cmp_unknown"], "ok").await;
        sqlx::query("UPDATE payouts SET proximo_intento_en = now() - interval '1 second' WHERE dispersion_id=$1").bind(&ids["cmp_unknown"]).execute(&db.pool).await.unwrap();
        let again = w.claim().await.unwrap();
        assert_eq!(
            again
                .iter()
                .map(|c| c.dispersion_id.as_str())
                .collect::<Vec<_>>(),
            vec![ids["cmp_unknown"].as_str()]
        );
        w.work(again).await;
        assert_eq!(
            st("cmp_unknown").await.resolucion.as_deref(),
            Some("pagada")
        );
        s.verify().await; // every POST count above, including exactly one for cmp_unknown
        db.drop().await;
    }

    /// D8: concurrent claims are disjoint; leases expire; resolved payouts are not re-claimed early.
    #[tokio::test]
    #[ignore = "needs the compose primary"]
    async fn d8_leases() {
        let db = fresh_db().await;
        let past = Utc::now().date_naive() - TimeDelta::days(1);
        for i in 0..40 {
            seed(&db.pool, &format!("cmp_l{i}"), past, None).await;
        }
        let (w1, w2) = (
            dead(&db.dispersions, "http://127.0.0.1:9"),
            dead(&db.dispersions, "http://127.0.0.1:9"),
        );
        let (a, b) = tokio::join!(w1.claim(), w2.claim());
        let (a, b) = (a.unwrap(), b.unwrap());
        let mut all: Vec<String> = a
            .iter()
            .chain(&b)
            .map(|c| c.dispersion_id.clone())
            .collect();
        assert!(a.len() <= 32 && b.len() <= 32);
        all.sort();
        all.dedup();
        assert_eq!(
            all.len(),
            40,
            "disjoint and complete: {} + {}",
            a.len(),
            b.len()
        );
        assert!(w1.claim().await.unwrap().is_empty(), "everything is leased");
        sqlx::query(
            "UPDATE payouts SET lease_until = now() - interval '1 second' WHERE dispersion_id=$1",
        )
        .bind(&a[0].dispersion_id)
        .execute(&db.pool)
        .await
        .unwrap();
        let w3 = dead(&db.dispersions, "http://127.0.0.1:9");
        assert_eq!(
            w3.claim()
                .await
                .unwrap()
                .iter()
                .map(|c| c.dispersion_id.clone())
                .collect::<Vec<_>>(),
            vec![a[0].dispersion_id.clone()]
        );
        let owner: Uuid =
            sqlx::query_scalar("SELECT lease_owner FROM payouts WHERE dispersion_id=$1")
                .bind(&a[0].dispersion_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(owner, w3.me);
        db.drop().await;
    }

    /// D10: crash after the latch → the next claim re-publishes the identical message.
    #[tokio::test]
    #[ignore = "needs the compose primary and Kafka"]
    async fn d10_latched_resolution_republished_identically() {
        let db = fresh_db().await;
        let s = MockServer::start().await;
        let topic = format!("moneta.test.{}", Uuid::new_v4().simple());
        let admin: AdminClient<_> = ClientConfig::new()
            .set("bootstrap.servers", BROKERS)
            .create()
            .unwrap();
        admin
            .create_topics(
                &[NewTopic::new(&topic, 64, TopicReplication::Fixed(1))],
                &AdminOptions::new(),
            )
            .await
            .unwrap();

        let company = "cmp_latch";
        let past = Utc::now().date_naive() - TimeDelta::days(1);
        let id = seed(&db.pool, company, past, None).await;
        mount_account(&s, company, ok200(account(company, GOOD_CLABE))).await;
        // The motivo is latched as left(…, 500). (The other half of the fix, `resuelta_en` cut to µs,
        // only shows on Linux: macOS clocks already tick in µs.)
        let long = "m".repeat(600);
        mount_post(
            &s,
            company,
            ok200(json!({"estado": "error", "motivo": long})),
            1,
        )
        .await;

        let w1 = worker(&db.dispersions, &s.uri(), BROKERS, &topic);
        let c = w1.claim().await.unwrap();
        w1.work(c).await;
        // crash between publish and the bookkeeping that follows it: due again, lease expired
        sqlx::query("UPDATE payouts SET proximo_intento_en = now() - interval '1 second', lease_until = now() - interval '1 second' WHERE dispersion_id=$1")
            .bind(&id)
            .execute(&db.pool)
            .await
            .unwrap();
        let w2 = worker(&db.dispersions, &s.uri(), BROKERS, &topic);
        let c = w2.claim().await.unwrap();
        assert_eq!(c.len(), 1);
        w2.work(c).await;

        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", BROKERS)
            .set("group.id", "moneta-test")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, partition_for(company), Offset::Beginning)
            .unwrap();
        consumer.assign(&tpl).unwrap();
        let mut got = vec![];
        while got.len() < 2 {
            let m = tokio::time::timeout(Duration::from_secs(10), consumer.recv())
                .await
                .expect("two publishes")
                .unwrap();
            got.push(m.payload().unwrap().to_vec());
        }
        assert_eq!(got[0], got[1], "re-publish must be byte-identical");
        let Ok(Command::DispersionResuelta(m)) = decode_command(&got[0]) else {
            panic!("not a resolution")
        };
        let (motivo, at): (String, chrono::DateTime<Utc>) =
            sqlx::query_as("SELECT ultimo_error, resuelta_en FROM payouts WHERE dispersion_id=$1")
                .bind(&id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(
            (m.motivo.as_deref(), m.resuelta_en),
            (Some(motivo.as_str()), at),
            "message == latch"
        );
        assert_eq!(motivo.chars().count(), 500);
        s.verify().await;
        admin
            .delete_topics(&[&topic], &AdminOptions::new())
            .await
            .unwrap();
        db.drop().await;
    }
}
