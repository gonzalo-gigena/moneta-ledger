//! End-to-end against the running stack (docker compose + all roles; see README).
//! `#[ignore]`d: run with `cargo test --test e2e -- --ignored`.

use std::time::{Duration, Instant};

use chrono::{Days, Utc};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use reqwest::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

const BASE: &str = "http://localhost:8080";
const DB: &str = "postgres://postgres:postgres@localhost:15430/postgres";
const BROKERS: &str = "localhost:19092,localhost:29092,localhost:39092";

fn company() -> String {
    format!("cmp_e2e{}", &Uuid::new_v4().simple().to_string()[..12])
}

fn partition_for(c: &str) -> i32 {
    (xxhash_rust::xxh3::xxh3_64(c.as_bytes()) % 64) as i32
}

fn tx(id: Uuid, company: &str, tipo: &str, monto: &str, fd: &str) -> Value {
    json!({
        "transaction_id": id.to_string(), "company_id": company, "tipo": tipo, "monto": monto,
        "fecha_creacion": Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(), "fecha_disponibilidad": fd,
    })
}

fn today(offset: i64) -> String {
    let d = Utc::now().date_naive();
    let d = if offset >= 0 {
        d + Days::new(offset as u64)
    } else {
        d - Days::new((-offset) as u64)
    };
    d.to_string()
}

async fn post(c: &reqwest::Client, path: &str, body: &Value) -> (StatusCode, Value) {
    let r = c
        .post(format!("{BASE}{path}"))
        .json(body)
        .send()
        .await
        .unwrap();
    let s = r.status();
    (s, r.json().await.unwrap_or(Value::Null))
}

async fn get(c: &reqwest::Client, path: &str) -> (StatusCode, Value) {
    let r = c.get(format!("{BASE}{path}")).send().await.unwrap();
    let s = r.status();
    (s, r.json().await.unwrap_or(Value::Null))
}

/// Money is a JSON number with exactly two decimals: compare the raw text.
async fn get_raw(c: &reqwest::Client, path: &str) -> String {
    c.get(format!("{BASE}{path}"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

async fn wait_for<F: AsyncFn() -> bool>(limit: Duration, f: F) -> Duration {
    let t = Instant::now();
    while t.elapsed() < limit {
        if f().await {
            return t.elapsed();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not met within {limit:?}");
}

#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn ingest_validation_and_errors() {
    let c = reqwest::Client::new();
    let cmp = company();
    let r = c
        .post(format!("{BASE}/v1/transactions"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let r = c
        .post(format!("{BASE}/v1/transactions"))
        .header("content-type", "application/json")
        .body("{nope")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let r = c
        .post(format!("{BASE}/v1/transactions"))
        .header("content-type", "application/json")
        .body(vec![b' '; 5000])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(r.headers().contains_key("x-request-id"));
    for (field, value, code) in [
        ("monto", json!(12.2), "monto_invalido"),
        ("tipo", json!("Cargo"), "tipo_invalido"),
        ("x", json!(1), "campo_desconocido"),
    ] {
        let mut b = tx(Uuid::new_v4(), &cmp, "cargo", "1.00", &today(0));
        b[field] = value;
        let (s, body) = post(&c, "/v1/transactions", &b).await;
        assert_eq!(
            (s, body["error"]["codigo"].as_str().unwrap()),
            (StatusCode::UNPROCESSABLE_ENTITY, code)
        );
    }
    let id = Uuid::new_v4();
    let lote = json!({ "transacciones": [tx(Uuid::new_v4(), &cmp, "devolucion", "1.00", &today(0)), tx(id, &cmp, "cargo", "1.00", &today(0)), tx(id, &cmp, "cargo", "1.00", &today(0))] });
    let (s, body) = post(&c, "/v1/transactions/lote", &lote).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let det: Vec<&str> = body["error"]["detalles"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["codigo"].as_str().unwrap())
        .collect();
    assert_eq!(
        det,
        [
            "tipo_no_permitido_en_lote",
            "transaction_id_repetido_en_lote"
        ]
    );
    let (s, _) = get(&c, &format!("/v1/companies/{cmp}/balance")).await;
    assert_eq!(s, StatusCode::NOT_FOUND); // nothing was published
    let (s, _) = get(&c, "/v1/companies/bad/balance").await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn balance_refunds_dedup_and_lookup() {
    let c = reqwest::Client::new();
    let cmp = company();
    let (s, _) = post(
        &c,
        "/v1/transactions",
        &tx(Uuid::new_v4(), &cmp, "cargo", "100.00", &today(0)),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let (s, _) = post(
        &c,
        "/v1/transactions",
        &tx(Uuid::new_v4(), &cmp, "cargo", "50.00", &today(3)),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);

    let rid = Uuid::new_v4();
    let refund = tx(rid, &cmp, "devolucion", "30.00", &today(0));
    let t = Instant::now();
    let (s, body) = post(&c, "/v1/transactions", &refund).await;
    assert!(t.elapsed() < Duration::from_millis(1000));
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["estado"], "aceptada");
    // resend: same decision; different payload: 409
    let (s, again) = post(&c, "/v1/transactions", &refund).await;
    assert_eq!((s, &again["estado"]), (StatusCode::OK, &body["estado"]));
    let (s, body) = post(
        &c,
        "/v1/transactions",
        &tx(rid, &cmp, "devolucion", "31.00", &today(0)),
    )
    .await;
    assert_eq!(
        (s, body["error"]["codigo"].as_str()),
        (StatusCode::CONFLICT, Some("transaction_id_duplicado"))
    );
    // A1: aceptada iff saldo_total − monto ≥ 0 (saldo_total includes pending money)
    let (s, body) = post(
        &c,
        "/v1/transactions",
        &tx(Uuid::new_v4(), &cmp, "devolucion", "120.01", &today(0)),
    )
    .await;
    assert_eq!(
        (s, body["estado"].as_str(), body["motivo"].as_str()),
        (
            StatusCode::OK,
            Some("rechazada"),
            Some("saldo_insuficiente")
        )
    );

    let raw = get_raw(&c, &format!("/v1/companies/{cmp}/balance")).await;
    assert!(raw.contains(r#""saldo_total":120.00"#), "{raw}");
    assert!(raw.contains(r#""saldo_disponible":70.00"#), "{raw}");
    assert!(raw.contains(r#""saldo_pendiente":50.00"#), "{raw}");

    let (s, t) = get(&c, &format!("/v1/companies/{cmp}/transactions/{rid}")).await;
    assert_eq!(
        (s, t["estado"].as_str(), t["seq"].as_i64()),
        (StatusCode::OK, Some("aplicada"), Some(3))
    );
}

#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn batch_then_balance_latency_and_report() {
    let c = reqwest::Client::new();
    let cmp = company();
    let fd = today(1);
    let items: Vec<Value> = (0..1000)
        .map(|i| {
            tx(
                Uuid::new_v4(),
                &cmp,
                if i % 10 == 9 { "contracargo" } else { "cargo" },
                "1.25",
                &fd,
            )
        })
        .collect();
    let sent = Instant::now();
    let (s, body) = post(
        &c,
        "/v1/transactions/lote",
        &json!({ "transacciones": items }),
    )
    .await;
    assert_eq!(
        (s, body["recibidas"].as_i64()),
        (StatusCode::ACCEPTED, Some(1000)),
        "{body}"
    );
    // 900 × 1.25 − 100 × 1.25 = 1000.00
    let visible = wait_for(Duration::from_secs(2), || async {
        get_raw(&c, &format!("/v1/companies/{cmp}/balance"))
            .await
            .contains(r#""saldo_total":1000.00"#)
    })
    .await;
    eprintln!(
        "batch of 1000 visible in balance {:?} after the 202 ({:?} after send)",
        visible,
        sent.elapsed()
    );

    let (_, d) = get(&c, &format!("/v1/companies/{cmp}/dispersions?fecha={fd}")).await;
    let disp = &d["dispersiones"][0];
    assert_eq!(
        (disp["estado"].as_str(), disp["transacciones"].as_i64()),
        (Some("proyectada"), Some(1000))
    );
    let id = disp["dispersion_id"].as_str().unwrap().to_owned();

    let r = c
        .get(format!(
            "{BASE}/v1/companies/{cmp}/dispersions/{id}/report.csv"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let total = r.headers()["x-monto-total"].to_str().unwrap().to_owned();
    let snap = r.headers()["x-snapshot-seq"].to_str().unwrap().to_owned();
    let csv = r.text().await.unwrap();
    let lines: Vec<&str> = csv.lines().skip(1).collect();
    assert_eq!(lines.len(), 1000);
    let cents = |l: &str| -> i64 {
        l.split(',')
            .nth(2)
            .unwrap()
            .replace('.', "")
            .parse()
            .unwrap()
    };
    assert_eq!(total, "1000.00");
    assert_eq!(lines.iter().map(|l| cents(l)).sum::<i64>(), 100_000);

    // resume after line 400 → the remaining 600 rows, same totals
    let l: Vec<&str> = lines[399].split(',').collect();
    let cursor = format!("{snap}:{}:-:{}", l[5], l[6]);
    let r = c
        .get(format!(
            "{BASE}/v1/companies/{cmp}/dispersions/{id}/report.csv?despues_de={cursor}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-monto-total"].to_str().unwrap(), "1000.00");
    let rest = r.text().await.unwrap();
    assert_eq!(rest.lines().skip(1).collect::<Vec<_>>(), lines[400..]);
    let r = c
        .get(format!(
            "{BASE}/v1/companies/{cmp}/dispersions/{id}/report.csv?despues_de=nope"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

/// Cutoff → payout → resolution. Moves the test company's partition back so a `corte` for
/// today closes a dispersion now instead of at 01:00 tomorrow.
#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn cutoff_payouts_and_failure_restore() {
    let c = reqwest::Client::new();
    let pool = sqlx::PgPool::connect(DB).await.unwrap();
    let ok = company();
    let nobank = format!("cmp_NoBank{}", &Uuid::new_v4().simple().to_string()[..8]);
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", BROKERS)
        .set("acks", "all")
        .create()
        .unwrap();
    let yesterday = today(-1);
    for cmp in [&ok, &nobank] {
        let p = partition_for(cmp);
        sqlx::query("UPDATE partition_state SET cerrado_hasta = $2::date - 2 WHERE partition=$1")
            .bind(p)
            .bind(Utc::now().date_naive())
            .execute(&pool)
            .await
            .unwrap();
        // N = yesterday now: these land in yesterday's bucket (created yesterday, so the date is valid)
        for (tipo, monto) in [("cargo", "80.00"), ("contracargo", "5.00")] {
            let mut b = tx(Uuid::new_v4(), cmp, tipo, monto, &yesterday);
            b["fecha_creacion"] = json!(format!("{yesterday}T12:00:00.000Z"));
            let (s, body) = post(&c, "/v1/transactions", &b).await;
            assert_eq!(s, StatusCode::ACCEPTED, "{body}");
        }
        let corte = json!({ "v": 1, "kind": "corte", "fecha": today(0), "emitido_en": Utc::now() });
        producer
            .send(
                FutureRecord::<(), _>::to("ledger.commands")
                    .partition(p)
                    .payload(&corte.to_string()),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    let disp = |cmp: String| {
        let c = c.clone();
        let fecha = yesterday.clone();
        async move {
            get(
                &c,
                &format!("/v1/companies/{cmp}/dispersions?fecha={fecha}"),
            )
            .await
            .1["dispersiones"][0]
                .clone()
        }
    };
    wait_for(Duration::from_secs(20), || async {
        disp(ok.clone()).await["estado"] == "pagada"
    })
    .await;
    let d = disp(ok.clone()).await;
    assert_eq!(
        (d["monto"].as_f64(), d["intentos"].as_i64()),
        (Some(75.0), Some(1))
    );
    assert!(
        d["payout_id"]
            .as_str()
            .is_some_and(|p| p.starts_with("po_"))
    );
    assert!(
        get_raw(&c, &format!("/v1/companies/{ok}/balance"))
            .await
            .contains(r#""saldo_total":0.00"#)
    );

    wait_for(Duration::from_secs(20), || async {
        disp(nobank.clone()).await["estado"] == "fallida"
    })
    .await;
    let d = disp(nobank.clone()).await;
    assert_eq!(d["ultimo_error"], "sin_cuenta_bancaria");
    let target = d["arrastrada_a"].as_str().unwrap().to_owned();
    // money restored and carried into the next open dispersion
    assert!(
        get_raw(&c, &format!("/v1/companies/{nobank}/balance"))
            .await
            .contains(r#""saldo_total":75.00"#)
    );
    let (_, n) = get(
        &c,
        &format!("/v1/companies/{nobank}/dispersions?fecha={}", today(1)),
    )
    .await;
    assert_eq!(
        n["dispersiones"][0]["dispersion_id"].as_str(),
        Some(target.as_str())
    );
    assert_eq!(n["dispersiones"][0]["monto"].as_f64(), Some(75.0));
    assert_eq!(
        n["dispersiones"][0]["arrastres"][0].as_str(),
        d["dispersion_id"].as_str()
    );
    // the carried rows are in the target's report and sum to it
    let r = c
        .get(format!(
            "{BASE}/v1/companies/{nobank}/dispersions/{target}/report.csv"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-monto-total"].to_str().unwrap(), "75.00");
    let csv = r.text().await.unwrap();
    assert_eq!(csv.lines().count(), 3, "{csv}");
}

/// H6: arrival order is ledger order, and order-dependent outcomes follow it.
#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn order_is_preserved() {
    let c = reqwest::Client::new();
    let cmp = company();
    let ids: Vec<Uuid> = (0..200).map(|_| Uuid::new_v4()).collect();
    let items: Vec<Value> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            tx(
                *id,
                &cmp,
                "cargo",
                &format!("{}.{:02}", i + 1, i % 100),
                &today(0),
            )
        })
        .collect();
    let (s, _) = post(
        &c,
        "/v1/transactions/lote",
        &json!({ "transacciones": items }),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let last = ids[199];
    wait_for(Duration::from_secs(5), || async {
        get(&c, &format!("/v1/companies/{cmp}/transactions/{last}"))
            .await
            .0
            == StatusCode::OK
    })
    .await;
    for (i, id) in ids.iter().enumerate() {
        let (_, t) = get(&c, &format!("/v1/companies/{cmp}/transactions/{id}")).await;
        assert_eq!(t["seq"].as_i64(), Some(i as i64 + 1), "item {i}");
    }
    // sequential singles whose outcome depends on order
    let o = company();
    let (s, _) = post(
        &c,
        "/v1/transactions",
        &tx(Uuid::new_v4(), &o, "cargo", "10.00", &today(0)),
    )
    .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let (_, a) = post(
        &c,
        "/v1/transactions",
        &tx(Uuid::new_v4(), &o, "devolucion", "10.00", &today(0)),
    )
    .await;
    let (_, b) = post(
        &c,
        "/v1/transactions",
        &tx(Uuid::new_v4(), &o, "devolucion", "10.00", &today(0)),
    )
    .await;
    assert_eq!(
        (a["estado"].as_str(), b["estado"].as_str()),
        (Some("aceptada"), Some("rechazada"))
    );
}

/// Moves `cmp`'s partition back two days so N = yesterday (as `cutoff_payouts_and_failure_restore`).
async fn rewind(pool: &sqlx::PgPool, cmp: &str) {
    sqlx::query("UPDATE partition_state SET cerrado_hasta = $2::date - 2 WHERE partition=$1")
        .bind(partition_for(cmp))
        .bind(Utc::now().date_naive())
        .execute(pool)
        .await
        .unwrap();
}

async fn send_corte(cmp: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", BROKERS)
        .set("acks", "all")
        .create()
        .unwrap();
    let corte = json!({ "v": 1, "kind": "corte", "fecha": today(0), "emitido_en": Utc::now() });
    producer
        .send(
            FutureRecord::<(), _>::to("ledger.commands")
                .partition(partition_for(cmp))
                .payload(&corte.to_string()),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

/// H4: a download resumed after its open dispersion closed with more rows → 422 cursor_invalido (I6).
#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn report_resume_across_corte_is_rejected() {
    let c = reqwest::Client::new();
    let pool = sqlx::PgPool::connect(DB).await.unwrap();
    let cmp = format!("cmp_NoBank{}", &Uuid::new_v4().simple().to_string()[..8]); // no payout noise
    rewind(&pool, &cmp).await;
    let yesterday = today(-1);
    let dated = |monto: &str| {
        let mut b = tx(Uuid::new_v4(), &cmp, "cargo", monto, &yesterday);
        b["fecha_creacion"] = json!(format!("{yesterday}T12:00:00.000Z"));
        b
    };
    for m in ["1.00", "2.00"] {
        assert_eq!(
            post(&c, "/v1/transactions", &dated(m)).await.0,
            StatusCode::ACCEPTED
        );
    }
    let id = format!("dsp_{}_{cmp}", yesterday.replace('-', ""));
    let url = format!("{BASE}/v1/companies/{cmp}/dispersions/{id}/report.csv");
    wait_for(Duration::from_secs(5), || async {
        c.get(&url)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
            .lines()
            .count()
            == 3
    })
    .await;
    let r = c.get(&url).send().await.unwrap();
    let snap = r.headers()["x-snapshot-seq"].to_str().unwrap().to_owned();
    let first = r.text().await.unwrap().lines().nth(1).unwrap().to_owned();
    let seq = first.split(',').nth(6).unwrap().to_owned();
    // one more row, then the corte closes the dispersion with hasta_seq = 3 ≠ snapshot 2
    assert_eq!(
        post(&c, "/v1/transactions", &dated("3.00")).await.0,
        StatusCode::ACCEPTED
    );
    send_corte(&cmp).await;
    wait_for(Duration::from_secs(10), || async {
        get(
            &c,
            &format!("/v1/companies/{cmp}/dispersions?fecha={yesterday}"),
        )
        .await
        .1["dispersiones"][0]["estado"]
            != "proyectada"
    })
    .await;
    let r = c
        .get(format!("{url}?despues_de={snap}:{id}:-:{seq}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"]["codigo"],
        "cursor_invalido"
    );
}

/// H4: a 200k-row report starts streaming quickly and pages through to the end with a slow reader.
#[tokio::test]
#[ignore = "needs the stack + all roles (README); run with --ignored"]
async fn large_report_streams() {
    let c = reqwest::Client::new();
    let cmp = company();
    let fd = today(5);
    for _ in 0..200 {
        let items: Vec<Value> = (0..1000)
            .map(|_| tx(Uuid::new_v4(), &cmp, "cargo", "0.01", &fd))
            .collect();
        let (s, b) = post(
            &c,
            "/v1/transactions/lote",
            &json!({ "transacciones": items }),
        )
        .await;
        assert_eq!(s, StatusCode::ACCEPTED, "{b}");
    }
    wait_for(Duration::from_secs(60), || async {
        get_raw(&c, &format!("/v1/companies/{cmp}/balance"))
            .await
            .contains(r#""saldo_total":2000.00"#)
    })
    .await;
    let id = format!("dsp_{}_{cmp}", fd.replace('-', ""));
    let t = Instant::now();
    let mut r = c
        .get(format!(
            "{BASE}/v1/companies/{cmp}/dispersions/{id}/report.csv"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-monto-total"].to_str().unwrap(), "2000.00");
    let first = r.chunk().await.unwrap().unwrap();
    let ttfb = t.elapsed();
    let (mut lines, mut cents) = (0i64, 0i64);
    let mut buf = String::from_utf8(first.to_vec()).unwrap();
    loop {
        while let Some(nl) = buf.find('\n') {
            let line: String = buf.drain(..=nl).collect();
            if !line.starts_with("transaction_id") {
                lines += 1;
                cents += line
                    .split(',')
                    .nth(2)
                    .unwrap()
                    .replace('.', "")
                    .parse::<i64>()
                    .unwrap();
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await; // slow reader: the server must wait, not buffer
        match r.chunk().await.unwrap() {
            Some(b) => buf.push_str(std::str::from_utf8(&b).unwrap()),
            None => break,
        }
    }
    eprintln!(
        "200k-row report: first byte after {ttfb:?}, whole in {:?}",
        t.elapsed()
    );
    assert!(ttfb < Duration::from_secs(1), "first byte after {ttfb:?}");
    assert_eq!((lines, cents), (200_000, 200_000));
}
