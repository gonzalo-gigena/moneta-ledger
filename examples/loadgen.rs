//! Load generator + checker (PLAN S11).
//!
//! `cargo run --release --example loadgen -- <rate/s> <seconds>`
//! Traffic: one hot company takes half the volume (sent in `lote` batches of 100, one batch in
//! flight, as CONTRACTS asks of a strict-order producer); the rest is single requests spread
//! over 999 companies, 5 % of them taking 95 %. Probes measure balance visibility and refund
//! latency. At the end every acknowledged transaction is checked in the ledger.
//!
//! Every latency sample is written to `loadgen-out/latency.csv` (`kind,t_s,ms`) and charted in
//! `loadgen-out/latency.svg`: p50/p95/p99 per second for ingest ack, batch ack, balance
//! visibility and refund decision. Open the SVG in a browser.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

const BASE: &str = "http://localhost:8080";

fn tx(company: &str, tipo: &str) -> (Uuid, Value) {
    let id = Uuid::new_v4();
    let now = Utc::now();
    (
        id,
        json!({
            "transaction_id": id.to_string(), "company_id": company, "tipo": tipo, "monto": "1.00",
            "fecha_creacion": now.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
            "fecha_disponibilidad": now.date_naive().to_string(),
        }),
    )
}

/// (kind, seconds since start, latency) for every measured request.
type Samples = Arc<Mutex<Vec<(&'static str, f64, Duration)>>>;
const KINDS: [&str; 4] = [
    "ingest_ack",
    "batch_ack",
    "balance_visible",
    "refund_decision",
];

fn pct(v: &mut [Duration], p: f64) -> Duration {
    v.sort_unstable();
    v.get(((v.len() as f64 * p) as usize).min(v.len().saturating_sub(1)))
        .copied()
        .unwrap_or_default()
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let rate: u64 = args.get(1).and_then(|a| a.parse().ok()).unwrap_or(5000);
    let secs: u64 = args.get(2).and_then(|a| a.parse().ok()).unwrap_or(30);
    let run = &Uuid::new_v4().simple().to_string()[..6];
    let hot = format!("cmp_hot{run}");
    let companies: Vec<String> = (0..999).map(|i| format!("cmp_l{run}x{i}")).collect();
    let c = reqwest::Client::builder()
        .pool_max_idle_per_host(512)
        .build()
        .unwrap();
    let acked = Arc::new(Mutex::new(Vec::<(String, Uuid)>::new()));
    let errors = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let deadline = start + Duration::from_secs(secs);
    let samples: Samples = Default::default();
    let rec = {
        let samples = samples.clone();
        move |kind: &'static str, sent: Instant| {
            samples
                .lock()
                .unwrap()
                .push((kind, (sent - start).as_secs_f64(), sent.elapsed()))
        }
    };

    // hot company: half the rate in batches of 100, strictly sequential
    let hot_task = {
        let (c, acked, errors, hot, rec) = (
            c.clone(),
            acked.clone(),
            errors.clone(),
            hot.clone(),
            rec.clone(),
        );
        tokio::spawn(async move {
            let every = Duration::from_secs_f64(100.0 / (rate as f64 / 2.0));
            let mut tick = tokio::time::interval(every);
            while Instant::now() < deadline {
                tick.tick().await;
                let items: Vec<(Uuid, Value)> = (0..100)
                    .map(|i| tx(&hot, if i % 20 == 19 { "contracargo" } else { "cargo" }))
                    .collect();
                let body =
                    json!({ "transacciones": items.iter().map(|(_, v)| v).collect::<Vec<_>>() });
                let sent = Instant::now();
                match c
                    .post(format!("{BASE}/v1/transactions/lote"))
                    .json(&body)
                    .send()
                    .await
                {
                    Ok(r) if r.status() == 202 => {
                        rec("batch_ack", sent);
                        acked
                            .lock()
                            .unwrap()
                            .extend(items.iter().map(|(id, _)| (hot.clone(), *id)));
                    }
                    _ => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        })
    };

    // the rest: single requests, 5 % of companies carry 95 % of it
    let single_rate = rate / 2;
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    let per_tick = (single_rate / 100).max(1);
    let mut n: u64 = 0;
    while Instant::now() < deadline {
        tick.tick().await;
        for _ in 0..per_tick {
            n += 1;
            let company = if n % 100 < 95 {
                &companies[(n % 50) as usize]
            } else {
                &companies[50 + (n % 949) as usize]
            }
            .clone();
            let probe = n.is_multiple_of(500); // ~ 5/s at 5k/s: balance visibility + a refund
            let (c, acked, errors, rec) = (c.clone(), acked.clone(), errors.clone(), rec.clone());
            tokio::spawn(async move {
                let (id, body) = tx(&company, "cargo");
                let sent = Instant::now();
                match c
                    .post(format!("{BASE}/v1/transactions"))
                    .json(&body)
                    .send()
                    .await
                {
                    Ok(r) if r.status() == 202 => {
                        rec("ingest_ack", sent);
                        acked.lock().unwrap().push((company.clone(), id));
                    }
                    _ => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
                if !probe {
                    return;
                }
                loop {
                    let b: Value = c
                        .get(format!("{BASE}/v1/companies/{company}/transactions/{id}"))
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap_or_default();
                    if b["seq"].is_i64() {
                        rec("balance_visible", sent);
                        break;
                    }
                    if sent.elapsed() > Duration::from_secs(5) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                let (rid, body) = tx(&company, "devolucion");
                let t = Instant::now();
                if let Ok(r) = c
                    .post(format!("{BASE}/v1/transactions"))
                    .json(&body)
                    .send()
                    .await
                {
                    let s = r.status();
                    let b: Value = r.json().await.unwrap_or_default();
                    if s == 200 && b["estado"] == "aceptada" {
                        acked.lock().unwrap().push((company.clone(), rid));
                    }
                    if s == 200 {
                        rec("refund_decision", t);
                    } else {
                        eprintln!("refund {s} {b}");
                    }
                }
            });
        }
    }
    hot_task.await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;

    let acked = acked.lock().unwrap().clone();
    let samples = samples.lock().unwrap().clone();
    println!(
        "sent {secs}s at {rate}/s target: acked {} tx, {} errors",
        acked.len(),
        errors.load(Ordering::Relaxed)
    );
    for k in KINDS {
        let mut v: Vec<Duration> = samples.iter().filter(|s| s.0 == k).map(|s| s.2).collect();
        let max = v.iter().max().copied().unwrap_or_default();
        println!(
            "{k:<16} n={:<7} p50={:?} p95={:?} p99={:?} max={max:?}",
            v.len(),
            pct(&mut v, 0.5),
            pct(&mut v, 0.95),
            pct(&mut v, 0.99)
        );
    }
    std::fs::create_dir_all("loadgen-out").unwrap();
    let mut csv = String::from("kind,t_s,ms\n");
    for (k, t, d) in &samples {
        csv += &format!("{k},{t:.3},{:.3}\n", d.as_secs_f64() * 1e3);
    }
    std::fs::write("loadgen-out/latency.csv", csv).unwrap();
    std::fs::write("loadgen-out/latency.svg", svg(&samples, secs, rate)).unwrap();
    println!("wrote loadgen-out/latency.csv and loadgen-out/latency.svg");

    // Consistency: every acked id stored exactly once; per company seq gap-free and balance = Σ rows.
    let pool = sqlx::PgPool::connect("postgres://postgres:postgres@localhost:15430/postgres")
        .await
        .unwrap();
    let ids: Vec<Uuid> = acked.iter().map(|(_, id)| *id).collect();
    // Wait (≤ 60 s) for the ledger to catch up: after a processor failover it lags by up to the lease.
    let mut stored = 0i64;
    for _ in 0..600 {
        stored =
            sqlx::query_scalar("SELECT count(*) FROM transactions WHERE transaction_id = ANY($1)")
                .bind(&ids)
                .fetch_one(&pool)
                .await
                .unwrap();
        if stored as usize >= ids.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let bad: Vec<(String, i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT company_id, count(*), max(seq), sum(CASE WHEN estado='rechazada' THEN 0 WHEN tipo IN ('cargo','reverso_dispersion') THEN monto_centavos ELSE -monto_centavos END)::int8,
                (array_agg(saldo_total_resultante ORDER BY seq DESC))[1]
           FROM transactions WHERE company_id LIKE $1 OR company_id = $2 GROUP BY company_id
         HAVING count(*) <> max(seq) OR sum(CASE WHEN estado='rechazada' THEN 0 WHEN tipo IN ('cargo','reverso_dispersion') THEN monto_centavos ELSE -monto_centavos END) <> (array_agg(saldo_total_resultante ORDER BY seq DESC))[1]",
    )
    .bind(format!("cmp_l{run}x%"))
    .bind(&hot)
    .fetch_all(&pool)
    .await
    .unwrap();
    println!(
        "ledger check: {stored}/{} acked ids stored, {} companies with seq gaps or balance mismatch",
        ids.len(),
        bad.len()
    );
    assert_eq!(
        stored as usize,
        ids.len(),
        "lost or duplicated transactions"
    );
    assert!(bad.is_empty(), "{bad:?}");
}

/// One panel per kind: p50/p95/p99 per 1 s bucket over the run. Plain SVG, no plotting dependency.
fn svg(samples: &[(&str, f64, Duration)], secs: u64, rate: u64) -> String {
    let (w, ph, pad) = (900.0, 220.0, 50.0);
    let lines = [("p50", "#2a9d8f"), ("p95", "#e9c46a"), ("p99", "#e76f51")];
    let mut out = format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{}" font-family="system-ui,sans-serif" font-size="12"><rect width="100%" height="100%" fill="white"/><text x="{pad}" y="24" font-size="15" font-weight="600">moneta loadgen: {rate}/s for {secs}s (latency per second)</text>"#,
        KINDS.len() as f64 * (ph + 40.0) + 40.0
    );
    for (i, (name, color)) in lines.iter().enumerate() {
        out += &format!(
            r#"<text x="{}" y="24" fill="{color}" font-weight="600">{name}</text>"#,
            w - 160.0 + i as f64 * 45.0
        );
    }
    for (pi, kind) in KINDS.iter().enumerate() {
        let top = 40.0 + pi as f64 * (ph + 40.0);
        let mut buckets: Vec<Vec<Duration>> = vec![Vec::new(); secs as usize + 1];
        for (_, t, d) in samples.iter().filter(|s| s.0 == *kind) {
            buckets[(*t as usize).min(secs as usize)].push(*d);
        }
        let series: Vec<[f64; 3]> = buckets
            .iter_mut()
            .map(|b| {
                [0.5, 0.95, 0.99].map(|p| {
                    if b.is_empty() {
                        f64::NAN
                    } else {
                        pct(b, p).as_secs_f64() * 1e3
                    }
                })
            })
            .collect();
        let ymax = series
            .iter()
            .flatten()
            .filter(|v| v.is_finite())
            .fold(1.0f64, |a, &b| a.max(b))
            * 1.1;
        let (x0, y0, pw) = (pad + 20.0, top + 20.0, w - pad - 40.0);
        let x = |s: usize| x0 + s as f64 / secs.max(1) as f64 * pw;
        let y = |ms: f64| y0 + ph - ms / ymax * ph;
        out += &format!(
            r##"<text x="{x0}" y="{}" font-weight="600">{kind}</text><rect x="{x0}" y="{y0}" width="{pw}" height="{ph}" fill="none" stroke="#ccc"/>"##,
            top + 12.0
        );
        for f in [0.0, 0.5, 1.0] {
            out += &format!(
                r##"<text x="{}" y="{}" text-anchor="end" fill="#666">{:.0} ms</text>"##,
                x0 - 4.0,
                y(ymax * f) + 4.0,
                ymax * f
            );
        }
        out += &format!(
            r##"<text x="{}" y="{}" text-anchor="end" fill="#666">{secs} s</text>"##,
            x0 + pw,
            y0 + ph + 14.0
        );
        for (li, (_, color)) in lines.iter().enumerate() {
            let pts: Vec<String> = series
                .iter()
                .enumerate()
                .filter(|(_, v)| v[li].is_finite())
                .map(|(s, v)| format!("{:.1},{:.1}", x(s), y(v[li])))
                .collect();
            out += &format!(
                r#"<polyline fill="none" stroke="{color}" stroke-width="1.5" points="{}"/>"#,
                pts.join(" ")
            );
        }
    }
    out + "</svg>"
}
