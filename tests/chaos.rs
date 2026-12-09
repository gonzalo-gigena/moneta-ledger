//! L2/L3 chaos suite (TESTING §4, §5, H1, H2): kills, pauses and stops parts of the local stack.
//! Needs the compose stack, the release roles running (README), and the release loadgen built:
//!
//! cargo build --release --example loadgen
//! cargo test --release --test chaos -- --ignored --test-threads=1
//!
//! Every test restores what it broke through an `Undo` guard, also when it fails.
//! The oracle for lost/duplicated transactions is loadgen's ledger check (exit code).

mod common;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use chrono::Utc;
use common::*;
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

const GATEWAY: &str = "http://localhost:8080";

// ---------- stack control ----------

/// Runs its closures (last first) on drop, so a failed assertion still restores the stack.
#[derive(Default)]
struct Undo(Vec<Box<dyn FnOnce()>>);

impl Undo {
    fn push(&mut self, f: impl FnOnce() + 'static) {
        self.0.push(Box::new(f));
    }
}

impl Drop for Undo {
    fn drop(&mut self) {
        for f in self.0.drain(..).rev() {
            f();
        }
    }
}

fn sh(cmd: &str) -> String {
    let o = Command::new("sh").arg("-c").arg(cmd).output().unwrap();
    String::from_utf8_lossy(&o.stdout).trim().to_owned()
}

fn bin(name: &str) -> PathBuf {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target/release")
        .join(name);
    assert!(
        p.exists(),
        "{} missing: cargo build --release --examples",
        p.display()
    );
    p
}

fn processors() -> Vec<u32> {
    sh("pgrep -f 'target/release/moneta processor'")
        .lines()
        .filter_map(|l| l.parse().ok())
        .collect()
}

fn signal(sig: &str, pid: u32) {
    sh(&format!("kill -{sig} {pid}"));
}

/// A new processor with a metrics endpoint (so halts are observable), detached from the test.
#[allow(clippy::zombie_processes)] // deliberately outlives the test: it restores the stack
fn spawn_processor() {
    let port = (9211..9260)
        .find(|p| std::net::TcpListener::bind(("127.0.0.1", *p)).is_ok())
        .unwrap();
    Command::new(bin("moneta"))
        .args(["processor", "--metrics-addr", &format!("127.0.0.1:{port}")])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
}

/// Brings the processor count back to `n` (SIGCONT first, in case one is stopped).
fn ensure_processors(n: usize) {
    for p in processors() {
        signal("CONT", p);
    }
    let have = processors();
    for p in have.iter().skip(n) {
        signal("TERM", *p);
    }
    for _ in have.len()..n {
        spawn_processor();
    }
}

fn loadgen(rate: u32, secs: u32) -> Child {
    Command::new(bin("examples/loadgen"))
        .args([rate.to_string(), secs.to_string()])
        .current_dir(std::env::temp_dir())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Waits for loadgen and asserts its ledger check passed (every acked id once, no gaps).
fn loadgen_ok(c: Child) {
    let o = c.wait_with_output().unwrap();
    let out = String::from_utf8_lossy(&o.stdout);
    eprintln!(
        "{}",
        out.lines()
            .filter(|l| l.starts_with("sent") || l.starts_with("ledger") || l.contains("p99"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(
        o.status.success(),
        "loadgen ledger check failed:\n{out}\n{}",
        String::from_utf8_lossy(&o.stderr)
    );
}

fn node_url(n: u8, db: &str) -> String {
    format!("postgres://postgres:postgres@localhost:1543{n}/{db}")
}

fn container(n: u8) -> String {
    format!("moneta-ledger-pg{n}-1")
}

/// (primary node, replica nodes) by asking every node, 1..=5.
async fn topology() -> (u8, Vec<u8>) {
    let mut primary = None;
    let mut replicas = vec![];
    for n in 1..=5u8 {
        let Ok(p) = sqlx::PgPool::connect(&node_url(n, "postgres")).await else {
            continue;
        };
        match sqlx::query_scalar::<_, bool>("SELECT pg_is_in_recovery()")
            .fetch_one(&p)
            .await
        {
            Ok(true) => replicas.push(n),
            Ok(false) => primary = Some(n),
            Err(_) => {}
        }
        p.close().await;
    }
    (primary.expect("a primary"), replicas)
}

/// Blocks until the primary streams to 4 replicas again (bounded).
fn wait_replicas(n: usize) {
    for _ in 0..120 {
        let s = sh(
            "PGPASSWORD=postgres psql -h localhost -p 15430 -U postgres -Atc \"SELECT count(*) FROM pg_stat_replication WHERE state='streaming'\"",
        );
        if s.parse::<usize>().is_ok_and(|c| c >= n) {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    eprintln!("WARNING: fewer than {n} replicas streaming after 2 min");
}

/// Prometheus text of every local role that exposes metrics.
async fn all_metrics() -> String {
    let mut out = String::new();
    for port in (9200..9204).chain(9211..9260) {
        if let Ok(r) = reqwest::get(format!("http://127.0.0.1:{port}/metrics")).await {
            out += &r.text().await.unwrap_or_default();
        }
    }
    out
}

async fn post(c: &reqwest::Client, base: &str, body: &Value) -> (u16, Value) {
    let r = c
        .post(format!("{base}/v1/transactions"))
        .json(body)
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.json().await.unwrap_or(Value::Null))
}

fn tx(id: Uuid, company: &str, tipo: &str, monto: &str) -> Value {
    let now = Utc::now();
    json!({
        "transaction_id": id.to_string(), "company_id": company, "tipo": tipo, "monto": monto,
        "fecha_creacion": now.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(), "fecha_disponibilidad": now.date_naive().to_string(),
    })
}

// ---------- L2: replicas ----------

/// R1 (S6): a frozen replica (`docker pause`: Patroni resumes `pg_wal_replay_pause()` and resets
/// `recovery_min_apply_delay` within 2 s, so freezing is the only way to make one lag here)
/// never serves a stale read, and reads stay live. Prints the read latency it costs.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn r1_frozen_replica_never_serves_stale_reads() {
    let db = fresh_db().await;
    let name = db.url.rsplit('/').next().unwrap().to_owned();
    sqlx::query("CREATE TABLE r1 (v int8)")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO r1 VALUES (0)")
        .execute(&db.pool)
        .await
        .unwrap();
    let (_, replicas) = topology().await;
    let urls: Vec<String> = replicas.iter().map(|n| node_url(*n, &name)).collect();
    let reads = moneta::db::Db::connect(&db.url, &urls, 4).await.unwrap();
    // warm every replica pool so the frozen one holds idle connections, as in production
    for _ in 0..8 {
        reads
            .read(|mut c| async move {
                sqlx::query_scalar::<_, i64>("SELECT v FROM r1")
                    .fetch_one(&mut *c)
                    .await
            })
            .await
            .unwrap();
    }
    let frozen = replicas[0];
    let mut undo = Undo::default();
    undo.push(move || {
        sh(&format!("docker unpause {}", container(frozen)));
        wait_replicas(4);
    });
    sh(&format!("docker pause {}", container(frozen)));
    let mut lat = vec![];
    for i in 1..=400i64 {
        sqlx::query("UPDATE r1 SET v = $1")
            .bind(i)
            .execute(&db.pool)
            .await
            .unwrap();
        let t = Instant::now();
        let read = reads.read(|mut c| async move {
            sqlx::query_scalar::<_, i64>("SELECT v FROM r1")
                .fetch_one(&mut *c)
                .await
        });
        let v = tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .expect("read hung on the frozen replica")
            .unwrap();
        lat.push(t.elapsed());
        assert_eq!(v, i, "stale read");
    }
    lat.sort();
    let p = |q: f64| lat[((lat.len() as f64 * q) as usize).min(lat.len() - 1)];
    eprintln!(
        "reads with 1 of {} replicas frozen: p50 {:?} p95 {:?} p99 {:?} max {:?}",
        replicas.len(),
        p(0.5),
        p(0.95),
        p(0.99),
        lat[lat.len() - 1]
    );
    assert!(
        p(0.99) < Duration::from_millis(500),
        "balance read p99 budget is 500 ms: p99 {:?}",
        p(0.99)
    );
    drop(undo);
    db.drop().await;
}

/// R2 (A10): two replicas down → commits stall until Patroni shrinks the quorum, then resume.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn r2_two_replicas_down_stall_then_recover() {
    let db = fresh_db().await;
    sqlx::query("CREATE TABLE r2 (v int8)")
        .execute(&db.pool)
        .await
        .unwrap();
    let (_, replicas) = topology().await;
    let down = [replicas[0], replicas[1]];
    let mut undo = Undo::default();
    undo.push(move || {
        for n in down {
            sh(&format!("docker start {}", container(n)));
        }
        wait_replicas(4);
    });
    for n in down {
        sh(&format!("docker stop -t 0 {}", container(n)));
    }
    let t = Instant::now();
    let mut worst = Duration::ZERO;
    let mut i = 0i64;
    while t.elapsed() < Duration::from_secs(30) {
        let c = Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(60),
            sqlx::query("INSERT INTO r2 VALUES ($1)")
                .bind(i)
                .execute(&db.pool),
        )
        .await;
        assert!(
            matches!(r, Ok(Ok(_))),
            "commit did not recover within 60 s: {r:?}"
        );
        worst = worst.max(c.elapsed());
        i += 1;
    }
    eprintln!("A10: worst commit stall with 2 of 4 replicas down: {worst:?} ({i} commits in 30 s)");
    assert!(worst < Duration::from_secs(30), "stall {worst:?}");
    drop(undo);
    db.drop().await;
}

/// R3: a replay-conflict cancel on the replica is retried, then served by the primary.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn r3_replay_conflict_is_retried() {
    let handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .unwrap();
    let db = fresh_db().await;
    let name = db.url.rsplit('/').next().unwrap().to_owned();
    let (_, replicas) = topology().await;
    let reads = moneta::db::Db::connect(&db.url, &[node_url(replicas[0], &name)], 4)
        .await
        .unwrap();
    let locker = db.pool.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut tx = locker.begin().await.unwrap();
        sqlx::query("LOCK TABLE dispersions IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    });
    let n: i64 = reads
        .read(|mut c| async move {
            sqlx::query_scalar("SELECT count(*) FROM dispersions, pg_sleep(2)")
                .fetch_one(&mut *c)
                .await
        })
        .await
        .unwrap();
    assert_eq!(n, 0);
    let m = handle.render();
    assert!(
        m.lines()
            .any(|l| l.starts_with("moneta_replica_conflict_total") && !l.ends_with(" 0")),
        "no conflict recorded:\n{m}"
    );
    db.drop().await;
}

/// R4: kill the primary under load → promotion; nothing acked is lost or doubled, and reads
/// keep answering through the failover (PLAN §7), fenced at the last WAL position seen.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn r4_primary_failover_under_load() {
    let c = reqwest::Client::new();
    let cmp = format!("cmp_r4{}", &Uuid::new_v4().simple().to_string()[..8]);
    assert_eq!(
        post(&c, GATEWAY, &tx(Uuid::new_v4(), &cmp, "cargo", "10.00"))
            .await
            .0,
        202
    );
    let balance = format!("{GATEWAY}/v1/companies/{cmp}/balance");
    let seen = Instant::now();
    while c.get(&balance).send().await.unwrap().status() != 200 {
        assert!(
            seen.elapsed() < Duration::from_secs(10),
            "cargo never became visible"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (primary, _) = topology().await;
    let mut undo = Undo::default();
    undo.push(move || {
        sh(&format!("docker start {}", container(primary)));
        wait_replicas(4);
    });
    let lg = loadgen(500, 40);
    tokio::time::sleep(Duration::from_secs(10)).await;
    sh(&format!("docker kill {}", container(primary)));
    let start = Instant::now();
    let mut fails = Vec::new();
    while start.elapsed() < Duration::from_secs(15) {
        let r = c.get(&balance).timeout(Duration::from_secs(3)).send().await;
        match r.map(|r| r.status().as_u16()) {
            Ok(200) => {}
            other => fails.push(format!("{:?} at {:?}", other.ok(), start.elapsed())),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(fails.is_empty(), "reads failed during failover: {fails:?}");
    loadgen_ok(lg);
    let (now, _) = topology().await;
    assert_ne!(now, primary, "a replica was promoted");
    drop(undo);
}

// ---------- L3: processors ----------

/// P1: kill -9 a processor every 2 s (×20) under load → 0 lost, 0 duplicated, no seq gaps.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn p1_kill_9_processors_under_load() {
    let n = processors().len().max(2);
    let mut undo = Undo::default();
    undo.push(move || ensure_processors(n));
    let lg = loadgen(1000, 45);
    for i in 0..20 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let ps = processors();
        signal("KILL", ps[i % ps.len()]);
        spawn_processor();
    }
    loadgen_ok(lg);
    drop(undo);
}

/// P2: a processor frozen past its lease (zombie) resumes and must not write anything.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn p2_sigstop_zombie() {
    let n = processors().len().max(2);
    let mut undo = Undo::default();
    undo.push(move || ensure_processors(n));
    let lg = loadgen(500, 45);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let z = processors()[0];
    signal("STOP", z);
    tokio::time::sleep(Duration::from_secs(25)).await; // > 15 s lease: the others take over
    signal("CONT", z);
    loadgen_ok(lg);
    drop(undo);
}

async fn owners(pool: &PgPool) -> (i64, i64) {
    sqlx::query_as(
        "SELECT count(DISTINCT owner), count(*) FILTER (WHERE owner IN (SELECT id FROM processors WHERE heartbeat_at > now() - interval '10 seconds'))
           FROM partition_state",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn wait_owners(pool: &PgPool, live: i64) {
    let t = Instant::now();
    loop {
        let (distinct, owned_by_live) = owners(pool).await;
        if distinct == live && owned_by_live == 64 {
            eprintln!(
                "{live} processor(s) own all 64 partitions after {:?}",
                t.elapsed()
            );
            return;
        }
        assert!(
            t.elapsed() < Duration::from_secs(40),
            "rebalance to {live}: {distinct} owners, {owned_by_live}/64 by live processors"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// P3: 1 → 2 → 1 processors under load; every partition owned by a live one; nothing lost.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn p3_rebalance() {
    let n = processors().len().max(2);
    let mut undo = Undo::default();
    undo.push(move || ensure_processors(n));
    let pool = PgPool::connect(ADMIN_URL).await.unwrap();
    let lg = loadgen(300, 50);
    ensure_processors(1);
    wait_owners(&pool, 1).await;
    spawn_processor();
    wait_owners(&pool, 2).await;
    signal("TERM", processors()[0]);
    wait_owners(&pool, 1).await;
    loadgen_ok(lg);
    drop(undo);
}

/// P4: a stored offset outside the log halts the partition (never skips); restoring it resumes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn p4_offset_out_of_range_halts() {
    let pool = PgPool::connect(ADMIN_URL).await.unwrap();
    let p = 63;
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", BROKERS)
        .set("group.id", "moneta-test")
        .create()
        .unwrap();
    let (_, high) = c
        .fetch_watermarks("ledger.commands", p, Duration::from_secs(5))
        .unwrap();
    let orig: i64 =
        sqlx::query_scalar("SELECT next_offset FROM partition_state WHERE partition=$1")
            .bind(p)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        orig, high,
        "partition {p} must be caught up before the test"
    );
    let mut undo = Undo::default();
    undo.push(move || {
        sh(&format!("PGPASSWORD=postgres psql -h localhost -p 15430 -U postgres -Atc 'UPDATE partition_state SET next_offset={orig} WHERE partition={p}'"));
    });
    sqlx::query("UPDATE partition_state SET next_offset=$2 WHERE partition=$1")
        .bind(p)
        .bind(high + 1000)
        .execute(&pool)
        .await
        .unwrap();
    // the owner sees the moved offset (zombie check), lets go; the next claim hits the bad offset
    let t = Instant::now();
    let halted = format!("moneta_partition_halted{{partition=\"{p}\"}} 1");
    while !all_metrics().await.contains(&halted) {
        assert!(
            t.elapsed() < Duration::from_secs(60),
            "partition {p} did not halt"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eprintln!("partition {p} halted after {:?}", t.elapsed());
    let next: i64 =
        sqlx::query_scalar("SELECT next_offset FROM partition_state WHERE partition=$1")
            .bind(p)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        next,
        high + 1000,
        "nothing skipped or rewritten while halted"
    );
    drop(undo); // operator fix: put the offset back; the halted owner lets go and it resumes
    let t = Instant::now();
    loop {
        let (owner_live, lease_ok): (bool, bool) = sqlx::query_as(
            "SELECT owner IN (SELECT id FROM processors WHERE heartbeat_at > now() - interval '10 seconds'), lease_until > now() FROM partition_state WHERE partition=$1",
        )
        .bind(p)
        .fetch_one(&pool)
        .await
        .unwrap();
        if owner_live && lease_ok && !all_metrics().await.contains(&halted) {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(60),
            "partition {p} did not resume"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

// ---------- L4 under failure ----------

/// H1: a gateway that cannot reach Kafka answers 503 within ~500 ms and nothing is applied.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn h1_no_kafka_is_503() {
    let mut gw = Command::new(bin("moneta"))
        .args([
            "http",
            "--addr",
            "127.0.0.1:18080",
            "--brokers",
            "127.0.0.1:9",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut undo = Undo::default();
    let pid = gw.id();
    undo.push(move || signal("KILL", pid));
    let c = reqwest::Client::new();
    let base = "http://127.0.0.1:18080";
    for _ in 0..50 {
        if c.get(format!("{base}/healthz")).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (id, cmp) = (
        Uuid::new_v4(),
        format!("cmp_h1{}", &Uuid::new_v4().simple().to_string()[..8]),
    );
    let t = Instant::now();
    let (s, b) = post(&c, base, &tx(id, &cmp, "cargo", "1.00")).await;
    let took = t.elapsed();
    assert_eq!(s, 503, "{b}");
    assert!(took < Duration::from_millis(900), "503 after {took:?}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let r = c
        .get(format!("{GATEWAY}/v1/companies/{cmp}/transactions/{id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404, "a 503 must not be applied");
    let _ = gw.kill();
    let _ = gw.wait();
    drop(undo);
}

/// H2: refund undecided at 950 ms → 202 en_proceso; once processed, a resend answers 200.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "chaos: needs the stack"]
async fn h2_refund_en_proceso_then_decided() {
    let c = reqwest::Client::new();
    let cmp = format!("cmp_h2{}", &Uuid::new_v4().simple().to_string()[..8]);
    let (s, _) = post(&c, GATEWAY, &tx(Uuid::new_v4(), &cmp, "cargo", "10.00")).await;
    assert_eq!(s, 202);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut undo = Undo::default();
    undo.push(|| {
        for p in processors() {
            signal("CONT", p);
        }
    });
    for p in processors() {
        signal("STOP", p);
    }
    let refund = tx(Uuid::new_v4(), &cmp, "devolucion", "4.00");
    let t = Instant::now();
    let (s, b) = post(&c, GATEWAY, &refund).await;
    assert_eq!((s, b["estado"].as_str()), (202, Some("en_proceso")), "{b}");
    assert!(
        t.elapsed() < Duration::from_millis(1200),
        "{:?}",
        t.elapsed()
    );
    drop(undo); // processors resume and apply it
    let t = Instant::now();
    loop {
        let (s, b) = post(&c, GATEWAY, &refund).await;
        if s == 200 {
            assert_eq!(b["estado"].as_str(), Some("aceptada"), "{b}");
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(30), "still {s} {b}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
