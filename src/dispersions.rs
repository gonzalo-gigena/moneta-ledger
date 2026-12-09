//! Dispersions role (PLAN §3.5): 01:00 UTC cutoff trigger + payout worker
//! (bank account first, then payment). Each DB step is a short lock-first transaction;
//! no lock is held across HTTP; backoff releases the lease.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use axum::http::StatusCode;
use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, Utc};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::model::{
    Command, CorteMsg, PARTITIONS, ResueltaMsg, Resultado, SCHEMA_V, TOPIC_COMMANDS,
    parse_dispersion_id, partition_for,
};
use crate::money::Importe;

pub async fn run(
    brokers: &str,
    pool: PgPool,
    accounts_url: String,
    payments_url: String,
) -> Result<()> {
    let producer = crate::producer(brokers, 5_000)?;
    let w = Arc::new(Worker::new(
        Uuid::new_v4(),
        pool,
        producer,
        Apis::new(accounts_url, payments_url)?,
        TOPIC_COMMANDS,
    ));
    tokio::spawn(cutoff_loop(w.clone()));
    let shutdown = crate::shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        let n = match w.claim_and_work().await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(error = %e, "payout round failed");
                0
            }
        };
        let idle = if n == CLAIM_BATCH {
            Duration::ZERO
        } else {
            Duration::from_secs(1)
        };
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            _ = tokio::time::sleep(idle) => {}
        }
    }
}

// ---------- cutoff ----------

fn cutoff_target(now: DateTime<Utc>) -> NaiveDate {
    let today = now.date_naive();
    if now.time() >= NaiveTime::from_hms_opt(1, 0, 0).expect("time") {
        today
    } else {
        today.pred_opt().expect("date")
    }
}

/// Every instance runs it; `corte` is idempotent. At 01:00 every partition is behind, so it
/// sends to all 64; the 60 s catch-up re-sends to partitions whose `cerrado_hasta` is behind.
async fn cutoff_loop(w: Arc<Worker>) {
    loop {
        if let Err(e) = w.send_cortes().await {
            tracing::warn!(error = %e, "cutoff round failed");
        }
        let now = Utc::now();
        let next_0100 = (cutoff_target(now) + TimeDelta::days(1))
            .and_hms_opt(1, 0, 0)
            .expect("time")
            .and_utc();
        let wait = (next_0100 - now)
            .to_std()
            .unwrap_or_default()
            .min(Duration::from_secs(60));
        tokio::time::sleep(wait).await;
    }
}

// ---------- outbound APIs (CONTRACTS §8, §9) ----------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cuenta {
    pub clabe: String,
    pub banco: String,
    pub titular: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Account {
    Ok(Cuenta),
    NotFound,
    Invalid,
    ClientError(u16),
    Unavailable(String),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Post {
    Ok(Option<String>),
    Error(String),
    /// 400/422: only meaningful on the re-POST after `no_encontrado`.
    Rejected(u16),
    Unknown(String),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Check {
    Ok,
    Error,
    EnProceso,
    NoEncontrado,
    Unknown(String),
}

pub fn valid_clabe(s: &str) -> bool {
    let d: Vec<u32> = s.chars().filter_map(|c| c.to_digit(10)).collect();
    if s.len() != 18 || d.len() != 18 {
        return false;
    }
    let sum: u32 = d[..17]
        .iter()
        .zip([3, 7, 1].iter().cycle())
        .map(|(a, w)| a * w % 10)
        .sum();
    (10 - sum % 10) % 10 == d[17]
}

pub struct Apis {
    http: reqwest::Client,
    accounts: String,
    payments: String,
}

impl Apis {
    pub fn new(accounts: String, payments: String) -> Result<Self> {
        Ok(Apis {
            http: reqwest::Client::builder().build()?,
            accounts,
            payments,
        })
    }

    pub async fn bank_account(&self, company: &str) -> Account {
        let r = self
            .http
            .get(format!(
                "{}/companies/{company}/bank-account",
                self.accounts
            ))
            .timeout(Duration::from_secs(2))
            .send()
            .await;
        let r = match r {
            Ok(r) => r,
            Err(e) => return Account::Unavailable(e.to_string()),
        };
        let status = r.status();
        if status == StatusCode::NOT_FOUND {
            return Account::NotFound;
        }
        if status.is_server_error() {
            return Account::Unavailable(format!("status {status}"));
        }
        if !status.is_success() {
            return Account::ClientError(status.as_u16());
        }
        #[derive(Deserialize)]
        struct Body {
            company_id: String,
            clabe: String,
            banco: String,
            titular: String,
            actualizada_en: String,
        }
        let Ok(b) = r.json::<Body>().await else {
            return Account::Invalid;
        };
        let ok = b.company_id == company
            && valid_clabe(&b.clabe)
            && (1..=100).contains(&b.banco.chars().count())
            && (1..=200).contains(&b.titular.chars().count())
            && DateTime::parse_from_rfc3339(&b.actualizada_en).is_ok();
        if ok {
            Account::Ok(Cuenta {
                clabe: b.clabe,
                banco: b.banco,
                titular: b.titular,
            })
        } else {
            Account::Invalid
        }
    }

    pub async fn post_payout(&self, body: &str) -> Post {
        let r = self
            .http
            .post(format!("{}/payouts", self.payments))
            .header("content-type", "application/json")
            .body(body.to_owned())
            .timeout(Duration::from_secs(30))
            .send()
            .await;
        let r = match r {
            Ok(r) => r,
            Err(e) => return Post::Unknown(e.to_string()),
        };
        let status = r.status();
        if matches!(status.as_u16(), 400 | 422) {
            return Post::Rejected(status.as_u16());
        }
        if !status.is_success() {
            return Post::Unknown(format!("status {status}"));
        }
        #[derive(Deserialize)]
        struct Body {
            payout_id: Option<String>,
            estado: String,
            motivo: Option<String>,
        }
        match r.json::<Body>().await {
            Ok(b) if b.estado == "ok" => Post::Ok(b.payout_id),
            Ok(b) if b.estado == "error" => Post::Error(b.motivo.unwrap_or_default()),
            _ => Post::Unknown("unparseable payout response".into()),
        }
    }

    pub async fn check_payout(&self, key: &str) -> Check {
        let r = self
            .http
            .get(format!("{}/payouts/{key}", self.payments))
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        let r = match r {
            Ok(r) if r.status().is_success() => r,
            Ok(r) => return Check::Unknown(format!("status {}", r.status())),
            Err(e) => return Check::Unknown(e.to_string()),
        };
        match r
            .json::<Value>()
            .await
            .ok()
            .as_ref()
            .and_then(|v| v["estado"].as_str())
        {
            Some("ok") => Check::Ok,
            Some("error") => Check::Error,
            Some("en_proceso") => Check::EnProceso,
            Some("no_encontrado") => Check::NoEncontrado,
            _ => Check::Unknown("unparseable payout status".into()),
        }
    }
}

// ---------- payout worker ----------

const CLAIM_BATCH: usize = 32;

pub struct Worker {
    pub me: Uuid,
    pool: PgPool,
    producer: FutureProducer,
    apis: Apis,
    /// `ledger.commands` in production; tests publish to a private topic.
    topic: String,
}

/// (resultado, payout_id, motivo, resuelta_en) already latched in `payouts`.
type Latched = (String, Option<String>, Option<String>, DateTime<Utc>);

#[derive(Debug, Clone)]
pub struct Claimed {
    pub dispersion_id: String,
    company_id: String,
    monto: i64,
    fase: String,
    request_body: Option<String>,
    enviada_en: Option<DateTime<Utc>>,
    reintentos: i32,
    latched: Option<Latched>,
}

/// Exponential backoff with jitter: `base · 2^step`, capped.
fn backoff(base: Duration, cap: Duration, step: i32) -> TimeDelta {
    let exp = base
        .saturating_mul(1u32 << step.clamp(0, 16) as u32)
        .min(cap);
    let jitter = (Uuid::new_v4().as_u128() % 1000) as u32; // 0..1000 ‰ of 25%
    let d = exp + exp / 4 * jitter / 1000;
    TimeDelta::from_std(d).unwrap_or(TimeDelta::seconds(60))
}

impl Worker {
    pub fn new(
        me: Uuid,
        pool: PgPool,
        producer: FutureProducer,
        apis: Apis,
        topic: impl Into<String>,
    ) -> Self {
        Worker {
            me,
            pool,
            producer,
            apis,
            topic: topic.into(),
        }
    }

    async fn send_cortes(&self) -> Result<()> {
        let target = cutoff_target(Utc::now());
        let behind: Vec<i32> = sqlx::query_scalar(
            "SELECT partition FROM partition_state WHERE cerrado_hasta < $1 ORDER BY partition",
        )
        .bind(target)
        .fetch_all(&self.pool)
        .await?;
        if behind.is_empty() {
            return Ok(());
        }
        tracing::info!(%target, partitions = behind.len(), "sending corte");
        let payload = serde_json::to_vec(&Command::Corte(CorteMsg {
            v: SCHEMA_V,
            fecha: target,
            emitido_en: Utc::now(),
        }))?;
        let sends = behind.iter().map(|&p| {
            debug_assert!(p < PARTITIONS);
            self.producer.send(
                FutureRecord::<(), _>::to(&self.topic)
                    .partition(p)
                    .payload(&payload),
                Duration::from_secs(5),
            )
        });
        for r in futures::future::join_all(sends).await {
            if let Err((e, _)) = r {
                tracing::warn!(error = %e, "corte publish failed (catch-up will retry)");
            }
        }
        Ok(())
    }

    async fn claim_and_work(self: &Arc<Self>) -> Result<usize> {
        let claimed = self.claim().await?;
        let n = claimed.len();
        self.work(claimed).await;
        Ok(n)
    }

    /// Leases up to `CLAIM_BATCH` due payouts of `cerrada` dispersions to this worker for 60 s.
    pub async fn claim(&self) -> Result<Vec<Claimed>> {
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            "SELECT p.dispersion_id, d.company_id, d.monto_centavos, p.fase::text, p.request_body, p.enviada_en, p.reintentos,
                    p.resolucion_publicada::text, p.payout_id, p.ultimo_error, p.resuelta_en
               FROM payouts p JOIN dispersions d USING (dispersion_id)
              WHERE d.estado='cerrada' AND p.proximo_intento_en <= now() AND p.lease_until < now()
              ORDER BY p.proximo_intento_en LIMIT $1 FOR UPDATE OF p SKIP LOCKED",
        )
        .bind(CLAIM_BATCH as i64)
        .fetch_all(&mut *tx)
        .await?;
        let ids: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
        sqlx::query("UPDATE payouts SET lease_owner=$1, lease_until=now()+interval '60 seconds' WHERE dispersion_id = ANY($2)")
            .bind(self.me)
            .bind(&ids)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        let claimed: Vec<Claimed> = rows
            .iter()
            .map(|r| Claimed {
                dispersion_id: r.get(0),
                company_id: r.get(1),
                monto: r.get(2),
                fase: r.get(3),
                request_body: r.get(4),
                enviada_en: r.get(5),
                reintentos: r.get(6),
                latched: r.get::<Option<String>, _>(7).map(|res| {
                    (
                        res,
                        r.get(8),
                        r.get(9),
                        r.get::<Option<DateTime<Utc>>, _>(10)
                            .unwrap_or_else(Utc::now),
                    )
                }),
            })
            .collect();
        Ok(claimed)
    }

    /// Runs every claimed payout one step forward (errors are logged; the lease expires and it is retried).
    pub async fn work(self: &Arc<Self>, claimed: Vec<Claimed>) {
        let work = claimed.into_iter().map(|c| {
            let w = self.clone();
            async move {
                if let Err(e) = w.handle(&c).await {
                    tracing::warn!(dispersion_id = %c.dispersion_id, error = %e, "payout step failed (lease expires, retried)");
                }
            }
        });
        futures::future::join_all(work).await;
    }

    /// `SELECT … FOR UPDATE`, verify we still hold the lease and the phase is as expected, then `update`.
    async fn locked_update(
        &self,
        id: &str,
        fase: &str,
        update: &str,
        binds: &[Option<String>],
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT lease_owner, fase::text, resolucion_publicada IS NULL FROM payouts WHERE dispersion_id=$1 FOR UPDATE")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
        let (owner, cur, open): (Option<Uuid>, String, bool) = (row.get(0), row.get(1), row.get(2));
        if owner != Some(self.me) || cur != fase || !open {
            bail!("lease lost or state moved (owner {owner:?}, fase {cur})");
        }
        let mut q = sqlx::query(update).bind(id);
        for b in binds {
            q = q.bind(b.clone());
        }
        q.execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn backoff(&self, c: &Claimed, base: Duration, cap: Duration, error: &str) -> Result<()> {
        let next = Utc::now() + backoff(base, cap, c.reintentos);
        self.locked_update(
            &c.dispersion_id,
            &c.fase,
            "UPDATE payouts SET reintentos = reintentos + 1, proximo_intento_en = $2::timestamptz, ultimo_error = left($3, 500),
                    lease_owner = NULL, lease_until = '-infinity' WHERE dispersion_id=$1",
            &[Some(next.to_rfc3339()), Some(error.to_owned())],
        )
        .await
    }

    /// Latch the resolution (exactly once), then publish it to the company's partition.
    async fn resolve(
        &self,
        c: &Claimed,
        r: Resultado,
        payout_id: Option<String>,
        motivo: Option<String>,
    ) -> Result<()> {
        // Exactly what the latch stores (µs, ≤ 500 chars), so a re-publish is byte-identical.
        let at = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).expect("in range");
        let motivo = motivo.map(|m| m.chars().take(500).collect::<String>());
        self.locked_update(
            &c.dispersion_id,
            &c.fase,
            "UPDATE payouts SET resolucion_publicada = $2::resol_po, payout_id = $3, ultimo_error = left($4, 500), resuelta_en = $5::timestamptz
              WHERE dispersion_id=$1 AND resolucion_publicada IS NULL",
            &[Some(r.as_str().into()), payout_id.clone(), motivo.clone(), Some(at.to_rfc3339())],
        )
        .await?;
        if r == Resultado::Fallida {
            metrics::counter!("moneta_payout_fallida_total").increment(1);
        }
        self.publish(c, r, payout_id, motivo, at).await
    }

    async fn publish(
        &self,
        c: &Claimed,
        r: Resultado,
        payout_id: Option<String>,
        motivo: Option<String>,
        at: DateTime<Utc>,
    ) -> Result<()> {
        let msg = Command::DispersionResuelta(ResueltaMsg {
            v: SCHEMA_V,
            company_id: c.company_id.clone(),
            dispersion_id: c.dispersion_id.clone(),
            resultado: r,
            payout_id,
            motivo,
            resuelta_en: at,
        });
        let payload = serde_json::to_vec(&msg)?;
        self.producer
            .send(
                FutureRecord::to(&self.topic)
                    .partition(partition_for(&c.company_id))
                    .key(&c.company_id)
                    .payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .map_err(|(e, _)| anyhow::anyhow!("publish resolution: {e}"))?;
        // Don't spin while the processor applies it; a re-claim (still `cerrada`) re-publishes.
        sqlx::query("UPDATE payouts SET proximo_intento_en = now() + interval '60 seconds', lease_owner = NULL, lease_until = '-infinity'
                      WHERE dispersion_id=$1 AND lease_owner=$2")
            .bind(&c.dispersion_id)
            .bind(self.me)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn handle(&self, c: &Claimed) -> Result<()> {
        if let Some((res, payout_id, motivo, at)) = &c.latched {
            let r = Resultado::parse(res).ok_or_else(|| anyhow::anyhow!("bad latched value"))?;
            return self
                .publish(c, r, payout_id.clone(), motivo.clone(), *at)
                .await;
        }
        match c.fase.as_str() {
            "pendiente" => self.send_new(c).await,
            _ => self.reconcile(c).await,
        }
    }

    async fn send_new(&self, c: &Claimed) -> Result<()> {
        let cuenta = match self.apis.bank_account(&c.company_id).await {
            Account::Ok(cuenta) => cuenta,
            Account::NotFound => {
                return self
                    .resolve(
                        c,
                        Resultado::Fallida,
                        None,
                        Some("sin_cuenta_bancaria".into()),
                    )
                    .await;
            }
            Account::Invalid => {
                return self
                    .resolve(c, Resultado::Fallida, None, Some("cuenta_invalida".into()))
                    .await;
            }
            Account::ClientError(s) => {
                tracing::error!(dispersion_id = %c.dispersion_id, status = s, "ALERT accounts API client error");
                return self
                    .resolve(
                        c,
                        Resultado::Fallida,
                        None,
                        Some(format!("cuenta_error_{s}")),
                    )
                    .await;
            }
            Account::Unavailable(e) => {
                let (fecha, _) = parse_dispersion_id(&c.dispersion_id)
                    .ok_or_else(|| anyhow::anyhow!("bad id"))?;
                if Utc::now() >= fecha.and_hms_opt(23, 0, 0).expect("time").and_utc() {
                    return self
                        .resolve(
                            c,
                            Resultado::Fallida,
                            None,
                            Some("cuenta_no_disponible".into()),
                        )
                        .await;
                }
                return self
                    .backoff(
                        c,
                        Duration::from_secs(1),
                        Duration::from_secs(60),
                        &format!("cuenta_no_disponible: {e}"),
                    )
                    .await;
            }
        };
        let body = serde_json::to_string(&json!({
            "idempotency_key": c.dispersion_id,
            "company_id": c.company_id,
            "monto": Importe(c.monto),
            "moneda": "MXN",
            "cuenta_bancaria": cuenta,
        }))?;
        // Committed BEFORE the POST: from here on we only reconcile, never POST blindly.
        self.locked_update(
            &c.dispersion_id,
            "pendiente",
            "UPDATE payouts SET fase='enviada', request_body=$2, intentos=intentos+1, enviada_en=now(), reintentos=0 WHERE dispersion_id=$1",
            &[Some(body.clone())],
        )
        .await?;
        let c = Claimed {
            fase: "enviada".into(),
            request_body: Some(body.clone()),
            reintentos: 0,
            ..c.clone()
        };
        match self.apis.post_payout(&body).await {
            Post::Ok(id) => self.resolve(&c, Resultado::Pagada, id, None).await,
            Post::Error(m) => {
                self.resolve(
                    &c,
                    Resultado::Fallida,
                    None,
                    Some(format!("payout_error: {m}")),
                )
                .await
            }
            Post::Rejected(s) => {
                self.backoff(
                    &c,
                    Duration::from_secs(2),
                    Duration::from_secs(300),
                    &format!("post rejected {s}; reconciling"),
                )
                .await
            }
            Post::Unknown(e) => {
                self.backoff(
                    &c,
                    Duration::from_secs(2),
                    Duration::from_secs(300),
                    &format!("post unknown: {e}"),
                )
                .await
            }
        }
    }

    async fn reconcile(&self, c: &Claimed) -> Result<()> {
        match self.apis.check_payout(&c.dispersion_id).await {
            Check::Ok => self.resolve(c, Resultado::Pagada, None, None).await,
            Check::Error => {
                self.resolve(c, Resultado::Fallida, None, Some("payout_error".into()))
                    .await
            }
            Check::EnProceso => {
                if c.enviada_en
                    .is_some_and(|t| Utc::now() - t > TimeDelta::hours(6))
                {
                    tracing::error!(dispersion_id = %c.dispersion_id, "ALERT payout en_proceso > 6 h");
                    metrics::counter!("moneta_payout_en_proceso_alert_total").increment(1);
                }
                self.backoff(
                    c,
                    Duration::from_secs(2),
                    Duration::from_secs(300),
                    "en_proceso",
                )
                .await
            }
            Check::NoEncontrado => {
                // Safe: the key was never paid. Re-send the stored body byte-for-byte.
                let body = c
                    .request_body
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("enviada without stored body"))?;
                self.locked_update(
                    &c.dispersion_id,
                    "enviada",
                    "UPDATE payouts SET intentos=intentos+1 WHERE dispersion_id=$1",
                    &[],
                )
                .await?;
                match self.apis.post_payout(&body).await {
                    Post::Ok(id) => self.resolve(c, Resultado::Pagada, id, None).await,
                    Post::Error(m) => {
                        self.resolve(
                            c,
                            Resultado::Fallida,
                            None,
                            Some(format!("payout_error: {m}")),
                        )
                        .await
                    }
                    Post::Rejected(s) => {
                        // A12: "not found, then rejected" does not prove it was never paid, so the
                        // money stays reserved (no `fallida`, no carry) until an operator resolves it.
                        // Kept on a slow GET loop: a payout that shows up later still resolves `pagada`.
                        tracing::error!(dispersion_id = %c.dispersion_id, status = s, "ALERT payout rejected on re-POST: manual review");
                        metrics::counter!("moneta_payout_revision_manual_total").increment(1);
                        self.backoff(
                            c,
                            Duration::from_secs(300),
                            Duration::from_secs(6 * 3600),
                            &format!("payout_rechazado {s}: revision_manual"),
                        )
                        .await
                    }
                    Post::Unknown(e) => {
                        self.backoff(
                            c,
                            Duration::from_secs(2),
                            Duration::from_secs(300),
                            &format!("post unknown: {e}"),
                        )
                        .await
                    }
                }
            }
            Check::Unknown(e) => {
                self.backoff(
                    c,
                    Duration::from_secs(2),
                    Duration::from_secs(300),
                    &format!("check unknown: {e}"),
                )
                .await
            }
        }
    }
}

// ---------- fake external APIs (local runs and e2e) ----------

#[cfg(feature = "fake-apis")]
pub use fake::fake_apis;

#[cfg(feature = "fake-apis")]
mod fake {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use uuid::Uuid;

    use anyhow::Result;
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde_json::{Value, json};

    #[derive(Default)]
    struct Fake {
        payouts: Mutex<HashMap<String, (String, String)>>, // key → (payout_id, estado)
    }

    /// Accounts + Payments fakes. Companies whose id contains `NoBank` have no account;
    /// ids containing `Fail` get `estado: error` from the payments API. `latency_ms` > 0 delays every
    /// response by a uniform random 0..=latency_ms.
    pub async fn fake_apis(addr: &str, latency_ms: u64) -> Result<()> {
        async fn account(Path(company): Path<String>) -> Result<Json<Value>, StatusCode> {
            if company.contains("NoBank") {
                return Err(StatusCode::NOT_FOUND);
            }
            let base = "01218000123456789";
            let sum: u32 = base
                .chars()
                .zip([3, 7, 1].iter().cycle())
                .map(|(c, w)| c.to_digit(10).unwrap_or(0) * w % 10)
                .sum();
            Ok(Json(json!({
                "company_id": company, "clabe": format!("{base}{}", (10 - sum % 10) % 10),
                "banco": "BBVA", "titular": "Comercio Ejemplo SA de CV", "actualizada_en": "2026-11-15T10:00:00-06:00"
            })))
        }
        async fn create(State(f): State<Arc<Fake>>, Json(b): Json<Value>) -> Json<Value> {
            let key = b["idempotency_key"].as_str().unwrap_or_default().to_owned();
            let estado = if b["company_id"]
                .as_str()
                .unwrap_or_default()
                .contains("Fail")
            {
                "error"
            } else {
                "ok"
            };
            let mut m = f.payouts.lock().expect("poisoned");
            let (id, estado) = m
                .entry(key)
                .or_insert_with(|| (format!("po_{}", Uuid::new_v4().simple()), estado.into()))
                .clone();
            Json(
                json!({ "payout_id": id, "estado": estado, "motivo": (estado == "error").then_some("rechazado_por_banco") }),
            )
        }
        async fn status(State(f): State<Arc<Fake>>, Path(key): Path<String>) -> Json<Value> {
            let m = f.payouts.lock().expect("poisoned");
            Json(json!({ "estado": m.get(&key).map_or("no_encontrado", |(_, e)| e.as_str()) }))
        }
        let app = Router::new()
            .route("/companies/{company_id}/bank-account", get(account))
            .route("/payouts", post(create))
            .route("/payouts/{key}", get(status))
            .with_state(Arc::new(Fake::default()))
            .layer(axum::middleware::from_fn(
                move |req, next: axum::middleware::Next| async move {
                    if latency_ms > 0 {
                        let ms = (Uuid::new_v4().as_u128() % (latency_ms as u128 + 1)) as u64;
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    next.run(req).await
                },
            ));
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(addr, "fake accounts + payments APIs listening");
        axum::serve(listener, app).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn clabe() {
        assert!(valid_clabe("012180001234567899"));
        assert!(!valid_clabe("012180001234567891"));
        assert!(!valid_clabe("01218000123456789"));
        assert!(!valid_clabe("01218000123456789a"));
    }

    #[test]
    fn cutoff_targets() {
        let t = |s: &str| cutoff_target(crate::model::parse_ts(s).unwrap()).to_string();
        assert_eq!(t("2026-12-02T00:59:59.999Z"), "2026-12-01");
        assert_eq!(t("2026-12-02T01:00:00Z"), "2026-12-02");
    }

    fn account_body(company: &str, clabe: &str) -> Value {
        json!({"company_id": company, "clabe": clabe, "banco": "BBVA", "titular": "X", "actualizada_en": "2026-11-15T10:00:00-06:00"})
    }

    #[tokio::test]
    async fn bank_account_outcomes() {
        let s = MockServer::start().await;
        let apis = Apis::new(s.uri(), s.uri()).unwrap();
        Mock::given(path("/companies/cmp_ok/bank-account"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(account_body("cmp_ok", "012180001234567899")),
            )
            .mount(&s)
            .await;
        Mock::given(path("/companies/cmp_bad/bank-account"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(account_body("cmp_bad", "012180001234567891")),
            )
            .mount(&s)
            .await;
        Mock::given(path("/companies/cmp_other/bank-account"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(account_body("cmp_x", "012180001234567899")),
            )
            .mount(&s)
            .await;
        Mock::given(path("/companies/cmp_none/bank-account"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&s)
            .await;
        Mock::given(path("/companies/cmp_down/bank-account"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&s)
            .await;
        Mock::given(path("/companies/cmp_slow/bank-account"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(3)))
            .mount(&s)
            .await;
        Mock::given(path("/companies/cmp_403/bank-account"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&s)
            .await;
        assert!(matches!(apis.bank_account("cmp_ok").await, Account::Ok(_)));
        assert_eq!(apis.bank_account("cmp_bad").await, Account::Invalid);
        assert_eq!(apis.bank_account("cmp_other").await, Account::Invalid);
        assert_eq!(apis.bank_account("cmp_none").await, Account::NotFound);
        assert!(matches!(
            apis.bank_account("cmp_down").await,
            Account::Unavailable(_)
        ));
        assert!(matches!(
            apis.bank_account("cmp_slow").await,
            Account::Unavailable(_)
        ));
        assert_eq!(
            apis.bank_account("cmp_403").await,
            Account::ClientError(403)
        );
    }

    #[tokio::test]
    async fn payout_outcomes() {
        let s = MockServer::start().await;
        let apis = Apis::new(s.uri(), s.uri()).unwrap();
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"payout_id": "po_1", "estado": "ok"})),
            )
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"estado": "error", "motivo": "x"})),
            )
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(422))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("garbage"))
            .mount(&s)
            .await;
        assert_eq!(apis.post_payout("{}").await, Post::Ok(Some("po_1".into())));
        assert_eq!(apis.post_payout("{}").await, Post::Error("x".into()));
        assert!(matches!(apis.post_payout("{}").await, Post::Unknown(_)));
        assert_eq!(apis.post_payout("{}").await, Post::Rejected(422));
        assert!(matches!(apis.post_payout("{}").await, Post::Unknown(_)));

        for (estado, want) in [
            ("ok", Check::Ok),
            ("error", Check::Error),
            ("en_proceso", Check::EnProceso),
            ("no_encontrado", Check::NoEncontrado),
        ] {
            let s = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"estado": estado})))
                .mount(&s)
                .await;
            assert_eq!(
                Apis::new(s.uri(), s.uri()).unwrap().check_payout("k").await,
                want
            );
        }
    }
}
