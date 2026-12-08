//! Gateway + read API (CONTRACTS §0.4–§6).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use axum::body::{Body, to_bytes};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Days, NaiveDate, Utc};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::Producer;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::Row;
use tokio::sync::oneshot;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use uuid::Uuid;

use crate::db::Db;
use crate::model::{
    self, Command, DECISION_PARTITIONS, Decision, FieldError, RawObject, TOPIC_COMMANDS,
    TOPIC_DECISIONS, Tipo, TxIn, TxMsg, fmt_ts, hex, parse_date, parse_uuid, partition_for,
    payload_hash, valid_company_id,
};
use crate::money::Importe;

const MAX_SINGLE: usize = 4 * 1024;
const MAX_BATCH: usize = 1024 * 1024;
const REFUND_WAIT: Duration = Duration::from_millis(950);
/// Hard budget for a refund response (SLA 1000 ms); past it the answer is `en_proceso`.
const REFUND_DEADLINE: Duration = Duration::from_millis(990);
/// Upper bound on waiting for a Kafka ack (librdkafka's own timeout scan is ~1 s coarse).
const DELIVERY_WAIT: Duration = Duration::from_millis(500);

pub struct App {
    pub db: Db,
    producer: FutureProducer,
    decisions: StreamConsumer,
    pending: Mutex<HashMap<Uuid, Vec<oneshot::Sender<Decision>>>>,
}

pub async fn run(addr: &str, brokers: &str, db: Db) -> Result<()> {
    let router = router(App::new(brokers, db)?);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(addr, "http listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(crate::shutdown_signal())
        .await?;
    Ok(())
}

impl App {
    /// Gateway state + the refund-decision listener task.
    pub fn new(brokers: &str, db: Db) -> Result<Arc<App>> {
        let producer = crate::producer(brokers, 500)?;
        let decisions: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", "moneta-gateway") // never joined: assign only, no commits
            .set("enable.auto.commit", "false")
            .set("fetch.wait.max.ms", "5")
            .create()?;
        let mut tpl = TopicPartitionList::new();
        for p in 0..DECISION_PARTITIONS {
            tpl.add_partition_offset(TOPIC_DECISIONS, p, Offset::End)?;
        }
        decisions.assign(&tpl)?;
        let app = Arc::new(App {
            db,
            producer,
            decisions,
            pending: Mutex::new(HashMap::new()),
        });
        tokio::spawn(decision_loop(app.clone()));
        Ok(app)
    }
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/v1/transactions", post(ingest))
        .route("/v1/transactions/lote", post(ingest_batch))
        .route(
            "/v1/companies/{company_id}/transactions/{transaction_id}",
            get(get_transaction),
        )
        .route("/v1/companies/{company_id}/balance", get(balance))
        .route("/v1/companies/{company_id}/dispersions", get(dispersions))
        .route(
            "/v1/companies/{company_id}/dispersions/{dispersion_id}/report",
            get(crate::report::meta),
        )
        .route(
            "/v1/companies/{company_id}/dispersions/{dispersion_id}/report.csv",
            get(crate::report::csv),
        )
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/readyz", get(readyz))
        .fallback(|| async {
            ApiError::new(StatusCode::NOT_FOUND, "no_encontrado", "unknown route")
        })
        .with_state(app)
        .layer(PropagateRequestIdLayer::x_request_id())
        .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
}

// ---------- errors ----------

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    codigo: String,
    mensaje: String,
    campo: Option<&'static str>,
    detalles: Option<Vec<Value>>,
}

impl ApiError {
    pub fn new(status: StatusCode, codigo: &str, mensaje: impl Into<String>) -> Self {
        ApiError {
            status,
            codigo: codigo.into(),
            mensaje: mensaje.into(),
            campo: None,
            detalles: None,
        }
    }
    pub fn field(e: FieldError) -> Self {
        ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            codigo: e.codigo,
            mensaje: e.mensaje,
            campo: e.campo,
            detalles: None,
        }
    }
    pub fn invalid(codigo: &str, campo: &'static str, mensaje: &str) -> Self {
        ApiError {
            campo: Some(campo),
            ..ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, codigo, mensaje)
        }
    }
    pub fn not_found() -> Self {
        ApiError::new(StatusCode::NOT_FOUND, "no_encontrado", "not found")
    }
    fn unavailable() -> Self {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "cola_no_disponible",
            "queue did not acknowledge; outcome unknown, resend the identical body",
        )
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error = %e, "internal error");
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "error_interno",
            "internal error; outcome unknown",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut err =
            json!({ "codigo": self.codigo, "mensaje": self.mensaje, "campo": self.campo });
        if let Some(d) = self.detalles {
            err["detalles"] = Value::Array(d);
        }
        let mut r = (self.status, Json(json!({ "error": err }))).into_response();
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        r
    }
}

type ApiResult = Result<Response, ApiError>;

// ---------- ingest ----------

async fn read_json(req: Request, limit: usize) -> Result<RawObject, ApiError> {
    let ct = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if ct.split(';').next().map(str::trim) != Some("application/json") {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content_type_invalido",
            "Content-Type must be application/json",
        ));
    }
    let body = to_bytes(req.into_body(), limit).await.map_err(|_| {
        ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "cuerpo_muy_grande",
            format!("body exceeds {limit} bytes"),
        )
    })?;
    serde_json::from_slice(&body).map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "json_invalido",
            "body is not a JSON object",
        )
    })
}

fn enqueue(
    app: &App,
    tx: &TxIn,
    recibida_en: DateTime<Utc>,
) -> Result<rdkafka::producer::DeliveryFuture, ApiError> {
    let payload = serde_json::to_vec(&Command::Transaccion(TxMsg::new(tx, recibida_en)))
        .expect("serializable");
    let record = FutureRecord::to(TOPIC_COMMANDS)
        .partition(partition_for(&tx.company_id))
        .key(&tx.company_id)
        .payload(&payload);
    app.producer.send_result(record).map_err(|(e, _)| {
        tracing::warn!(error = %e, "enqueue failed");
        ApiError::unavailable()
    })
}

/// Waits for the broker ack, at most DELIVERY_WAIT (503 = outcome unknown, resend identical).
async fn delivered(f: rdkafka::producer::DeliveryFuture) -> Result<(), ApiError> {
    let Ok(r) = tokio::time::timeout(DELIVERY_WAIT, f).await else {
        metrics::counter!("moneta_ingest_unavailable_total").increment(1);
        return Err(ApiError::unavailable());
    };
    match r {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((e, _))) => {
            tracing::warn!(error = %e, "kafka delivery failed");
            metrics::counter!("moneta_ingest_unavailable_total").increment(1);
            Err(ApiError::unavailable())
        }
        Err(_) => Err(ApiError::unavailable()),
    }
}

async fn ingest(State(app): State<Arc<App>>, req: Request) -> ApiResult {
    let recibida_en = Utc::now();
    let obj = read_json(req, MAX_SINGLE).await?;
    let tx = model::validate_tx(&obj, recibida_en).map_err(ApiError::field)?;
    if tx.tipo == Tipo::Devolucion {
        return refund(&app, tx, recibida_en).await;
    }
    delivered(enqueue(&app, &tx, recibida_en)?).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "transaction_id": tx.transaction_id, "estado": "recibida" })),
    )
        .into_response())
}

async fn ingest_batch(State(app): State<Arc<App>>, req: Request) -> ApiResult {
    let recibida_en = Utc::now();
    let obj = read_json(req, MAX_BATCH).await?;
    if obj.keys().any(|k| k != "transacciones") {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "campo_desconocido",
            "only `transacciones` is allowed",
        ));
    }
    let items: Vec<Box<serde_json::value::RawValue>> = obj
        .get("transacciones")
        .and_then(|r| serde_json::from_str(r.get()).ok())
        .filter(|v: &Vec<_>| (1..=1000).contains(&v.len()))
        .ok_or_else(|| {
            ApiError::invalid(
                "transacciones_invalido",
                "transacciones",
                "transacciones must be an array of 1..1000 objects",
            )
        })?;
    let mut txs = Vec::with_capacity(items.len());
    let mut detalles = Vec::new();
    let mut seen = HashSet::new();
    for (i, raw) in items.iter().enumerate() {
        let res = serde_json::from_str::<RawObject>(raw.get())
            .map_err(|_| FieldError {
                codigo: "json_invalido".into(),
                campo: None,
                mensaje: "item is not an object".into(),
            })
            .and_then(|o| model::validate_tx(&o, recibida_en))
            .and_then(|tx| match tx.tipo {
                Tipo::Devolucion => Err(FieldError {
                    codigo: "tipo_no_permitido_en_lote".into(),
                    campo: Some("tipo"),
                    mensaje: "refunds need the single endpoint".into(),
                }),
                _ if !seen.insert(tx.transaction_id) => Err(FieldError {
                    codigo: "transaction_id_repetido_en_lote".into(),
                    campo: Some("transaction_id"),
                    mensaje: "repeated in batch".into(),
                }),
                _ => Ok(tx),
            });
        match res {
            Ok(tx) => txs.push(tx),
            Err(e) => detalles.push(json!({ "indice": i, "codigo": e.codigo, "campo": e.campo })),
        }
    }
    if !detalles.is_empty() {
        let codigo = detalles[0]["codigo"]
            .as_str()
            .unwrap_or("lote_invalido")
            .to_owned();
        return Err(ApiError {
            detalles: Some(detalles),
            ..ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                &codigo,
                "invalid items; nothing was published",
            )
        });
    }
    // Enqueue in array order, then wait for every ack.
    let mut futs = Vec::with_capacity(txs.len());
    for tx in &txs {
        futs.push(enqueue(&app, tx, recibida_en)?);
    }
    for r in futures::future::join_all(futs.into_iter().map(delivered)).await {
        r?;
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "recibidas": txs.len() })),
    )
        .into_response())
}

// ---------- refunds (PLAN §3.2) ----------

#[derive(Serialize)]
struct RefundBody {
    transaction_id: Uuid,
    estado: String,
    motivo: Option<String>,
    saldo_total_resultante: Option<Importe>,
}

async fn refund(app: &App, tx: TxIn, recibida_en: DateTime<Utc>) -> ApiResult {
    metrics::counter!("moneta_refunds_total").increment(1);
    let hash = hex(&payload_hash(&tx));
    let (sender, rx) = oneshot::channel();
    app.pending
        .lock()
        .expect("poisoned")
        .entry(tx.transaction_id)
        .or_default()
        .push(sender);
    let result = refund_inner(app, &tx, &hash, recibida_en, rx).await;
    let mut pending = app.pending.lock().expect("poisoned");
    if let Some(v) = pending.get_mut(&tx.transaction_id) {
        v.retain(|s| !s.is_closed());
        if v.is_empty() {
            pending.remove(&tx.transaction_id);
        }
    }
    result
}

async fn refund_inner(
    app: &App,
    tx: &TxIn,
    hash: &str,
    recibida_en: DateTime<Utc>,
    rx: oneshot::Receiver<Decision>,
) -> ApiResult {
    let elapsed = || (Utc::now() - recibida_en).to_std().unwrap_or_default();
    delivered(enqueue(app, tx, recibida_en)?).await?;
    let decided = match tokio::time::timeout(REFUND_WAIT.saturating_sub(elapsed()), rx).await {
        Ok(Ok(d)) => Some((
            d.payload_hash,
            d.estado,
            d.motivo,
            d.saldo_total_resultante_centavos,
        )),
        _ => {
            metrics::counter!("moneta_refund_wait_timeout_total").increment(1);
            // The command is durably enqueued: if the lookup can't answer in time, say `en_proceso`.
            match tokio::time::timeout(
                REFUND_DEADLINE.saturating_sub(elapsed()),
                lookup_decision(app, tx.transaction_id),
            )
            .await
            {
                Ok(Ok(d)) => d,
                Ok(Err(e)) => {
                    tracing::warn!(codigo = %e.codigo, mensaje = %e.mensaje, "refund decision lookup failed");
                    None
                }
                Err(_) => None,
            }
        }
    };
    let Some((stored_hash, estado, motivo, saldo)) = decided else {
        metrics::counter!("moneta_refund_en_proceso_total").increment(1);
        let body = RefundBody {
            transaction_id: tx.transaction_id,
            estado: "en_proceso".into(),
            motivo: None,
            saldo_total_resultante: None,
        };
        return Ok((StatusCode::ACCEPTED, Json(body)).into_response());
    };
    if stored_hash != hash {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "transaction_id_duplicado",
            "transaction_id already used with a different payload",
        ));
    }
    let body = RefundBody {
        transaction_id: tx.transaction_id,
        estado,
        motivo,
        saldo_total_resultante: Some(Importe(saldo)),
    };
    Ok((StatusCode::OK, Json(body)).into_response())
}

type Decided = (String, String, Option<String>, i64);

async fn lookup_decision(app: &App, id: Uuid) -> Result<Option<Decided>, ApiError> {
    let row = app
        .db
        .read(|mut c| async move {
            sqlx::query(
                "SELECT payload_hash, estado::text, motivo, saldo_total_resultante FROM transactions
                  WHERE transaction_id=$1 AND payload_hash IS NOT NULL",
            )
            .bind(id)
            .fetch_optional(&mut *c)
            .await
        })
        .await?;
    Ok(row.map(|r| {
        let h: Vec<u8> = r.get(0);
        let estado: String = r.get(1);
        (
            hex(&h),
            if estado == "aplicada" {
                "aceptada".into()
            } else {
                "rechazada".into()
            },
            r.get(2),
            r.get(3),
        )
    }))
}

async fn decision_loop(app: Arc<App>) {
    loop {
        match app.decisions.recv().await {
            Ok(m) => {
                let Some(Ok(d)) = m.payload().map(serde_json::from_slice::<Decision>) else {
                    continue;
                };
                let waiters = app
                    .pending
                    .lock()
                    .expect("poisoned")
                    .remove(&d.transaction_id);
                for w in waiters.into_iter().flatten() {
                    let _ = w.send(d.clone());
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "decision consumer error");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Kafka only (CONTRACTS §6): reads fall back to the primary; a decision missed while the
/// decision consumer starts is still answered by the fenced lookup.
async fn readyz(State(app): State<Arc<App>>) -> StatusCode {
    let producer = app.producer.clone();
    let ok = tokio::task::spawn_blocking(move || {
        producer
            .client()
            .fetch_metadata(Some(TOPIC_COMMANDS), Timeout::After(Duration::from_secs(1)))
            .is_ok()
    })
    .await
    .unwrap_or(false);
    if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

// ---------- reads ----------

pub fn check_company(c: &str) -> Result<(), ApiError> {
    if valid_company_id(c) {
        Ok(())
    } else {
        Err(ApiError::invalid(
            "company_id_invalido",
            "company_id",
            "company_id must match ^cmp_[A-Za-z0-9]{1,32}$",
        ))
    }
}

async fn get_transaction(
    State(app): State<Arc<App>>,
    Path((company, tid)): Path<(String, String)>,
) -> ApiResult {
    check_company(&company)?;
    let id = parse_uuid(&tid).ok_or_else(|| {
        ApiError::invalid(
            "transaction_id_invalido",
            "transaction_id",
            "transaction_id must be a canonical lowercase UUID",
        )
    })?;
    let company2 = company.clone();
    let row = app
        .db
        .read(|mut c| {
            let company = company2.clone();
            async move {
                sqlx::query(
                    "SELECT tipo::text, monto_centavos, fecha_creacion, fecha_disponibilidad, estado::text, motivo, seq,
                            saldo_total_resultante, fecha_efectiva, recibida_en, procesada_en
                       FROM transactions WHERE company_id=$1 AND transaction_id=$2 AND payload_hash IS NOT NULL",
                )
                .bind(company)
                .bind(id)
                .fetch_optional(&mut *c)
                .await
            }
        })
        .await?
        .ok_or_else(ApiError::not_found)?;
    let fc: DateTime<Utc> = row.get(2);
    let fe: Option<NaiveDate> = row.get(8);
    let rec: DateTime<Utc> = row.get(9);
    let proc_: DateTime<Utc> = row.get(10);
    #[derive(Serialize)]
    struct View {
        transaction_id: Uuid,
        company_id: String,
        tipo: String,
        monto: Importe,
        fecha_creacion: String,
        fecha_disponibilidad: NaiveDate,
        estado: String,
        motivo: Option<String>,
        seq: i64,
        saldo_total_resultante: Importe,
        fecha_efectiva: Option<NaiveDate>,
        recibida_en: String,
        procesada_en: String,
    }
    Ok(Json(View {
        transaction_id: id,
        company_id: company,
        tipo: row.get(0),
        monto: Importe(row.get(1)),
        fecha_creacion: fmt_ts(fc),
        fecha_disponibilidad: row.get(3),
        estado: row.get(4),
        motivo: row.get(5),
        seq: row.get(6),
        saldo_total_resultante: Importe(row.get(7)),
        fecha_efectiva: fe,
        recibida_en: fmt_ts(rec),
        procesada_en: fmt_ts(proc_),
    })
    .into_response())
}

/// Balance in one round-trip (PLAN §3.6). "Today" is the UTC date whatever the session TimeZone.
pub const BALANCE_SQL: &str = "SELECT t.saldo_total_resultante, t.procesada_en, t.ultima_transaccion_id,
        COALESCE((SELECT SUM(cargos_en_fecha_centavos) FROM dispersions d
                   WHERE d.company_id=$1 AND d.estado='proyectada' AND d.fecha > (now() AT TIME ZONE 'UTC')::date), 0)::int8
   FROM transactions t WHERE t.company_id=$1 ORDER BY t.seq DESC LIMIT 1";

async fn balance(State(app): State<Arc<App>>, Path(company): Path<String>) -> ApiResult {
    check_company(&company)?;
    let company2 = company.clone();
    let row = app
        .db
        .read(|mut c| {
            let company = company2.clone();
            async move {
                sqlx::query(BALANCE_SQL)
                    .bind(company)
                    .fetch_optional(&mut *c)
                    .await
            }
        })
        .await?
        .ok_or_else(ApiError::not_found)?;
    let total: i64 = row.get(0);
    let pendiente: i64 = row.get(3);
    let at: DateTime<Utc> = row.get(1);
    #[derive(Serialize)]
    struct View {
        company_id: String,
        saldo_total: Importe,
        saldo_disponible: Importe,
        saldo_pendiente: Importe,
        actualizado_al: String,
        ultima_transaccion_id: Uuid,
    }
    Ok(Json(View {
        company_id: company,
        saldo_total: Importe(total),
        saldo_disponible: Importe(total - pendiente),
        saldo_pendiente: Importe(pendiente),
        actualizado_al: fmt_ts(at),
        ultima_transaccion_id: row.get(2),
    })
    .into_response())
}

async fn dispersions(
    State(app): State<Arc<App>>,
    Path(company): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult {
    check_company(&company)?;
    let raw = q
        .get("fecha")
        .ok_or_else(|| ApiError::invalid("fecha_requerida", "fecha", "fecha is required"))?;
    let today = Utc::now().date_naive();
    let fecha = parse_date(raw)
        .filter(|f| {
            *f >= NaiveDate::from_ymd_opt(2020, 1, 1).expect("date") && *f <= today + Days::new(366)
        })
        .ok_or_else(|| {
            ApiError::invalid(
                "fecha_invalida",
                "fecha",
                "fecha must be YYYY-MM-DD within [2020-01-01, today+366d]",
            )
        })?;
    let id = model::dispersion_id(fecha, &company);
    let company2 = company.clone();
    let (exists, row) = app
        .db
        .read(|mut c| {
            let (company, id) = (company2.clone(), id.clone());
            async move {
                let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM transactions WHERE company_id=$1)")
                    .bind(&company)
                    .fetch_one(&mut *c)
                    .await?;
                let row = sqlx::query(
                    "SELECT d.estado::text, d.monto_centavos, d.transacciones, d.creada_en, d.cerrada_en, d.resuelta_en, d.payout_id,
                            p.fase::text, p.enviada_en, COALESCE(p.intentos, 0), p.ultimo_error,
                            (SELECT target FROM carries WHERE source = d.dispersion_id),
                            ARRAY(SELECT source FROM carries WHERE target = d.dispersion_id ORDER BY source)
                       FROM dispersions d LEFT JOIN payouts p USING (dispersion_id) WHERE d.dispersion_id=$1",
                )
                .bind(&id)
                .fetch_optional(&mut *c)
                .await?;
                Ok((exists, row))
            }
        })
        .await?;
    if !exists {
        return Err(ApiError::not_found());
    }
    #[derive(Serialize)]
    struct Item {
        dispersion_id: String,
        monto: Importe,
        estado: String,
        transacciones: i64,
        creada_en: String,
        cerrada_en: Option<String>,
        enviada_en: Option<String>,
        resuelta_en: Option<String>,
        intentos: i32,
        ultimo_error: Option<String>,
        payout_id: Option<String>,
        arrastrada_a: Option<String>,
        arrastres: Vec<String>,
    }
    #[derive(Serialize)]
    struct View {
        company_id: String,
        fecha: NaiveDate,
        dispersiones: Vec<Item>,
    }
    let dispersiones = row
        .map(|r| {
            let estado: String = r.get(0);
            let fase: Option<String> = r.get(7);
            Item {
                dispersion_id: id.clone(),
                monto: Importe(r.get(1)),
                estado: derived_estado(&estado, fase.as_deref()),
                transacciones: r.get(2),
                creada_en: fmt_ts(r.get(3)),
                cerrada_en: r.get::<Option<DateTime<Utc>>, _>(4).map(fmt_ts),
                enviada_en: r.get::<Option<DateTime<Utc>>, _>(8).map(fmt_ts),
                resuelta_en: r.get::<Option<DateTime<Utc>>, _>(5).map(fmt_ts),
                intentos: r.get(9),
                ultimo_error: r.get(10),
                payout_id: r.get(6),
                arrastrada_a: r.get(11),
                arrastres: r.get(12),
            }
        })
        .into_iter()
        .collect();
    Ok(Json(View {
        company_id: company,
        fecha,
        dispersiones,
    })
    .into_response())
}

/// `enviada` = closed and a POST has been attempted (derived from the payout record).
pub fn derived_estado(estado: &str, fase: Option<&str>) -> String {
    if estado == "cerrada" && fase == Some("enviada") {
        "enviada".into()
    } else {
        estado.into()
    }
}

pub fn header_map(pairs: &[(&'static str, String)]) -> HeaderMap {
    let mut h = HeaderMap::new();
    for (k, v) in pairs {
        if let Ok(v) = HeaderValue::from_str(v) {
            h.insert(*k, v);
        }
    }
    h
}

pub fn stream_body(rx: tokio::sync::mpsc::Receiver<Result<bytes::Bytes, std::io::Error>>) -> Body {
    Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx))
}
