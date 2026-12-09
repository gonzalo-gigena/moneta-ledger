//! Moneta ledger: balances and daily dispersions. `main.rs` is the CLI; tests use this crate.
#![deny(clippy::float_arithmetic)]

pub mod core;
pub mod db;
pub mod dispersions;
pub mod http;
pub mod model;
pub mod money;
pub mod processor;
pub mod report;

use anyhow::Result;
use rdkafka::ClientConfig;
use rdkafka::producer::FutureProducer;

/// Idempotent, `acks=all` producer. `timeout_ms` bounds delivery (gateway: 500 ms → 503).
pub fn producer(brokers: &str, timeout_ms: u32) -> Result<FutureProducer> {
    Ok(kafka_config(brokers)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("linger.ms", "1")
        .set("compression.type", "lz4")
        .set("message.timeout.ms", timeout_ms.to_string())
        .create()?)
}

/// Base client config for every Kafka client: `bootstrap.servers` plus any `RDKAFKA_*` env var as a
/// librdkafka property, e.g. `RDKAFKA_SECURITY_PROTOCOL=SASL_SSL` → `security.protocol`.
pub fn kafka_config(brokers: &str) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", brokers);
    for (k, v) in std::env::vars() {
        if let Some(prop) = k.strip_prefix("RDKAFKA_") {
            c.set(prop.to_lowercase().replace('_', "."), v);
        }
    }
    c
}

pub async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("signal handler");
    tokio::select! {
        _ = ctrl_c => {},
        _ = term.recv() => {},
    }
}
