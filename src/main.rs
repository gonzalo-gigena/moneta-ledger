#![deny(clippy::float_arithmetic)]

use moneta::{db, dispersions, http, processor};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(about = "Moneta ledger: balances and daily dispersions")]
struct Cli {
    #[command(subcommand)]
    role: Role,
    /// Required by every role but `migrate` and `fake-apis`. No default: a missing setting fails
    /// fast instead of silently reaching a local stack (local values: `deploy/local.env`).
    #[arg(long, env = "KAFKA_BROKERS", global = true)]
    brokers: Option<String>,
    /// Primary (all writes). Add `?sslmode=verify-full` for TLS.
    #[arg(long, env = "DATABASE_URL", global = true)]
    database_url: Option<String>,
    /// Max connections per Postgres pool. Defaults per role: processor 80, http 32 (primary and
    /// each replica), dispersions 16. Size them against `max_connections` (PLAN §4).
    #[arg(long, env = "DB_POOL_MAX", global = true)]
    db_pool_max: Option<u32>,
    /// Prometheus metrics listener.
    #[arg(long, env = "METRICS_ADDR", global = true)]
    metrics_addr: Option<std::net::SocketAddr>,
}

#[derive(Subcommand)]
enum Role {
    /// Apply migrations to the primary.
    Migrate,
    /// Stateless gateway + read API.
    Http {
        #[arg(long, env = "HTTP_ADDR", default_value = "0.0.0.0:8080")]
        addr: String,
        /// LSN-fenced read replicas (comma separated).
        #[arg(long, env = "REPLICA_URLS", value_delimiter = ',', required = true)]
        replica_urls: Vec<String>,
    },
    /// Partition owner: applies the ordered log to Postgres.
    Processor,
    /// 01:00 UTC cutoff trigger + payout worker.
    Dispersions {
        #[arg(long, env = "ACCOUNTS_URL")]
        accounts_url: String,
        #[arg(long, env = "PAYMENTS_URL")]
        payments_url: String,
    },
    /// Fake Accounts + Payments APIs for local runs (not in the production image).
    #[cfg(feature = "fake-apis")]
    FakeApis {
        #[arg(long, default_value = "0.0.0.0:9100")]
        addr: String,
        /// Simulated upstream latency: each response waits a uniform random 0..=N ms.
        #[arg(long, env = "FAKE_LATENCY_MS", default_value_t = 0)]
        latency_ms: u64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,sqlx=warn,rdkafka=warn".into()),
        )
        .init();
    let cli = Cli::parse();
    let brokers = || {
        cli.brokers
            .clone()
            .context("KAFKA_BROKERS (or --brokers) is required")
    };
    let pool_max = |default: u32| cli.db_pool_max.unwrap_or(default);
    let database_url = || {
        cli.database_url
            .clone()
            .context("DATABASE_URL (or --database-url) is required")
    };
    if let Some(addr) = cli.metrics_addr {
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .with_http_listener(addr)
            .install()?;
    }
    match cli.role {
        Role::Migrate => {
            let pool = db::pool(&database_url()?, 2, false).await?;
            sqlx::migrate!().run(&pool).await?;
            tracing::info!("migrations applied");
            Ok(())
        }
        Role::Http { addr, replica_urls } => {
            let db = db::Db::connect(&database_url()?, &replica_urls, pool_max(32)).await?;
            http::run(&addr, &brokers()?, db).await
        }
        Role::Processor => {
            processor::run(
                brokers()?,
                db::pool(&database_url()?, pool_max(80), false).await?,
            )
            .await
        }
        Role::Dispersions {
            accounts_url,
            payments_url,
        } => {
            dispersions::run(
                &brokers()?,
                db::pool(&database_url()?, pool_max(16), false).await?,
                accounts_url,
                payments_url,
            )
            .await
        }
        #[cfg(feature = "fake-apis")]
        Role::FakeApis { addr, latency_ms } => dispersions::fake_apis(&addr, latency_ms).await,
    }
}
