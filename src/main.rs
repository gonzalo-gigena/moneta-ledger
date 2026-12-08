#![deny(clippy::float_arithmetic)]

use moneta::{db, dispersions, http, processor};

use anyhow::Result;
use clap::{Parser, Subcommand};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(about = "Moneta ledger: balances and daily dispersions")]
struct Cli {
    #[command(subcommand)]
    role: Role,
    #[arg(
        long,
        env = "KAFKA_BROKERS",
        default_value = "localhost:19092,localhost:29092,localhost:39092",
        global = true
    )]
    brokers: String,
    /// Primary (all writes).
    #[arg(
        long,
        env = "DATABASE_URL",
        default_value = "postgres://postgres:postgres@localhost:15430/postgres",
        global = true
    )]
    database_url: String,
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
        #[arg(
            long,
            env = "REPLICA_URLS",
            value_delimiter = ',',
            default_value = "postgres://postgres:postgres@localhost:15431/postgres,postgres://postgres:postgres@localhost:15432/postgres,postgres://postgres:postgres@localhost:15433/postgres,postgres://postgres:postgres@localhost:15434/postgres,postgres://postgres:postgres@localhost:15435/postgres"
        )]
        replica_urls: Vec<String>,
    },
    /// Partition owner: applies the ordered log to Postgres.
    Processor,
    /// 01:00 UTC cutoff trigger + payout worker.
    Dispersions {
        #[arg(long, env = "ACCOUNTS_URL", default_value = "http://localhost:9100")]
        accounts_url: String,
        #[arg(long, env = "PAYMENTS_URL", default_value = "http://localhost:9100")]
        payments_url: String,
    },
    /// Fake Accounts + Payments APIs for local runs.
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
    if let Some(addr) = cli.metrics_addr {
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .with_http_listener(addr)
            .install()?;
    }
    match cli.role {
        Role::Migrate => {
            let pool = db::pool(&cli.database_url, 2, false).await?;
            sqlx::migrate!().run(&pool).await?;
            tracing::info!("migrations applied");
            Ok(())
        }
        Role::Http { addr, replica_urls } => {
            let db = db::Db::connect(&cli.database_url, &replica_urls, 32).await?;
            http::run(&addr, &cli.brokers, db).await
        }
        Role::Processor => {
            processor::run(cli.brokers, db::pool(&cli.database_url, 80, false).await?).await
        }
        Role::Dispersions {
            accounts_url,
            payments_url,
        } => {
            dispersions::run(
                &cli.brokers,
                db::pool(&cli.database_url, 16, false).await?,
                accounts_url,
                payments_url,
            )
            .await
        }
        Role::FakeApis { addr, latency_ms } => dispersions::fake_apis(&addr, latency_ms).await,
    }
}
