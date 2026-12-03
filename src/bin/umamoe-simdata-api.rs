#![allow(non_snake_case)]

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;
use umamoe_statistics_generator::simdata::{runHealthcheck, runServer, SimDataApiConfig};

#[derive(Debug, Parser)]
#[command(
    name = "umamoe-simdata-api",
    about = "High-volume read-only Champions Meeting SimData HTTP API backed by cm_analytics PostgreSQL"
)]
struct Args {
    #[arg(long)]
    bind: Option<String>,

    #[arg(long, default_value_t = false)]
    healthcheck: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    let args = Args::parse();
    if args.healthcheck {
        return runHealthcheck(args.bind.as_deref());
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = SimDataApiConfig::fromEnv(args.bind)?;
    runServer(config).await
}
