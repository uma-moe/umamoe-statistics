#![allow(non_snake_case)]

use anyhow::{anyhow, Result};
use chrono::Utc;
use clap::Parser;
use std::env;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use umamoe_statistics_generator::r2::{
    R2Client, R2Config, DEFAULT_DATA_BUCKET, DEFAULT_RUNS_BUCKET, DEFAULT_TRAINING_PREFIX,
};
use umamoe_statistics_generator::training::{
    compiler::TrainingCompiler,
    publishBundleToR2,
    source::{loadRunsFromLocalDir, loadRunsFromPostgresAndR2, loadSupportCardTypeMap},
    writeBundleToDir,
};

#[derive(Debug, Parser)]
#[command(
    name = "umamoe-training-analytics",
    about = "Training Data Flywheel aggregator reading Postgres + R2 umamoe-runs and publishing analytics to R2 umamoe-data"
)]
struct Args {
    #[arg(long)]
    database_url: Option<String>,

    #[arg(long)]
    local_runs_dir: Option<PathBuf>,

    #[arg(long)]
    output_dir: Option<PathBuf>,

    #[arg(long)]
    r2_endpoint: Option<String>,

    #[arg(long)]
    runs_bucket: Option<String>,

    #[arg(long)]
    data_bucket: Option<String>,

    #[arg(long)]
    r2_prefix: Option<String>,

    #[arg(long)]
    dataset_version: Option<String>,

    #[arg(long)]
    limit: Option<i64>,

    #[arg(long, default_value_t = 5000)]
    max_turn_fetches: usize,

    #[arg(long, default_value_t = false)]
    once: bool,

    #[arg(long, default_value_t = false)]
    no_publish: bool,

    #[arg(long)]
    interval_secs: Option<u64>,
}

fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let interval_secs = args
        .interval_secs
        .or_else(|| {
            env::var("TRAINING_ANALYTICS_INTERVAL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(1800)
        .max(60);

    if args.once {
        return runPass(&args);
    }

    info!(
        interval_secs,
        "starting scheduled training analytics flywheel worker"
    );
    loop {
        if let Err(err) = runPass(&args) {
            error!(%err, "training analytics flywheel pass failed");
        }
        thread::sleep(Duration::from_secs(interval_secs));
    }
}

fn runPass(args: &Args) -> Result<()> {
    let started = Instant::now();
    let card_types = loadSupportCardTypeMap()?;
    let dataset_version = args
        .dataset_version
        .clone()
        .unwrap_or_else(|| Utc::now().format("%Y-%m-%d").to_string());

    let data_bucket = args
        .data_bucket
        .clone()
        .or_else(|| env::var("R2_DATA_BUCKET").ok())
        .unwrap_or_else(|| DEFAULT_DATA_BUCKET.to_string());
    let runs_bucket = args
        .runs_bucket
        .clone()
        .or_else(|| env::var("R2_RUNS_BUCKET").ok())
        .unwrap_or_else(|| DEFAULT_RUNS_BUCKET.to_string());
    let prefix = args
        .r2_prefix
        .clone()
        .or_else(|| env::var("R2_TRAINING_PREFIX").ok())
        .unwrap_or_else(|| DEFAULT_TRAINING_PREFIX.to_string());

    let r2_config = R2Config::fromCliOrEnv(
        args.r2_endpoint.as_deref(),
        Some(data_bucket.as_str()),
        Some(prefix.as_str()),
        Some(&format!("/{prefix}")),
    )?;
    let r2_client = r2_config.map(R2Client::new).transpose()?;

    let runs = if let Some(ref local_dir) = args.local_runs_dir {
        info!(dir = %local_dir.display(), "loading training runs from local directory");
        loadRunsFromLocalDir(local_dir, &card_types)?
    } else {
        let database_url = args
            .database_url
            .clone()
            .or_else(|| env::var("DATABASE_URL").ok())
            .ok_or_else(|| anyhow!("Set DATABASE_URL or pass --database-url / --local-runs-dir"))?;
        loadRunsFromPostgresAndR2(
            &database_url,
            r2_client.as_ref(),
            &runs_bucket,
            &card_types,
            args.limit,
            args.max_turn_fetches,
        )?
    };

    let mut compiler = TrainingCompiler::new(dataset_version, card_types);
    for run in runs {
        compiler.pushRun(run);
    }
    let bundle = compiler.compile();

    if let Some(ref out_dir) = args.output_dir {
        writeBundleToDir(&bundle, out_dir)?;
    } else if r2_client.is_none() || args.no_publish {
        let fallback = PathBuf::from("output/training");
        writeBundleToDir(&bundle, &fallback)?;
    }

    if !args.no_publish {
        if let Some(ref client) = r2_client {
            publishBundleToR2(&bundle, client)?;
        }
    } else {
        info!("--no-publish set; skipping R2 dataset publish");
    }

    info!(
        elapsed_secs = format!("{:.2}", started.elapsed().as_secs_f64()),
        runs = bundle.overview.total_runs,
        decks = bundle.decks.total_decks,
        cards = bundle.cards.total_rows,
        turns = bundle.overview.turns_analyzed,
        "training analytics flywheel pass completed"
    );
    Ok(())
}
