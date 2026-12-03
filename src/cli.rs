use anyhow::{anyhow, Context, Result};
use chrono::Local;
use clap::Parser;
use postgres::{Client, NoTls};
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use crate::r2::{R2Client, R2Config};
use crate::resources::{printProgress, ResourceMonitor};
use crate::statistics::{
    loadSupportCardTypes,
    source::{statisticsCopyQuery, streamRowsParallel, streamRowsSerial},
    Compiler,
};

include!("types/cli.rs");

pub(crate) fn run() -> Result<()> {
    dotenvy::dotenv().ok();

    let args = Args::parse();
    let mut resource_monitor = if args.resource_usage {
        Some(ResourceMonitor::new()?)
    } else {
        None
    };
    let worker_threads = args
        .worker_threads
        .unwrap_or_else(defaultWorkerThreads)
        .max(1);
    let batch_rows = args.batch_rows.max(1);
    let progress_every = args.progress_every;
    let support_card_types = Arc::new(loadSupportCardTypes()?);
    let repo_root = args.repo_root.canonicalize().unwrap_or(args.repo_root);
    let database_url = args
        .database_url
        .or_else(|| env::var("DATABASE_URL").ok())
        .ok_or_else(|| anyhow!("Set DATABASE_URL or pass --database-url"))?;
    let r2_config = R2Config::fromCliOrEnv(
        args.r2_endpoint.as_deref(),
        args.r2_bucket.as_deref(),
        args.r2_prefix.as_deref(),
        args.base_path_prefix.as_deref(),
    )?;
    let r2_client = r2_config.map(R2Client::new).transpose()?;
    let r2_public_url = args
        .r2_public_url
        .or_else(|| env::var("R2_DATA_PUBLIC_URL").ok())
        .map(|value| value.trim().trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty());
    let skip_local_output = args.skip_local_output
        || env::var("UMAMOE_SKIP_LOCAL_OUTPUT")
            .ok()
            .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let dataset_version = args
        .dataset_version
        .unwrap_or_else(|| Local::now().format("%Y-%m-%d").to_string());
    let output_root = resolveFrom(&repo_root, args.output_dir);
    let has_explicit_publish_dirs = !args.publish_dirs.is_empty();
    let write_local = has_explicit_publish_dirs || (!skip_local_output && r2_client.is_none());
    let publish_roots = if has_explicit_publish_dirs {
        args.publish_dirs
            .into_iter()
            .map(|path| resolveFrom(&repo_root, path))
            .collect::<Vec<_>>()
    } else if write_local {
        vec![output_root]
    } else {
        Vec::new()
    };
    println!(
        "Loaded {} support-card type mappings from cards.json...",
        support_card_types.len()
    );
    println!("Connecting to PostgreSQL...");
    let mut client = Client::connect(&database_url, NoTls).context("connect to PostgreSQL")?;

    let mut compiler = Compiler::new(dataset_version.clone());
    let started_at = Instant::now();
    let query = statisticsCopyQuery(args.limit);
    let reader = client
        .copy_out(query.as_str())
        .context("start PostgreSQL COPY stream")?;
    let mut csv_reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_reader(reader);
    let headers = csv_reader.headers().context("read COPY headers")?.clone();

    if worker_threads > 1 {
        println!("Using {worker_threads} worker threads with {batch_rows} row batches...");
        streamRowsParallel(
            &mut csv_reader,
            &headers,
            &mut compiler,
            &dataset_version,
            worker_threads,
            batch_rows,
            progress_every,
            Arc::clone(&support_card_types),
            &mut resource_monitor,
            started_at,
        )?;
    } else {
        streamRowsSerial(
            &mut csv_reader,
            &headers,
            &mut compiler,
            progress_every,
            support_card_types.as_ref(),
            &mut resource_monitor,
            started_at,
        )?;
    }

    compiler.finish();
    println!(
        "Finished streaming {:} rows in {:.1}s. Writing JSON...",
        compiler.totalEntries(),
        started_at.elapsed().as_secs_f64()
    );
    printProgress(
        &mut resource_monitor,
        "streamed",
        compiler.totalEntries(),
        started_at.elapsed(),
    );

    for publish_root in &publish_roots {
        println!("Writing statistics to {}...", publish_root.display());
        compiler.writeOutputs(publish_root)?;
    }

    if let Some(client) = &r2_client {
        let prefix = client.objectKey("");
        println!(
            "Publishing statistics to R2 bucket '{}' (prefix '{}')...",
            client.bucket(),
            prefix
        );
        compiler.publishToR2(client, worker_threads)?;
        if let Some(public_url) = &r2_public_url {
            println!("Published public manifest: {public_url}/{prefix}/datasets.json");
        }
    }

    println!(
        "Done. Dataset {} written to {} local root(s){}.",
        dataset_version,
        publish_roots.len(),
        if r2_client.is_some() { " + R2" } else { "" }
    );
    printProgress(
        &mut resource_monitor,
        "completed",
        compiler.totalEntries(),
        started_at.elapsed(),
    );
    Ok(())
}

fn defaultWorkerThreads() -> usize {
    thread::available_parallelism()
        .map(|threads| threads.get().min(3))
        .unwrap_or(1)
}

fn resolveFrom(base: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        base.join(path)
    }
}
