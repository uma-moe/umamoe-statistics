#![allow(non_snake_case)]

use anyhow::{Context, Result};
use clap::Parser;
use postgres::{Client, IsolationLevel, NoTls, Transaction};
use std::time::{Duration, Instant};

include!("../types/community.rs");

fn main() -> Result<()> {
    let args = CommunityArgs::parse();
    dotenvy::dotenv().ok();
    let url = std::env::var("DATABASE_URL").context("DATABASE_URL is required")?;

    if args.once {
        return refresh(&url);
    }

    loop {
        let start = Instant::now();
        if let Err(error) = refresh(&url) {
            eprintln!("Community statistics refresh failed: {error:#}");
        }

        let remaining = REFRESH_INTERVAL.saturating_sub(start.elapsed());
        std::thread::sleep(remaining.max(Duration::from_secs(30)));
    }
}

fn refresh(url: &str) -> Result<()> {
    let mut db = Client::connect(url, NoTls).context("connecting to analytics database")?;
    let mut tx = db
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .start()?;
    tx.batch_execute("SET LOCAL statement_timeout = '4min'; SET LOCAL lock_timeout = '5s'")?;

    let lock = tx.query_one(
        "SELECT pg_try_advisory_xact_lock(hashtextextended('umamoe.community_stats', 0))",
        &[],
    )?;
    if !lock.get::<_, bool>(0) {
        return Ok(());
    }

    let exists = tx.query_one(
        "SELECT to_regclass('community_stat_snapshots') IS NOT NULL",
        &[],
    )?;
    if !exists.get::<_, bool>(0) {
        tx.batch_execute(include_str!("../community/schema.sql"))?;
    }

    publish(&mut tx)?;
    tx.commit()?;
    println!("Updated community pull, activity and training snapshots");
    Ok(())
}

fn publish(tx: &mut Transaction<'_>) -> Result<()> {
    tx.execute(include_str!("../community/pulls.sql"), &[&MIN_TRAINERS])
        .context("aggregating pulls")?;
    tx.execute(include_str!("../community/training.sql"), &[&MIN_TRAINERS])
        .context("aggregating training sparks")?;
    Ok(())
}

#[cfg(test)]
#[path = "../community/tests.rs"]
mod tests;
