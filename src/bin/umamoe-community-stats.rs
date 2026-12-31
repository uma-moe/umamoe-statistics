#![allow(non_snake_case)]

use anyhow::{Context, Result};
use chrono::Utc;
use clap::Parser;
use postgres::{Client, IsolationLevel, NoTls, Transaction};
use std::time::{Duration, Instant};

include!("../types/community.rs");

#[path = "../community/benchmarks.rs"]
mod benchmarks;
#[path = "../community/log_scores.rs"]
mod log_scores;
#[path = "../community/skill_costs.rs"]
mod skill_costs;

fn main() -> Result<()> {
    let args = CommunityArgs::parse();
    dotenvy::dotenv().ok();
    let url = std::env::var("DATABASE_URL").context("DATABASE_URL is required")?;

    if args.once {
        return refresh(&url, &args);
    }

    loop {
        let start = Instant::now();
        if let Err(error) = refresh(&url, &args) {
            eprintln!("Community statistics refresh failed: {error:#}");
        }

        let remaining = REFRESH_INTERVAL.saturating_sub(start.elapsed());
        std::thread::sleep(remaining.max(Duration::from_secs(30)));
    }
}

fn refresh(url: &str, args: &CommunityArgs) -> Result<()> {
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

    if args.reports_only {
        let log_stats = publishReports(&mut tx, args.lock_log_scores)?;
        tx.commit()?;
        if log_stats.ran {
            println!(
                "Updated community benchmark, log score and CM score snapshots (daily log scores: {} scenarios, {} newly locked, {} shifted)",
                log_stats.scenarios, log_stats.locked, log_stats.updated
            );
        } else {
            println!("Updated community benchmark, log score and CM score snapshots");
        }
        return Ok(());
    }

    let exists = tx.query_one(
        "SELECT to_regclass('community_stat_snapshots') IS NOT NULL",
        &[],
    )?;
    if !exists.get::<_, bool>(0) {
        tx.batch_execute(include_str!("../community/schema.sql"))?;
    }

    let log_stats = publish(&mut tx, args.lock_log_scores)?;
    tx.commit()?;
    if log_stats.ran {
        println!(
            "Updated community pull, activity, training, benchmark, log score and CM score snapshots (daily log scores: {} scenarios, {} newly locked, {} shifted)",
            log_stats.scenarios, log_stats.locked, log_stats.updated
        );
    } else {
        println!(
            "Updated community pull, activity, training, benchmark, log score and CM score snapshots"
        );
    }
    Ok(())
}

fn publish(
    tx: &mut Transaction<'_>,
    force_log_scores: bool,
) -> Result<log_scores::DailyLogScoreStats> {
    publishWithTables(
        tx,
        force_log_scores,
        umamoe_statistics_generator::readNewStatisticsTables(),
    )
}

fn publishWithTables(
    tx: &mut Transaction<'_>,
    force_log_scores: bool,
    use_new_tables: bool,
) -> Result<log_scores::DailyLogScoreStats> {
    tx.execute(include_str!("../community/pulls.sql"), &[&MIN_TRAINERS])
        .context("aggregating pulls")?;
    let training_sql = if use_new_tables {
        include_str!("../community/training-careers.sql")
    } else {
        include_str!("../community/training.sql")
    };
    tx.execute(training_sql, &[&MIN_TRAINERS])
        .context("aggregating training sparks")?;
    publishReportsWithTables(tx, force_log_scores, use_new_tables)
}

fn tableExists(tx: &mut Transaction<'_>, name: &str) -> Result<bool> {
    let row = tx.query_one("SELECT to_regclass($1) IS NOT NULL", &[&name])?;
    Ok(row.get(0))
}

fn publishExtendedSnapshotsWithTables(
    tx: &mut Transaction<'_>,
    use_new_tables: bool,
) -> Result<()> {
    if tableExists(tx, "trainer_achievements")?
        && tableExists(tx, "trainer_trainees")?
        && tableExists(tx, "trainer_support_roster")?
    {
        tx.execute(
            include_str!("../community/population.sql"),
            &[&MIN_TRAINERS],
        )
        .context("aggregating companion ownership populations")?;
    }
    let has_replay_tables = if use_new_tables {
        tableExists(tx, "races")? && tableExists(tx, "careers")?
    } else {
        tableExists(tx, "race_replays")?
    };
    if tableExists(tx, "trainer_cm_event_summary")?
        && tableExists(tx, "trainer_loh_results")?
        && has_replay_tables
        && tableExists(tx, "trainer_inventory_sync")?
        && tableExists(tx, "trainer_play_rewards")?
    {
        let competition_events_sql = if use_new_tables {
            include_str!("../community/competition-events-races.sql")
        } else {
            include_str!("../community/competition-events.sql")
        };
        tx.execute(competition_events_sql, &[])
            .context("aggregating public competition events")?;
    }
    if tableExists(tx, "trainer_award_summary")? && tableExists(tx, "companion_award_rankings")? {
        tx.execute(include_str!("../community/award-rankings.sql"), &[])
            .context("refreshing precomputed award rankings")?;
    }
    if tableExists(tx, "companion_public_best_runs")? {
        let run_rankings_sql = if use_new_tables {
            include_str!("../community/run-rankings-careers.sql")
        } else {
            include_str!("../community/run-rankings.sql")
        };
        tx.execute(run_rankings_sql, &[])
            .context("refreshing precomputed run rankings")?;
    }
    Ok(())
}

fn publishReports(
    tx: &mut Transaction<'_>,
    force_log_scores: bool,
) -> Result<log_scores::DailyLogScoreStats> {
    publishReportsWithTables(
        tx,
        force_log_scores,
        umamoe_statistics_generator::readNewStatisticsTables(),
    )
}

fn publishReportsWithTables(
    tx: &mut Transaction<'_>,
    force_log_scores: bool,
    use_new_tables: bool,
) -> Result<log_scores::DailyLogScoreStats> {
    let log_stats = log_scores::publishAndLockIfDueWithTables(
        tx,
        MIN_TRAINERS,
        force_log_scores,
        Utc::now(),
        log_scores::freezeUtcHour(),
        use_new_tables,
    )?;
    benchmarks::publishWithTables(tx, use_new_tables)?;
    let cm_scores_sql = if use_new_tables {
        include_str!("../community/cm-scores-races.sql")
    } else {
        include_str!("../community/cm-scores.sql")
    };
    tx.execute(cm_scores_sql, &[&MIN_TRAINERS])
        .context("aggregating Champions Meeting win rates")?;
    publishExtendedSnapshotsWithTables(tx, use_new_tables)?;
    Ok(log_stats)
}

#[cfg(test)]
#[path = "../community/tests.rs"]
mod tests;
