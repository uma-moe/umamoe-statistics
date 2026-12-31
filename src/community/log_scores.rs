use anyhow::{Context, Result};
use chrono::{DateTime, Duration, NaiveDate, Timelike, Utc};
use postgres::Transaction;

const DEFAULT_FREEZE_UTC_HOUR: u32 = 8;
const UPDATE_CHUNK_SIZE: usize = 5000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct DailyLogScoreStats {
    pub(super) ran: bool,
    pub(super) scenarios: usize,
    pub(super) locked: u64,
    pub(super) updated: u64,
}

pub(super) fn freezeUtcHour() -> u32 {
    std::env::var("CM_FREEZE_UTC_HOUR")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|&h| h < 24)
        .unwrap_or(DEFAULT_FREEZE_UTC_HOUR)
}

pub(super) fn dailyStudyDate(now: DateTime<Utc>, freeze_utc_hour: u32) -> NaiveDate {
    let date = now.date_naive();
    if now.hour() >= freeze_utc_hour {
        date
    } else {
        date - Duration::days(1)
    }
}

pub(super) fn parseRank(value: f64, cutoffs: &[f64]) -> Option<i16> {
    if !value.is_finite() || cutoffs.len() != 101 {
        return None;
    }
    let first = *cutoffs.first()?;
    let last = *cutoffs.last()?;
    if !first.is_finite() || !last.is_finite() || first == last {
        return None;
    }
    if value < first {
        return Some(0);
    }
    if value > last {
        return Some(100);
    }

    let upper = cutoffs.iter().position(|&point| point >= value)?;
    let high = cutoffs[upper];
    if high == value {
        let last_eq = cutoffs.iter().rposition(|&point| point == value)?;
        let mid = ((upper + last_eq) as f64 / 2.0).round();
        return Some(mid.clamp(0.0, 100.0) as i16);
    }

    if upper == 0 {
        return Some(0);
    }
    let low = cutoffs[upper - 1];
    if high <= low {
        return None;
    }

    let fraction = (value - low) / (high - low);
    let estimate = (upper - 1) as f64 + fraction;
    Some(estimate.round().clamp(1.0, 99.0) as i16)
}

pub(super) fn shouldRunDailyLogScores(
    tx: &mut Transaction<'_>,
    study_date: NaiveDate,
) -> Result<bool> {
    let row = tx.query_opt(
        "SELECT payload->>'study_date' FROM community_stat_snapshots WHERE name = 'log-scores-v1'",
        &[],
    )?;
    let Some(row) = row else {
        return Ok(true);
    };
    let Some(last_raw): Option<String> = row.get(0) else {
        return Ok(true);
    };
    let Ok(last_date) = NaiveDate::parse_from_str(&last_raw, "%Y-%m-%d") else {
        return Ok(true);
    };
    Ok(study_date > last_date)
}

fn hasLogScoreColumns(tx: &mut Transaction<'_>) -> Result<bool> {
    let row = tx.query_one(
        "SELECT COUNT(*) = 5
         FROM pg_attribute a
         JOIN pg_class c ON c.oid = a.attrelid
         WHERE c.oid = to_regclass('training_runs')
           AND a.attnum > 0
           AND NOT a.attisdropped
           AND a.attname = ANY(ARRAY[
               'run_id',
               'historical_log_score',
               'historical_log_score_runs',
               'current_log_score',
               'log_score_locked_at'
           ])",
        &[],
    )?;
    Ok(row.get(0))
}

#[allow(dead_code)]
pub(super) fn publishAndLockIfDue(
    tx: &mut Transaction<'_>,
    min_trainers: i64,
    force: bool,
    now: DateTime<Utc>,
    freeze_utc_hour: u32,
) -> Result<DailyLogScoreStats> {
    publishAndLockIfDueWithTables(
        tx,
        min_trainers,
        force,
        now,
        freeze_utc_hour,
        umamoe_statistics_generator::readNewStatisticsTables(),
    )
}

pub(super) fn publishAndLockIfDueWithTables(
    tx: &mut Transaction<'_>,
    min_trainers: i64,
    force: bool,
    now: DateTime<Utc>,
    freeze_utc_hour: u32,
    use_new_tables: bool,
) -> Result<DailyLogScoreStats> {
    let study_date = dailyStudyDate(now, freeze_utc_hour);
    if !force && !shouldRunDailyLogScores(tx, study_date)? {
        tx.execute(
            "UPDATE community_stat_snapshots SET refreshed_at = NOW() WHERE name = 'log-scores-v1'",
            &[],
        )
        .context("touching log-scores-v1 heartbeat")?;
        return Ok(DailyLogScoreStats::default());
    }

    publishAndLockForDateWithTables(
        tx,
        min_trainers,
        study_date,
        now,
        freeze_utc_hour,
        use_new_tables,
    )
}

#[allow(dead_code)]
pub(super) fn publishAndLockForDate(
    tx: &mut Transaction<'_>,
    min_trainers: i64,
    study_date: NaiveDate,
    now: DateTime<Utc>,
    freeze_utc_hour: u32,
) -> Result<DailyLogScoreStats> {
    publishAndLockForDateWithTables(
        tx,
        min_trainers,
        study_date,
        now,
        freeze_utc_hour,
        umamoe_statistics_generator::readNewStatisticsTables(),
    )
}

pub(super) fn publishAndLockForDateWithTables(
    tx: &mut Transaction<'_>,
    min_trainers: i64,
    study_date: NaiveDate,
    now: DateTime<Utc>,
    freeze_utc_hour: u32,
    use_new_tables: bool,
) -> Result<DailyLogScoreStats> {
    let study_date_str = study_date.format("%Y-%m-%d").to_string();
    let now_iso = now.to_rfc3339();
    let freeze_hour_i32 = freeze_utc_hour as i32;
    let log_scores_sql = if use_new_tables {
        include_str!("log-scores-careers.sql")
    } else {
        include_str!("log-scores.sql")
    };
    let scenario_rows = tx
        .query(
            log_scores_sql,
            &[&min_trainers, &study_date_str, &now_iso, &freeze_hour_i32],
        )
        .context("aggregating daily shared training log scores")?;

    let mut stats = DailyLogScoreStats {
        ran: true,
        scenarios: scenario_rows.len(),
        locked: 0,
        updated: 0,
    };

    if scenario_rows.is_empty() || !hasLogScoreColumns(tx)? {
        return Ok(stats);
    }

    let candidates_sql = if use_new_tables {
        "SELECT run_id::text, rank_score::bigint, current_log_score, (log_score_locked_at IS NULL)
         FROM careers
         WHERE status = 'completed' AND rank_score > 0 AND scenario_id = $1"
    } else {
        "SELECT run_id::text, rank_score, current_log_score, (log_score_locked_at IS NULL)
         FROM training_runs
         WHERE status = 'completed' AND rank_score > 0 AND scenario_id = $1"
    };

    for scenario_row in scenario_rows {
        let scenario_id: i32 = scenario_row.get(0);
        let sample_runs: i64 = scenario_row.get(1);
        let cutoffs: Vec<f64> = scenario_row
            .get::<_, Vec<i64>>(2)
            .into_iter()
            .map(|v| v as f64)
            .collect();

        if cutoffs.len() != 101 || cutoffs.first() == cutoffs.last() {
            continue;
        }

        let candidates = tx.query(candidates_sql, &[&scenario_id]).with_context(|| {
            format!("scanning completed training runs for scenario {scenario_id}")
        })?;

        let mut run_ids: Vec<String> = Vec::new();
        let mut new_scores: Vec<i16> = Vec::new();
        let mut newly_locked = 0u64;
        let mut shifted = 0u64;

        for row in candidates {
            let run_id: String = row.get(0);
            let rank_score: i64 = row.get(1);
            let current_score: Option<i16> = row.get(2);
            let is_unlocked: bool = row.get(3);

            let Some(score) = parseRank(rank_score as f64, &cutoffs) else {
                continue;
            };
            if is_unlocked || current_score != Some(score) {
                if is_unlocked {
                    newly_locked += 1;
                } else {
                    shifted += 1;
                }
                run_ids.push(run_id);
                new_scores.push(score);
            }
        }

        let sample_runs_i32 = i32::try_from(sample_runs).unwrap_or(i32::MAX);
        for (id_chunk, score_chunk) in run_ids
            .chunks(UPDATE_CHUNK_SIZE)
            .zip(new_scores.chunks(UPDATE_CHUNK_SIZE))
        {
            tx.execute(
                "UPDATE training_runs r
                 SET historical_log_score = COALESCE(r.historical_log_score, v.score),
                     historical_log_score_runs = COALESCE(r.historical_log_score_runs, $3),
                     log_score_locked_at = COALESCE(r.log_score_locked_at, ($4::text)::timestamptz),
                     current_log_score = v.score
                 FROM UNNEST($1::text[], $2::smallint[]) AS v(run_id_text, score)
                 WHERE r.run_id::text = v.run_id_text
                   AND (r.log_score_locked_at IS NULL OR r.current_log_score IS DISTINCT FROM v.score)",
                &[&id_chunk, &score_chunk, &sample_runs_i32, &now_iso],
            )
            .with_context(|| format!("locking daily log scores for scenario {scenario_id}"))?;
        }

        stats.locked += newly_locked;
        stats.updated += shifted;
    }

    Ok(stats)
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn dailyStudyDateMatchesCmDailyFreezeHour() {
        let before = Utc.with_ymd_and_hms(2026, 12, 23, 7, 59, 59).unwrap();
        let at_freeze = Utc.with_ymd_and_hms(2026, 12, 23, 8, 0, 0).unwrap();
        let after = Utc.with_ymd_and_hms(2026, 12, 23, 22, 15, 0).unwrap();

        assert_eq!(
            dailyStudyDate(before, 8),
            NaiveDate::from_ymd_opt(2026, 12, 22).unwrap()
        );
        assert_eq!(
            dailyStudyDate(at_freeze, 8),
            NaiveDate::from_ymd_opt(2026, 12, 23).unwrap()
        );
        assert_eq!(
            dailyStudyDate(after, 8),
            NaiveDate::from_ymd_opt(2026, 12, 23).unwrap()
        );
    }

    #[test]
    fn parseRankMatchesFrontendFormula() {
        let cutoffs: Vec<f64> = (0..=100).map(|i| (i as f64) * 100.0 + 10_000.0).collect();

        assert_eq!(parseRank(9_999.0, &cutoffs), Some(0));
        assert_eq!(parseRank(10_000.0, &cutoffs), Some(0));
        assert_eq!(parseRank(15_000.0, &cutoffs), Some(50));
        assert_eq!(parseRank(15_050.0, &cutoffs), Some(51));
        assert_eq!(parseRank(20_000.0, &cutoffs), Some(100));
        assert_eq!(parseRank(25_000.0, &cutoffs), Some(100));

        let mut tied = vec![10_000.0; 101];
        assert_eq!(parseRank(10_000.0, &tied), None);

        for slot in tied.iter_mut().skip(60) {
            *slot = 20_000.0;
        }
        assert_eq!(parseRank(10_000.0, &tied), Some(30));
        assert_eq!(parseRank(20_000.0, &tied), Some(80));
        assert_eq!(parseRank(15_000.0, &tied), Some(60));
    }
}
