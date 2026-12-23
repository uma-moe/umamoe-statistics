use super::*;
use serde_json::{json, Value};

#[path = "benchmark_tests.rs"]
mod benchmark_tests;

fn snapshot(tx: &mut Transaction<'_>, name: &str) -> Result<Value> {
    let row = tx.query_one(
        "SELECT payload FROM community_stat_snapshots WHERE name = $1",
        &[&name],
    )?;
    Ok(row.try_get(0)?)
}

fn localDatabase() -> Result<Client> {
    let url = std::env::var("STATISTICS_TEST_DATABASE_URL")?;
    let parsed = url::Url::parse(&url)?;
    anyhow::ensure!(matches!(
        parsed.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]")
    ));

    Ok(Client::connect(&url, NoTls)?)
}

fn createTables(tx: &mut Transaction<'_>) -> Result<()> {
    tx.batch_execute("SET LOCAL search_path = pg_temp")?;
    tx.batch_execute(include_str!("schema.sql"))?;
    tx.batch_execute(r#"
        CREATE TEMP TABLE companion_sync_prefs(account_id int, allow_anon_aggregates boolean);
        CREATE TEMP TABLE user_privacy_settings(account_id int, profile_hidden boolean, hidden_sections text[]);
        CREATE TEMP TABLE trainer_gacha_pulls(account_id int, banner_id int, gacha_type text, rarity int, pulled_at timestamptz, is_free boolean);
        CREATE TEMP TABLE linked_accounts(account_id int, verification_status text);
        CREATE TEMP TABLE trainer_cm_results_with_region(
            account_id int, cm_id int, round_no smallint, league varchar(32),
            wins smallint NOT NULL, losses smallint NOT NULL, region text,
            PRIMARY KEY (account_id, cm_id, round_no)
        );
        CREATE TEMP TABLE training_runs(
            run_id text DEFAULT md5(random()::text || clock_timestamp()::text),
            account_id int, scenario_id int, run_mode text, region text, status text, sparks jsonb,
            rank_score bigint, visibility text, share_id text UNIQUE, card_id int, final_stats jsonb,
            trained_chara_id bigint, share_scope text, redact_trainer boolean DEFAULT false,
            has_turn_log boolean, turn_count int,
            historical_log_score smallint, historical_log_score_runs int,
            current_log_score smallint, log_score_locked_at timestamptz
        );
        CREATE TEMP TABLE veteran_characters(
            account_id int, trained_chara_id bigint, card_id int, scenario_id int, rank_score bigint,
            skill_array jsonb, PRIMARY KEY (account_id, trained_chara_id)
        );
        CREATE TEMP TABLE race_replays(
            account_id int, race_kind text, cm_id int, owner_overview jsonb
        );
        CREATE TEMP TABLE trainer_inventory_sync(account_id int, region text);
        CREATE TEMP TABLE trainer_loh_results(account_id int, region text, heroes_id int);
        CREATE TEMP TABLE trainer_play_rewards(account_id int, region text);
    "#)?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn reportsLeaveExistingSnapshotsUntouched() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(
        "INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
         SELECT name, now(), 'true'::jsonb
         FROM unnest(ARRAY['pulls-v1','activity-v1','training-v1']) AS name",
    )?;

    publishReports(&mut tx, true)?;

    for name in ["pulls-v1", "activity-v1", "training-v1"] {
        assert_eq!(snapshot(&mut tx, name)?, json!(true));
    }

    assert!(snapshot(&mut tx, "cm-scores-v1")?["events"].is_array());
    assert!(snapshot(&mut tx, "log-scores-v1")?["scenarios"].is_array());
    assert!(snapshot(&mut tx, "training-benchmarks-v1:global:manual")?.is_array());
    tx.rollback()?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn communitySnapshots() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(r#"
        INSERT INTO companion_sync_prefs VALUES (11, false);
        INSERT INTO user_privacy_settings VALUES (12, true, '{}'), (13, false, '{companion_summary}');
        INSERT INTO trainer_gacha_pulls
            SELECT n, 1, 'character', 1, now(), false FROM generate_series(1,13) n
            UNION ALL SELECT n, 2, 'support', 3, now(), true FROM generate_series(1,9) n
            UNION ALL SELECT n, 3, 'support', 3, now(), true FROM generate_series(1,9) n
            UNION ALL SELECT n, 4, 'character', 1, now() + interval '1 hour', true FROM generate_series(1,10) n;
        INSERT INTO trainer_gacha_pulls VALUES
            (1, 1, 'character', 2, now() - interval '720 hours', true),
            (1, 1, 'character', 3, now() - interval '720 hours 1 second', false),
            (10, 2, 'support', 3, now() - interval '60 days', true),
            (1, 3, 'support', 3, now(), true);
        INSERT INTO training_runs (account_id, scenario_id, run_mode, region, status, sparks)
            SELECT n, 4, 'ace', 'global', 'completed', '{"blue_stars":3}' FROM generate_series(1,13) n;
    "#)?;

    publish(&mut tx, false)?;

    let pulls = snapshot(&mut tx, "pulls-v1")?;
    let recent = &pulls["last_30_days"];
    assert_eq!(pulls["community_totals"]["all"]["attempts"], 22);
    assert_eq!(pulls["community_totals"]["all"]["odds"]["high"], 0.5);
    assert_eq!(pulls["community_totals"]["character"]["attempts"], 12);
    assert_eq!(pulls["community_totals"]["support"]["attempts"], 10);
    assert_eq!(recent["community_totals"]["all"]["attempts"], 11);
    assert_eq!(recent["community_totals"]["all"]["odds"]["high"], 0);
    let odds = &recent["community_totals"]["all"]["odds"];
    let middle = odds["middle"].as_f64().context("missing middle rate")?;
    let average = odds["average"].as_f64().context("missing average")?;
    assert!((middle - 1.0 / 11.0).abs() < 1e-12);
    assert!((average - (1.0 + 1.0 / 11.0)).abs() < 1e-12);
    assert!(recent["community_totals"].get("support").is_none());
    assert_eq!(recent["community"][0]["trainers"], 10);
    assert!(recent["community"][1].is_null());
    assert!(!pulls.to_string().contains("account_id"));

    let activity = snapshot(&mut tx, "activity-v1")?;
    assert_eq!(activity[0]["banner_id"], 1);
    assert_eq!(activity[0]["trainers"], 10);
    assert!(activity[1].is_null());
    let training = snapshot(&mut tx, "training-v1")?;
    assert_eq!(training["community"][0]["hits"], 10);
    assert_eq!(training["community"][0]["metric"], "blue");

    tx.execute("INSERT INTO companion_sync_prefs VALUES (2, false)", &[])?;
    publish(&mut tx, false)?;

    let empty = json!({"community": [], "community_totals": {}});
    let updated = snapshot(&mut tx, "pulls-v1")?;
    assert_eq!(updated["community"], json!([]));
    assert_eq!(updated["last_30_days"], empty);
    assert_eq!(snapshot(&mut tx, "activity-v1")?, json!([]));
    assert_eq!(snapshot(&mut tx, "training-v1")?, json!({"community": []}));
    tx.rollback()?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn communityLogScores() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(r#"
        INSERT INTO linked_accounts
            SELECT n, 'verified' FROM generate_series(1,14) n;
        INSERT INTO linked_accounts VALUES (1, 'verified'), (15, 'pending');
        INSERT INTO companion_sync_prefs VALUES (11, false);
        INSERT INTO user_privacy_settings VALUES
            (12, true, '{}'), (13, false, '{companion_summary}'), (14, false, '{leaderboards}');

        -- 101 distinct scores with exactly ten eligible trainers across both regions and modes.
        INSERT INTO training_runs (account_id, scenario_id, run_mode, region, status, rank_score, visibility, share_id)
            SELECT (n - 1) % 10 + 1, 5,
                   CASE WHEN n <= 50 THEN 'manual' ELSE 'independent' END,
                   CASE WHEN n % 2 = 0 THEN 'jp' ELSE 'global' END,
                   'completed', n * 100, 'public', 'shared-' || n
            FROM generate_series(1,101) n;
        INSERT INTO training_runs (account_id, scenario_id, status, rank_score, visibility, share_id)
            SELECT n, 5, 'completed', 20000, 'public', 'excluded-' || n FROM generate_series(11,16) n
            UNION ALL
            SELECT n, 3, 'completed', 1000, 'public', 'tie-' || n FROM generate_series(1,10) n
            UNION ALL
            SELECT n % 9 + 1, 7, 'completed', 1000, 'public', 'small-' || n FROM generate_series(1,90) n
            UNION ALL
            SELECT n, 0, 'completed', 1000, 'public', 'unknown-' || n FROM generate_series(1,10) n;
        INSERT INTO training_runs (account_id, scenario_id, status, rank_score, visibility, share_id) VALUES
            (1, 5, 'completed', 20000, 'private', 'private'),
            (1, 5, 'completed', 20000, 'unlisted', 'unlisted'),
            (1, 5, 'completed', 20000, 'public', NULL),
            (1, 5, 'completed', 20000, 'public', ''),
            (1, 5, 'running', 20000, 'public', 'running'),
            (1, 5, 'completed', 0, 'public', 'zero'),
            (1, 5, 'completed', -1, 'public', 'negative'),
            (1, 5, 'completed', NULL, 'public', 'absent');
    "#)?;

    publish(&mut tx, true)?;
    let scores = snapshot(&mut tx, "log-scores-v1")?;
    let cutoffs: Vec<_> = (1..=101).map(|score| score * 100).collect();
    assert_eq!(scores["schema_version"], 1);
    assert_eq!(scores["freeze_utc_hour"], 8);
    assert!(scores["study_date"].is_string());
    assert!(scores["calculated_at"].is_string());
    assert_eq!(
        scores["scenarios"],
        json!([
            {
                "scenario_id": 3,
                "sample_runs": 10,
                "score_percentiles": {
                    "p10": 1000, "p25": 1000, "p50": 1000, "p75": 1000,
                    "p90": 1000, "p95": 1000, "p99": 1000
                },
                "rating_cutoffs": vec![1000; 101],
                "turn_curves": []
            },
            {
                "scenario_id": 5,
                "sample_runs": 101,
                "score_percentiles": {
                    "p10": 1100, "p25": 2600, "p50": 5100, "p75": 7600,
                    "p90": 9100, "p95": 9600, "p99": 10000
                },
                "rating_cutoffs": cutoffs,
                "turn_curves": []
            }
        ])
    );

    let mid_row = tx.query_one(
        "SELECT historical_log_score, current_log_score, historical_log_score_runs, log_score_locked_at IS NOT NULL
         FROM training_runs WHERE share_id = 'shared-51'",
        &[],
    )?;
    assert_eq!(mid_row.get::<_, Option<i16>>(0), Some(50));
    assert_eq!(mid_row.get::<_, Option<i16>>(1), Some(50));
    assert_eq!(mid_row.get::<_, Option<i32>>(2), Some(101));
    assert!(mid_row.get::<_, bool>(3));

    tx.batch_execute(
        "INSERT INTO training_runs (account_id, scenario_id, run_mode, region, status, rank_score, visibility, share_id)
         SELECT (n - 1) % 10 + 1, 5, 'manual', 'global', 'completed', 20000 + n * 100, 'public', 'day2-' || n
         FROM generate_series(1, 100) n;",
    )?;
    let next_day = chrono::Utc::now() + chrono::Duration::days(1);
    let day2_stats = log_scores::publishAndLockIfDue(&mut tx, MIN_TRAINERS, false, next_day, 8)?;
    assert!(day2_stats.ran);
    assert!(day2_stats.locked >= 100);
    let shifted_row = tx.query_one(
        "SELECT historical_log_score, current_log_score, historical_log_score_runs
         FROM training_runs WHERE share_id = 'shared-51'",
        &[],
    )?;
    assert_eq!(shifted_row.get::<_, Option<i16>>(0), Some(50));
    assert!(shifted_row.get::<_, Option<i16>>(1).unwrap() < 50);
    assert_eq!(shifted_row.get::<_, Option<i32>>(2), Some(101));

    let same_day = log_scores::publishAndLockIfDue(&mut tx, MIN_TRAINERS, false, next_day, 8)?;
    assert!(!same_day.ran);

    tx.execute("INSERT INTO companion_sync_prefs VALUES (2, false)", &[])?;
    publish(&mut tx, true)?;

    let empty = snapshot(&mut tx, "log-scores-v1")?;
    assert_eq!(empty["scenarios"], json!([]));
    tx.rollback()?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn cmScoresCombineRoundsAndRankByLatestLeague() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(
        r#"
        INSERT INTO linked_accounts SELECT n, 'verified' FROM generate_series(1,20) n;
        INSERT INTO linked_accounts VALUES (1, 'verified');
        INSERT INTO trainer_cm_results_with_region VALUES
            (1, 7, 1, 'graded', 5, 0),
            (2, 7, 2, ' graded ', 40, 0),
            (2, 7, 1, 'open', 40, 0),
            (3, 7, 1, 'graded', 0, 5);
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 7, round_no, 'graded', 20, 20
            FROM generate_series(4,10) n CROSS JOIN generate_series(1,2) round_no;
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 7, 1, 'open', 81, 0 FROM generate_series(11,20) n;
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 8, 1, NULL, 4, 1 FROM generate_series(1,10) n;
    "#,
    )?;

    publish(&mut tx, false)?;

    let scores = snapshot(&mut tx, "cm-scores-v1")?;
    // The top two deciles separate 5/5 from 80/80 despite identical raw win rates.
    let mut graded = vec![392_972; 101];
    graded[..=10].fill(0);
    graded[81..=90].fill(565_509);
    graded[91..].fill(954_180);
    let expected = json!({
        "schema_version": 1,
        "events": [
            {"region": "global", "event": 7, "league": "graded", "sample_trainers": 10, "cutoffs": graded},
            {"region": "global", "event": 7, "league": "open", "sample_trainers": 10, "cutoffs": vec![954_720; 101]},
            {"region": "global", "event": 8, "league": "", "sample_trainers": 10, "cutoffs": vec![375_528; 101]}
        ]
    });
    assert_eq!(scores, expected);

    tx.rollback()?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn cmScoresRequireTenEligibleTrainersPerEventAndLeague() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(
        r#"
        INSERT INTO linked_accounts SELECT n, 'verified' FROM generate_series(1,14) n;
        INSERT INTO linked_accounts VALUES (15, 'pending');
        INSERT INTO linked_accounts SELECT n, 'verified' FROM generate_series(17,29) n;
        INSERT INTO companion_sync_prefs VALUES (11, false);
        INSERT INTO user_privacy_settings VALUES
            (1, false, '{companion_summary}'), (12, true, '{}'),
            (13, false, '{cm_results}'), (14, false, '{leaderboards}');

        INSERT INTO trainer_cm_results_with_region
            SELECT n, 7, 1, 'graded', 4, 1 FROM generate_series(1,16) n;
        INSERT INTO trainer_cm_results_with_region VALUES
            (17, 7, 1, 'graded', 0, 0),
            (18, 7, 1, 'graded', 40, 1), (18, 7, 2, 'graded', 40, 1),
            (19, 7, 1, 'graded', 4, 1), (19, 7, 2, 'graded', -1, 1),
            (20, 7, 1, 'graded', 4, 1), (20, 7, 2, 'graded', 1, -1);
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 7, round_no, 'open', 4, 1
            FROM generate_series(21,29) n CROSS JOIN generate_series(1,2) round_no;
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 8, 1, 'graded', 4, 1 FROM generate_series(1,9) n;
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 0, 1, 'graded', 4, 1 FROM generate_series(1,10) n;
    "#,
    )?;

    publish(&mut tx, false)?;

    let scores = snapshot(&mut tx, "cm-scores-v1")?;
    let expected = json!({
        "schema_version": 1,
        "events": [
            {"region": "global", "event": 7, "league": "graded", "sample_trainers": 13, "cutoffs": vec![375_528; 101]}
        ]
    });
    assert_eq!(scores, expected);

    tx.batch_execute(
        "INSERT INTO companion_sync_prefs VALUES (2, false), (3, false), (4, false), (5, false)",
    )?;
    publish(&mut tx, false)?;

    let empty = snapshot(&mut tx, "cm-scores-v1")?;
    assert_eq!(empty, json!({"schema_version": 1, "events": []}));

    tx.rollback()?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn cmScoresSeparateRegionsAndCountLegacyResultsAsGlobal() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(
        r#"
        INSERT INTO linked_accounts SELECT n, 'verified' FROM generate_series(1,20) n;
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 7, 1, 'graded', 4, 1, 'global' FROM generate_series(1,9) n;
        INSERT INTO trainer_cm_results_with_region VALUES (10, 7, 1, 'graded', 4, 1, NULL);
        INSERT INTO trainer_cm_results_with_region
            SELECT n, 7, 1, 'graded', 5, 0, 'jp' FROM generate_series(11,19) n;
    "#,
    )?;

    publish(&mut tx, false)?;

    let global = json!({
        "region": "global", "event": 7, "league": "graded",
        "sample_trainers": 10, "cutoffs": vec![375_528; 101]
    });
    let partial = snapshot(&mut tx, "cm-scores-v1")?;
    assert_eq!(partial["events"], json!([global]));

    tx.execute(
        "INSERT INTO trainer_cm_results_with_region VALUES (20, 7, 1, 'graded', 5, 0, 'jp')",
        &[],
    )?;
    publish(&mut tx, false)?;

    let jp = json!({
        "region": "jp", "event": 7, "league": "graded",
        "sample_trainers": 10, "cutoffs": vec![565_509; 101]
    });
    let both = snapshot(&mut tx, "cm-scores-v1")?;
    assert_eq!(both["events"], json!([global, jp]));

    tx.rollback()?;
    Ok(())
}
