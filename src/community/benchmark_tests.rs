use super::{createTables, localDatabase, publish, snapshot};
use anyhow::Result;
use serde_json::json;

const MANUAL: &str = "training-benchmarks-v1:global:manual";
const INDEPENDENT: &str = "training-benchmarks-v1:jp:independent";

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn benchmarksUseEachRunsStatsAndFinalBuildWithinTheSameScope() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(r#"
        INSERT INTO linked_accounts SELECT n, 'verified' FROM generate_series(1,10) n;
        INSERT INTO linked_accounts VALUES (1, 'verified');
        INSERT INTO training_runs (account_id, scenario_id, card_id, run_mode, region, status,
            rank_score, visibility, share_id, final_stats, trained_chara_id, share_scope, has_turn_log, turn_count)
            SELECT n, 5, 101101, 'manual', 'global', 'completed', 9900 + 100*n, 'public', 'manual-' || n,
                jsonb_build_object('speed',1200 + 100*n, 'stamina',1100 - 100*n, 'power',700,
                                   'guts',0, CASE WHEN n > 5 THEN 'wiz' ELSE 'wit' END, 900+n),
                42, 'full_replay', TRUE, 72
            FROM generate_series(1,10) n;
        INSERT INTO veteran_characters
            SELECT n, 42, 101101, 5, 9900 + 100*n, CASE
                WHEN n = 1 THEN '[{"skill_id":100011}]'::jsonb
                WHEN n < 5 THEN '[{"skill_id":900011}]'::jsonb
                WHEN n < 8 THEN '[{"skill_id":100011},{"skill_id":900011},{"skill_id":200012}]'::jsonb
                ELSE '[{"skill_id":200014},{"skill_id":200012}]'::jsonb
            END FROM generate_series(1,10) n;
        INSERT INTO training_runs (account_id, scenario_id, card_id, run_mode, region, status,
            rank_score, visibility, share_id, final_stats, trained_chara_id, share_scope, has_turn_log, turn_count)
            SELECT n, 5, 101101, 'independent', 'jp', 'completed', 2000, 'public', 'independent-' || n,
                   '[100,200,300,400,500]'::jsonb, 42, 'summary_only', FALSE, 0
            FROM generate_series(1,10) n;
        INSERT INTO training_runs (account_id, scenario_id, card_id, run_mode, region, status,
            rank_score, visibility, share_id, final_stats)
            VALUES (1,5,101102,'manual','global','completed',15000,'public','extra','[999,999,999,999]');
    "#)?;

    publish(&mut tx, false)?;

    let manual = snapshot(&mut tx, MANUAL)?;
    assert_eq!(manual[0]["card_id"], json!(null));
    assert_eq!(manual[0]["runs"], 11);
    assert_eq!(manual[0]["stat_samples"], 10);
    assert_eq!(manual[0]["effective_sp_samples"], 10);
    assert!(manual[2].is_null());

    let trainee = &manual[1];
    let expected = json!({
        "scenario_id": 5, "card_id": 101101, "trainers": 10, "runs": 10,
        "scores": [10000,10200,10400,10700,10800,10900],
        "stat_samples": 10, "median_stats": 3905,
        "speed": [1300,1500,1700,2000,2100,2200], "stamina": [100,300,500,800,900,1000],
        "power": [700,700,700,700,700,700], "guts": [0,0,0,0,0,0], "wit": [901,903,905,908,909,910],
        "total_stats": [3901,3903,3905,3908,3909,3910],
        "effective_sp_samples": 10, "effective_sp": [0,200,290,330,330,330],
        "blue": 0, "blue_total": 0, "pink": 0, "pink_total": 0
    });
    assert_eq!(trainee, &expected);

    let independent = snapshot(&mut tx, INDEPENDENT)?;
    assert_eq!(independent[0]["runs"], 10);
    assert_eq!(independent[0]["median_stats"], 1500);
    assert_eq!(independent[1]["wit"], json!([500, 500, 500, 500, 500, 500]));
    assert_eq!(independent[1]["effective_sp_samples"], 0);
    assert!(independent[1]["effective_sp"].is_null());
    for name in [
        "training-benchmarks-v1:jp:manual",
        "training-benchmarks-v1:global:independent",
    ] {
        assert_eq!(snapshot(&mut tx, name)?, json!([]));
    }

    tx.execute("INSERT INTO companion_sync_prefs VALUES (1, false)", &[])?;
    publish(&mut tx, false)?;
    assert_eq!(snapshot(&mut tx, MANUAL)?, json!([]));
    assert_eq!(snapshot(&mut tx, INDEPENDENT)?, json!([]));

    tx.rollback()?;
    Ok(())
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn benchmarkSamplesRequireTenDistinctTrainersPerMetric() -> Result<()> {
    let mut db = localDatabase()?;
    let mut tx = db.transaction()?;
    createTables(&mut tx)?;
    tx.batch_execute(r#"
        INSERT INTO linked_accounts SELECT n, 'verified' FROM generate_series(1,18) n;
        INSERT INTO linked_accounts VALUES (19, 'pending');
        INSERT INTO user_privacy_settings VALUES (11, FALSE, '{veterans}');
        INSERT INTO training_runs (account_id, scenario_id, card_id, run_mode, region, status,
            rank_score, visibility, share_id, final_stats, trained_chara_id, share_scope,
            has_turn_log, turn_count, redact_trainer)
            SELECT n, 5, 101101, 'manual', 'global', 'completed', 10000, 'public', 'manual-' || n,
                CASE WHEN n < 10 THEN '[1,2,3,4,5]'::jsonb ELSE '[1,2,3,4,"5"]'::jsonb END,
                42, CASE WHEN n = 12 THEN 'summary_only' ELSE 'full_replay' END,
                n <> 13, 72, n = 14
            FROM generate_series(1,19) n;
        INSERT INTO veteran_characters
            SELECT n, 42, CASE WHEN n = 15 THEN 101102 ELSE 101101 END,
                   CASE WHEN n = 16 THEN 6 ELSE 5 END, CASE WHEN n = 17 THEN 1234 ELSE 10000 END,
                   CASE WHEN n = 10 THEN '[{"skill_id":777777}]'::jsonb ELSE '[{"skill_id":900011}]'::jsonb END
            FROM generate_series(1,19) n WHERE n <> 18;
        INSERT INTO training_runs (account_id, scenario_id, run_mode, region, status, sparks,
            rank_score, visibility, share_id, card_id, final_stats, trained_chara_id, share_scope,
            redact_trainer, has_turn_log, turn_count)
            SELECT account_id, scenario_id, run_mode, region, status, sparks,
            rank_score, visibility, 'repeat', card_id, final_stats, trained_chara_id, share_scope,
            redact_trainer, has_turn_log, turn_count FROM training_runs WHERE account_id = 1;
    "#)?;

    publish(&mut tx, false)?;

    let below = snapshot(&mut tx, MANUAL)?;
    assert_eq!(below[0]["trainers"], 19);
    assert_eq!(below[0]["runs"], 20);
    assert_eq!(below[0]["stat_samples"], 0);
    assert_eq!(below[0]["effective_sp_samples"], 0);
    for metric in [
        "median_stats",
        "total_stats",
        "speed",
        "stamina",
        "power",
        "guts",
        "wit",
        "effective_sp",
    ] {
        assert!(below[0][metric].is_null(), "{metric} should be withheld");
    }

    tx.execute(
        "UPDATE training_runs SET final_stats = '[1,2,3,4,5]' WHERE account_id = 10",
        &[],
    )?;
    publish(&mut tx, false)?;
    let enough_stats = snapshot(&mut tx, MANUAL)?;
    assert_eq!(enough_stats[0]["stat_samples"], 11);
    assert_eq!(enough_stats[0]["median_stats"], 15);
    assert!(enough_stats[0]["effective_sp"].is_null());

    tx.execute(
        "UPDATE user_privacy_settings SET hidden_sections = '{}' WHERE account_id = 11",
        &[],
    )?;
    publish(&mut tx, false)?;
    let enough_skills = snapshot(&mut tx, MANUAL)?;
    assert_eq!(enough_skills[0]["effective_sp_samples"], 11);
    assert_eq!(enough_skills[0]["effective_sp"][2], 200);

    tx.rollback()?;
    Ok(())
}
