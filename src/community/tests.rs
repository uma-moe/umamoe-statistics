use super::*;
use serde_json::{json, Value};

fn snapshot(tx: &mut Transaction<'_>, name: &str) -> Result<Value> {
    let row = tx.query_one(
        "SELECT payload FROM community_stat_snapshots WHERE name = $1",
        &[&name],
    )?;
    Ok(row.try_get(0)?)
}

#[test]
#[ignore = "requires STATISTICS_TEST_DATABASE_URL on localhost"]
fn communitySnapshots() -> Result<()> {
    let url = std::env::var("STATISTICS_TEST_DATABASE_URL")?;
    let parsed = url::Url::parse(&url)?;
    anyhow::ensure!(matches!(
        parsed.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]")
    ));

    let mut db = Client::connect(&url, NoTls)?;
    let mut tx = db.transaction()?;
    tx.batch_execute("SET LOCAL search_path = pg_temp")?;
    tx.batch_execute(include_str!("schema.sql"))?;
    tx.batch_execute(r#"
        CREATE TEMP TABLE companion_sync_prefs(account_id int, allow_anon_aggregates boolean);
        CREATE TEMP TABLE user_privacy_settings(account_id int, profile_hidden boolean, hidden_sections text[]);
        CREATE TEMP TABLE trainer_gacha_pulls(account_id int, banner_id int, gacha_type text, rarity int, pulled_at timestamptz, is_free boolean);
        CREATE TEMP TABLE training_runs(account_id int, scenario_id int, run_mode text, region text, status text, sparks jsonb);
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
        INSERT INTO training_runs
            SELECT n, 4, 'ace', 'global', 'completed', '{"blue_stars":3}' FROM generate_series(1,13) n;
    "#)?;

    publish(&mut tx)?;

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
    publish(&mut tx)?;

    let empty = json!({"community": [], "community_totals": {}});
    let updated = snapshot(&mut tx, "pulls-v1")?;
    assert_eq!(updated["community"], json!([]));
    assert_eq!(updated["last_30_days"], empty);
    assert_eq!(snapshot(&mut tx, "activity-v1")?, json!([]));
    assert_eq!(snapshot(&mut tx, "training-v1")?, json!({"community": []}));
    tx.rollback()?;
    Ok(())
}
