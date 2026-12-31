use super::{skill_costs, MIN_TRAINERS};
use anyhow::{Context, Result};
use postgres::{fallible_iterator::FallibleIterator, Transaction};
use serde_json::Value;

const PUBLIC_SKILLS: &str = concat!(
    include_str!("public-runs.sql"),
    include_str!("public-skills.sql")
);
const PUBLIC_SKILLS_CAREERS: &str = concat!(
    include_str!("public-runs-careers.sql"),
    include_str!("public-skills.sql")
);
const BENCHMARKS: &str = concat!(
    include_str!("public-runs.sql"),
    include_str!("benchmarks.sql")
);
const BENCHMARKS_CAREERS: &str = concat!(
    include_str!("public-runs-careers.sql"),
    include_str!("benchmarks-careers.sql")
);
const PERCENTILES: &[f64] = &[0.10, 0.25, 0.50, 0.75, 0.90, 0.99];

fn priceBuild(skills: &Value) -> Option<i32> {
    let skills = skills.as_array()?;
    if !(1..=128).contains(&skills.len()) {
        return None;
    }

    let mut ids = Vec::with_capacity(skills.len());
    for skill in skills {
        let id = i32::try_from(skill.get("skill_id")?.as_i64()?).ok()?;
        if id <= 0 || ids.contains(&id) {
            return None;
        }

        ids.push(id);
    }

    skill_costs::effective_sp(&ids)
}

#[allow(dead_code)]
pub(super) fn publish(tx: &mut Transaction<'_>) -> Result<()> {
    publishWithTables(tx, umamoe_statistics_generator::readNewStatisticsTables())
}

pub(super) fn publishWithTables(tx: &mut Transaction<'_>, use_new_tables: bool) -> Result<()> {
    let public_skills_sql = if use_new_tables {
        PUBLIC_SKILLS_CAREERS
    } else {
        PUBLIC_SKILLS
    };
    let benchmarks_sql = if use_new_tables {
        BENCHMARKS_CAREERS
    } else {
        BENCHMARKS
    };

    let mut run_keys = Vec::<String>::new();
    let mut costs = Vec::new();

    {
        let mut builds = tx
            .query_raw(public_skills_sql, std::iter::empty::<&i32>())
            .context("reading eligible final skills")?;
        while let Some(row) = builds.next()? {
            if let Some(cost) = priceBuild(&row.try_get("skill_array")?) {
                run_keys.push(row.try_get("run_key")?);
                costs.push(cost);
            }
        }
    }

    tx.execute(
        benchmarks_sql,
        &[&MIN_TRAINERS, &run_keys, &costs, &PERCENTILES],
    )
    .context("aggregating training benchmarks")?;
    Ok(())
}

#[test]
fn rejectsMalformedOrPartialVeteranBuilds() {
    use serde_json::json;

    for invalid in [
        json!({}),
        json!([]),
        json!([{"skill_id": 100011}, {}]),
        json!([{"skill_id": 100011}, {"skill_id": 100011}]),
        json!([{"skill_id": "100011"}]),
        json!([{"skill_id": 200012.5}]),
        json!([{"skill_id": -1}]),
        json!([{"skill_id": 9999999999_i64}]),
    ] {
        assert_eq!(priceBuild(&invalid), None);
    }
}
