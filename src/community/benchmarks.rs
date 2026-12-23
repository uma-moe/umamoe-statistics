use super::{skill_costs, MIN_TRAINERS};
use anyhow::{Context, Result};
use postgres::{fallible_iterator::FallibleIterator, Transaction};
use serde_json::Value;

const PUBLIC_SKILLS: &str = concat!(
    include_str!("public-runs.sql"),
    include_str!("public-skills.sql")
);
const BENCHMARKS: &str = concat!(
    include_str!("public-runs.sql"),
    include_str!("benchmarks.sql")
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

pub(super) fn publish(tx: &mut Transaction<'_>) -> Result<()> {
    // Share IDs are unique. Stream builds once and send only priced results back for aggregation.
    let mut shares = Vec::<String>::new();
    let mut costs = Vec::new();

    {
        let mut builds = tx
            .query_raw(PUBLIC_SKILLS, std::iter::empty::<&i32>())
            .context("reading eligible final skills")?;
        while let Some(row) = builds.next()? {
            if let Some(cost) = priceBuild(&row.try_get("skill_array")?) {
                shares.push(row.try_get("share_id")?);
                costs.push(cost);
            }
        }
    }

    tx.execute(BENCHMARKS, &[&MIN_TRAINERS, &shares, &costs, &PERCENTILES])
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
