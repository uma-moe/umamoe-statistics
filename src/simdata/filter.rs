use crate::simdata::{
    ApiError, AptitudeField, AptitudeMode, BuildRow, DetailFilter, DistributionParams, PublicOwner,
    PublicTeam, QueryParam, Requirement, StatField, TeamMatcher, TeamRow, TeamSort,
    TeamsSearchParams, SLOT_ASSIGNMENTS, WILSON_Z,
};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fmt::Write as _;

pub(crate) fn validSnapshotId(value: &str) -> bool {
    (3..=80).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub(crate) fn isDailySnapshotId(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < 14 || &bytes[..2] != b"cm" {
        return false;
    }
    let date_start = bytes.len() - 11;
    let digits = &bytes[2..date_start];
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return false;
    }
    let tail = &bytes[date_start..];
    tail[0] == b'-'
        && tail[1..5].iter().all(u8::is_ascii_digit)
        && tail[5] == b'-'
        && tail[6..8].iter().all(u8::is_ascii_digit)
        && tail[8] == b'-'
        && tail[9..11].iter().all(u8::is_ascii_digit)
}

pub(crate) fn validTeamId(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn validAggregateKey(value: &str) -> bool {
    if matches!(
        value,
        "summary" | "coverage" | "uma-usage" | "skill-effects" | "skill-overview" | "support-cards"
    ) {
        return true;
    }
    if let Some(rest) = value.strip_prefix("skill-detail:") {
        return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit());
    }
    if let Some(rest) = value.strip_prefix("character:") {
        let Some((card, style)) = rest.split_once(':') else {
            return false;
        };
        return !card.is_empty()
            && card.bytes().all(|b| b.is_ascii_digit())
            && matches!(style, "1" | "2" | "3" | "4" | "5" | "6");
    }
    false
}

pub(crate) fn parseLimit(raw: Option<&str>) -> i64 {
    let parsed = raw
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v != 0.0)
        .unwrap_or(40.0);
    let clamped = parsed.clamp(1.0, 100.0);
    clamped.trunc() as i64
}

pub(crate) fn parseOffset(raw: Option<&str>) -> i64 {
    let parsed = raw
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v != 0.0)
        .unwrap_or(0.0);
    let clamped = parsed.trunc().clamp(0.0, 1_000_000.0);
    clamped as i64
}

pub(crate) fn parseRequirements(raw: Option<&str>) -> Result<Vec<Requirement>, ApiError> {
    let invalid = || {
        ApiError::BadRequest(
            "slots must contain up to three valid allow groups and valid exclusions.".to_string(),
        )
    };

    let Some(raw) = raw.filter(|s| !s.is_empty()) else {
        return Ok(vec![Requirement::default(); 3]);
    };

    let parsed: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
    let Some(items) = parsed.as_array() else {
        return Err(invalid());
    };
    if items.is_empty() || items.len() > 12 {
        return Err(invalid());
    }

    let mut slots = Vec::with_capacity(items.len());
    for item in items {
        let Some(obj) = item.as_object() else {
            return Err(invalid());
        };
        if obj.keys().any(|k| {
            !matches!(
                k.as_str(),
                "card" | "chara" | "style" | "exclude" | "anyOf" | "details"
            )
        }) {
            return Err(invalid());
        }

        let exclude = match obj.get("exclude") {
            None => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return Err(invalid()),
        };

        let direct = parseMatcherFromSlot(obj, true).map_err(|_| invalid())?;

        let any_of = match obj.get("anyOf") {
            None => None,
            Some(Value::Array(arr)) if (2..=16).contains(&arr.len()) => {
                if direct.card.is_some() || direct.chara.is_some() || direct.style.is_some() {
                    return Err(invalid());
                }
                let mut options = Vec::with_capacity(arr.len());
                for opt in arr {
                    let Some(opt_obj) = opt.as_object() else {
                        return Err(invalid());
                    };
                    options.push(parseMatcher(opt_obj, false).map_err(|_| invalid())?);
                }
                Some(options)
            }
            Some(_) => return Err(invalid()),
        };

        let details = parseDetails(obj.get("details")).map_err(|_| invalid())?;

        let req = match any_of {
            Some(options) => Requirement {
                card: None,
                chara: None,
                style: None,
                exclude,
                anyOf: options,
                details,
            },
            None => Requirement {
                card: direct.card,
                chara: direct.chara,
                style: direct.style,
                exclude,
                anyOf: Vec::new(),
                details,
            },
        };

        if req.exclude
            && req.card.is_none()
            && req.chara.is_none()
            && req.style.is_none()
            && req.anyOf.is_empty()
            && req.details.is_empty()
        {
            return Err(invalid());
        }

        slots.push(req);
    }

    let allow_count = slots.iter().filter(|s| !s.exclude).count();
    if allow_count > 3 {
        return Err(invalid());
    }

    Ok(slots)
}

fn parseMatcherFromSlot(obj: &Map<String, Value>, allow_empty: bool) -> Result<TeamMatcher, ()> {
    let mut matcher = TeamMatcher::default();
    matcher.card = parsePositiveIntOpt(obj.get("card"), i32::MAX)?;
    matcher.chara = parsePositiveIntOpt(obj.get("chara"), i32::MAX)?;
    matcher.style = parsePositiveIntOpt(obj.get("style"), 6)?;
    if !allow_empty && matcher.card.is_none() && matcher.chara.is_none() && matcher.style.is_none()
    {
        return Err(());
    }
    Ok(matcher)
}

fn parseMatcher(obj: &Map<String, Value>, allow_empty: bool) -> Result<TeamMatcher, ()> {
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "card" | "chara" | "style"))
    {
        return Err(());
    }
    parseMatcherFromSlot(obj, allow_empty)
}

fn parseDetails(value: Option<&Value>) -> Result<Vec<DetailFilter>, ()> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let Some(arr) = value.as_array() else {
        return Err(());
    };
    if arr.len() > 24 {
        return Err(());
    }

    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err(());
        };
        let kind = obj.get("kind").and_then(Value::as_str).ok_or(())?;
        match kind {
            "number" => {
                if obj
                    .keys()
                    .any(|k| !matches!(k.as_str(), "kind" | "field" | "min" | "max"))
                {
                    return Err(());
                }
                let field = match obj.get("field").and_then(Value::as_str) {
                    Some("speed") => StatField::Speed,
                    Some("stamina") => StatField::Stamina,
                    Some("power") => StatField::Power,
                    Some("guts") => StatField::Guts,
                    Some("wit") => StatField::Wit,
                    Some("skillPoints") => StatField::SkillPoints,
                    _ => return Err(()),
                };
                let min = parseIntRangeOpt(obj.get("min"), 0, 100_000)?;
                let max = parseIntRangeOpt(obj.get("max"), 0, 100_000)?;
                if min.is_none() && max.is_none() {
                    return Err(());
                }
                if let (Some(lo), Some(hi)) = (min, max) {
                    if lo > hi {
                        return Err(());
                    }
                }
                out.push(DetailFilter::Number { field, min, max });
            }
            "aptitude" => {
                if obj
                    .keys()
                    .any(|k| !matches!(k.as_str(), "kind" | "field" | "mode" | "grade"))
                {
                    return Err(());
                }
                let field = match obj.get("field").and_then(Value::as_str) {
                    Some("surface") => AptitudeField::Surface,
                    Some("distance") => AptitudeField::Distance,
                    Some("style") => AptitudeField::Style,
                    _ => return Err(()),
                };
                let mode = match obj.get("mode").and_then(Value::as_str) {
                    Some("exact") => AptitudeMode::Exact,
                    Some("not") => AptitudeMode::Not,
                    Some("atLeast") => AptitudeMode::AtLeast,
                    Some("atMost") => AptitudeMode::AtMost,
                    _ => return Err(()),
                };
                let grade = parseStrictInt(obj.get("grade").ok_or(())?)?;
                if !(1..=8).contains(&grade) {
                    return Err(());
                }
                out.push(DetailFilter::Aptitude { field, mode, grade });
            }
            "skill" | "support" => {
                if obj
                    .keys()
                    .any(|k| !matches!(k.as_str(), "kind" | "id" | "exclude" | "lb"))
                {
                    return Err(());
                }
                let id = parseStrictInt(obj.get("id").ok_or(())?)?;
                if id <= 0 {
                    return Err(());
                }
                let exclude = match obj.get("exclude") {
                    None => false,
                    Some(Value::Bool(b)) => *b,
                    Some(_) => return Err(()),
                };
                if kind == "skill" {
                    if obj.contains_key("lb") {
                        return Err(());
                    }
                    out.push(DetailFilter::Skill { id, exclude });
                } else {
                    let lb = parseIntRangeOpt(obj.get("lb"), 0, 4)?;
                    out.push(DetailFilter::Support { id, exclude, lb });
                }
            }
            _ => return Err(()),
        }
    }
    Ok(out)
}

fn parseStrictInt(value: &Value) -> Result<i32, ()> {
    let Value::Number(num) = value else {
        return Err(());
    };
    if let Some(v) = num.as_i64() {
        return i32::try_from(v).map_err(|_| ());
    }
    if let Some(v) = num.as_u64() {
        return i32::try_from(v).map_err(|_| ());
    }
    Err(())
}

fn parsePositiveIntOpt(value: Option<&Value>, max_inclusive: i32) -> Result<Option<i32>, ()> {
    let Some(v) = value else {
        return Ok(None);
    };
    let n = parseStrictInt(v)?;
    if n <= 0 || n > max_inclusive {
        return Err(());
    }
    Ok(Some(n))
}

fn parseIntRangeOpt(value: Option<&Value>, min: i32, max: i32) -> Result<Option<i32>, ()> {
    let Some(v) = value else {
        return Ok(None);
    };
    let n = parseStrictInt(v)?;
    if n < min || n > max {
        return Err(());
    }
    Ok(Some(n))
}

fn hasMatcherCriteria(matcher: &TeamMatcher) -> bool {
    matcher.card.is_some() || matcher.chara.is_some() || matcher.style.is_some()
}

fn hasSlotMatcherCriteria(slot: &Requirement) -> bool {
    slot.card.is_some() || slot.chara.is_some() || slot.style.is_some()
}

fn hasCriteria(slot: &Requirement) -> bool {
    hasSlotMatcherCriteria(slot) || !slot.anyOf.is_empty() || !slot.details.is_empty()
}

pub(crate) fn buildTeamPredicate(slots: &[Requirement], values: &mut Vec<QueryParam>) -> String {
    let included: Vec<&Requirement> = slots
        .iter()
        .filter(|s| !s.exclude && hasCriteria(s))
        .collect();

    let positive = if included.is_empty() {
        "TRUE".to_string()
    } else {
        let mut assignment_clauses = Vec::with_capacity(6);
        for order in SLOT_ASSIGNMENTS {
            let mut clauses = Vec::new();
            for (slot_index, slot) in included.iter().enumerate() {
                let member = order[slot_index] + 1;
                clauses.push(compileRequirement(member, slot, values));
            }
            if clauses.is_empty() {
                assignment_clauses.push("(TRUE)".to_string());
            } else {
                assignment_clauses.push(format!("({})", clauses.join(" AND ")));
            }
        }
        assignment_clauses.join(" OR ")
    };

    let mut parts = vec![format!("({positive})")];
    for slot in slots.iter().filter(|s| s.exclude && hasCriteria(s)) {
        let alternatives: Vec<String> = (1..=3)
            .map(|member| compileRequirement(member, slot, values))
            .collect();
        parts.push(format!("NOT ({})", alternatives.join(" OR ")));
    }
    parts.join(" AND ")
}

fn compileMatcherParts(
    member: usize,
    card: Option<i32>,
    chara: Option<i32>,
    style: Option<i32>,
    values: &mut Vec<QueryParam>,
) -> String {
    let mut clauses = Vec::new();
    if let Some(card) = card {
        values.push(QueryParam::Int(card));
        clauses.push(format!("t.member_card_ids[{member}] = ${}", values.len()));
    }
    if let Some(chara) = chara {
        values.push(QueryParam::Int(chara));
        clauses.push(format!("t.member_chara_ids[{member}] = ${}", values.len()));
    }
    if let Some(style) = style {
        values.push(QueryParam::Int(style));
        clauses.push(format!("t.member_styles[{member}] = ${}", values.len()));
    }
    if clauses.is_empty() {
        "(TRUE)".to_string()
    } else {
        format!("({})", clauses.join(" AND "))
    }
}

fn compileRequirement(member: usize, slot: &Requirement, values: &mut Vec<QueryParam>) -> String {
    let matcher = if !slot.anyOf.is_empty() {
        let options: Vec<String> = slot
            .anyOf
            .iter()
            .map(|opt| compileMatcherParts(member, opt.card, opt.chara, opt.style, values))
            .collect();
        format!("({})", options.join(" OR "))
    } else {
        compileMatcherParts(member, slot.card, slot.chara, slot.style, values)
    };

    let mut parts = vec![matcher];
    compileDetails(member, &slot.details, values, &mut parts);
    format!("({})", parts.join(" AND "))
}

fn compileDetails(
    member: usize,
    details: &[DetailFilter],
    values: &mut Vec<QueryParam>,
    out: &mut Vec<String>,
) {
    for filter in details {
        let build = format!("b{member}");
        match filter {
            DetailFilter::Number { field, min, max } => {
                let expr = match field {
                    StatField::Speed => format!("({build}.public_data->'stats'->>0)::int"),
                    StatField::Stamina => format!("({build}.public_data->'stats'->>1)::int"),
                    StatField::Power => format!("({build}.public_data->'stats'->>2)::int"),
                    StatField::Guts => format!("({build}.public_data->'stats'->>3)::int"),
                    StatField::Wit => format!("({build}.public_data->'stats'->>4)::int"),
                    StatField::SkillPoints => format!("({build}.public_data->>'skillPoints')::int"),
                };
                let mut clauses = Vec::new();
                if let Some(min_val) = min {
                    values.push(QueryParam::Int(*min_val));
                    clauses.push(format!("{expr} >= ${}", values.len()));
                }
                if let Some(max_val) = max {
                    values.push(QueryParam::Int(*max_val));
                    clauses.push(format!("{expr} <= ${}", values.len()));
                }
                out.push(format!("({})", clauses.join(" AND ")));
            }
            DetailFilter::Aptitude { field, mode, grade } => {
                let index = match field {
                    AptitudeField::Distance => 0,
                    AptitudeField::Surface => 1,
                    AptitudeField::Style => 2,
                };
                let operator = match mode {
                    AptitudeMode::Exact => "=",
                    AptitudeMode::Not => "<>",
                    AptitudeMode::AtLeast => ">=",
                    AptitudeMode::AtMost => "<=",
                };
                values.push(QueryParam::Int(*grade));
                out.push(format!(
                    "(strpos('gfedcbas', lower({build}.public_data->'aptitudes'->>{index})) {operator} ${})",
                    values.len()
                ));
            }
            DetailFilter::Skill { id, exclude } => {
                values.push(QueryParam::Int(*id));
                let id_param = values.len();
                let expr = format!(
                    "EXISTS (SELECT 1 FROM jsonb_array_elements({build}.public_data->'skills') skill WHERE (skill->>0)::int = ${id_param})"
                );
                if *exclude {
                    out.push(format!("(NOT {expr})"));
                } else {
                    out.push(format!("({expr})"));
                }
            }
            DetailFilter::Support { id, exclude, lb } => {
                values.push(QueryParam::Int(*id));
                let id_param = values.len();
                let lb_clause = match lb {
                    Some(lb_val) => {
                        values.push(QueryParam::Int(*lb_val));
                        format!(" AND (support->>'lb')::int = ${}", values.len())
                    }
                    None => String::new(),
                };
                let expr = format!(
                    "EXISTS (SELECT 1 FROM jsonb_array_elements({build}.public_data->'deck') support WHERE (support->>'id')::int = ${id_param}{lb_clause})"
                );
                if *exclude {
                    out.push(format!("(NOT {expr})"));
                } else {
                    out.push(format!("({expr})"));
                }
            }
        }
    }
}

pub(crate) fn buildDetailJoins(slots: &[Requirement]) -> String {
    if !slots.iter().any(|s| !s.details.is_empty()) {
        return String::new();
    }
    (1..=3)
        .map(|member| {
            format!(
                "JOIN simulation_builds b{member} ON b{member}.snapshot_id=t.snapshot_id AND b{member}.build_id=t.member_build_ids[{member}]"
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(crate) fn buildTeamSearchSql(
    snapshot_id: &str,
    params: &TeamsSearchParams,
) -> (String, Vec<QueryParam>) {
    let mut values = vec![QueryParam::Text(snapshot_id.to_string())];
    let predicate = buildTeamPredicate(&params.slots, &mut values);
    let detail_joins = buildDetailJoins(&params.slots);
    values.push(QueryParam::Int64(params.limit));
    let limit_param = values.len();
    values.push(QueryParam::Int64(params.offset));
    let offset_param = values.len();

    let observed_rate = "(team_wins::double precision / NULLIF(evaluation_races,0))";
    let lower_bound = format!(
        "(({observed_rate}
        + 3.841458820694124 / (2 * NULLIF(evaluation_races,0))
        - 1.959963984540054 * sqrt((
            {observed_rate} * (1 - {observed_rate})
            + 3.841458820694124 / (4 * NULLIF(evaluation_races,0))
          ) / NULLIF(evaluation_races,0)))
        / (1 + 3.841458820694124 / NULLIF(evaluation_races,0)))"
    );
    let order = match params.sort {
        TeamSort::Lower => format!(
            "{lower_bound} DESC NULLS LAST, team_wins::double precision / NULLIF(evaluation_races,0) DESC"
        ),
        TeamSort::Rate => {
            "team_wins::double precision / NULLIF(evaluation_races,0) DESC NULLS LAST, evaluation_races DESC".to_string()
        }
    };

    let cohort_filter = if params.uniquePlayers {
        "NOT t.is_historical AND NOT t.is_benched"
    } else {
        "TRUE"
    };
    let matching_unique = if params.uniquePlayers {
        "(NOT t.consistent_usage OR t.best_owner_rank = 1)"
    } else {
        "TRUE"
    };
    let owner_unique = if params.uniquePlayers {
        "owner_rank = 1"
    } else {
        "TRUE"
    };

    let sql = format!(
        "
        WITH cohort_ranked AS MATERIALIZED (
            SELECT t.*, coalesce(s.public_metadata->'playerUsage'->>'schemaVersion' = '1', false) AS consistent_usage, row_number() OVER (PARTITION BY t.owner_key ORDER BY
                t.team_wins::double precision / NULLIF(t.evaluation_races, 0) DESC NULLS LAST,
                t.evaluation_races DESC, t.team_id) AS best_owner_rank
            FROM simulation_teams t JOIN simulation_snapshots s USING(snapshot_id)
            WHERE t.snapshot_id=$1 AND s.enabled AND ({cohort_filter})
        ), matching AS (
            SELECT t.*, count(*) OVER ()::int AS total_teams
            FROM cohort_ranked t
            {detail_joins}
            JOIN simulation_snapshots s ON s.snapshot_id = t.snapshot_id
            WHERE t.snapshot_id = $1 AND s.enabled AND ({predicate}) AND ({matching_unique})
        ), owner_ranked AS (
            SELECT matching.*, row_number() OVER (PARTITION BY owner_key ORDER BY {order}, team_id) AS owner_rank
            FROM matching
        ), totals AS MATERIALIZED (
            SELECT count(DISTINCT owner_key)::int AS total_owners FROM matching
        )
        SELECT owner_ranked.*, totals.total_owners
        FROM owner_ranked CROSS JOIN totals
        WHERE ({owner_unique})
        ORDER BY {order}, team_id
        LIMIT ${limit_param} OFFSET ${offset_param}
    "
    );

    (sql, values)
}

pub(crate) fn buildTeamDistributionSql(
    snapshot_id: &str,
    params: &DistributionParams,
) -> (String, Vec<QueryParam>) {
    let mut values = vec![QueryParam::Text(snapshot_id.to_string())];
    let predicate = buildTeamPredicate(&params.slots, &mut values);
    let detail_joins = buildDetailJoins(&params.slots);

    let observed_rate = "(t.team_wins::double precision / NULLIF(t.evaluation_races, 0))";
    let lower_bound = format!(
        "(({observed_rate}
        + 3.841458820694124 / (2 * NULLIF(t.evaluation_races, 0))
        - 1.959963984540054 * sqrt((
            {observed_rate} * (1 - {observed_rate})
            + 3.841458820694124 / (4 * NULLIF(t.evaluation_races, 0))
          ) / NULLIF(t.evaluation_races, 0)))
        / (1 + 3.841458820694124 / NULLIF(t.evaluation_races, 0)))"
    );
    let owner_order = match params.sort {
        TeamSort::Lower => "lower_bound DESC NULLS LAST, observed_rate DESC NULLS LAST, team_id",
        TeamSort::Rate => "observed_rate DESC NULLS LAST, evaluation_races DESC, team_id",
    };

    let cohort_filter = if params.uniquePlayers {
        "NOT t.is_historical AND NOT t.is_benched"
    } else {
        "TRUE"
    };
    let matching_unique = if params.uniquePlayers {
        "(NOT t.consistent_usage OR t.best_owner_rank = 1)"
    } else {
        "TRUE"
    };
    let selected_filter = if params.uniquePlayers {
        "owner_rank = 1"
    } else {
        "TRUE"
    };

    let percentile_fractions = (0..=100)
        .map(|p| format!("{:.2}", f64::from(p) / 100.0))
        .collect::<Vec<_>>()
        .join(", ");

    let sql = format!(
        "
        WITH cohort_ranked AS MATERIALIZED (
            SELECT t.*, coalesce(s.public_metadata->'playerUsage'->>'schemaVersion' = '1', false) AS consistent_usage, row_number() OVER (PARTITION BY t.owner_key ORDER BY
                t.team_wins::double precision / NULLIF(t.evaluation_races, 0) DESC NULLS LAST,
                t.evaluation_races DESC, t.team_id) AS best_owner_rank
            FROM simulation_teams t JOIN simulation_snapshots s USING(snapshot_id)
            WHERE t.snapshot_id=$1 AND s.enabled AND ({cohort_filter})
        ), matching AS MATERIALIZED (
            SELECT t.team_id, t.owner_key, t.evaluation_races,
                   {observed_rate} AS observed_rate,
                   {lower_bound} AS lower_bound
            FROM cohort_ranked t
            {detail_joins}
            JOIN simulation_snapshots s ON s.snapshot_id = t.snapshot_id
            WHERE t.snapshot_id = $1 AND s.enabled AND ({predicate}) AND ({matching_unique})
        ), owner_ranked AS (
            SELECT matching.*,
                   row_number() OVER (PARTITION BY owner_key ORDER BY {owner_order}) AS owner_rank
            FROM matching
        ), selected AS MATERIALIZED (
            SELECT * FROM owner_ranked WHERE {selected_filter}
        ), stats AS (
            SELECT count(*)::int AS total_teams,
                   avg(observed_rate) AS average_win_rate,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY lower_bound) AS median,
                   percentile_cont(0.9) WITHIN GROUP (ORDER BY lower_bound) AS top_decile,
                   percentile_cont(ARRAY[{percentile_fractions}]::double precision[]) WITHIN GROUP (ORDER BY lower_bound) AS percentiles
            FROM selected
        ), bins AS (
            SELECT GREATEST(0, LEAST(32, floor(lower_bound * 33)::int)) AS bin_index,
                   count(*)::int AS bin_count,
                   min(observed_rate) AS observed_min,
                   max(observed_rate) AS observed_max
            FROM selected
            WHERE lower_bound IS NOT NULL
            GROUP BY 1
        )
        SELECT stats.total_teams, stats.average_win_rate, stats.median, stats.top_decile,
               stats.percentiles,
               bins.bin_index, bins.bin_count, bins.observed_min, bins.observed_max
        FROM stats LEFT JOIN bins ON TRUE
        ORDER BY bins.bin_index
    "
    );

    (sql, values)
}

pub(crate) fn canonicalizeSlotsKey(slots: &[Requirement]) -> String {
    let mut out = String::from("[");
    for (idx, slot) in slots.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write!(
            &mut out,
            "{{\"c\":{},\"h\":{},\"s\":{},\"x\":{},\"a\":[",
            optI32Str(slot.card),
            optI32Str(slot.chara),
            optI32Str(slot.style),
            if slot.exclude { 1 } else { 0 },
        )
        .ok();
        for (a_idx, opt) in slot.anyOf.iter().enumerate() {
            if a_idx > 0 {
                out.push(',');
            }
            if hasMatcherCriteria(opt) {
                write!(
                    &mut out,
                    "{}:{}:{}",
                    optI32Str(opt.card),
                    optI32Str(opt.chara),
                    optI32Str(opt.style)
                )
                .ok();
            }
        }
        out.push_str("],\"d\":[");
        for (d_idx, detail) in slot.details.iter().enumerate() {
            if d_idx > 0 {
                out.push(',');
            }
            match detail {
                DetailFilter::Number { field, min, max } => {
                    write!(
                        &mut out,
                        "n:{}:{}:{}",
                        *field as u8,
                        optI32Str(*min),
                        optI32Str(*max)
                    )
                    .ok();
                }
                DetailFilter::Aptitude { field, mode, grade } => {
                    write!(&mut out, "a:{}:{}:{grade}", *field as u8, *mode as u8).ok();
                }
                DetailFilter::Skill { id, exclude } => {
                    write!(&mut out, "k:{id}:{}", if *exclude { 1 } else { 0 }).ok();
                }
                DetailFilter::Support { id, exclude, lb } => {
                    write!(
                        &mut out,
                        "p:{id}:{}:{}",
                        if *exclude { 1 } else { 0 },
                        optI32Str(*lb)
                    )
                    .ok();
                }
            }
        }
        out.push_str("]}");
    }
    out.push(']');
    out
}

fn optI32Str(val: Option<i32>) -> String {
    match val {
        Some(n) => n.to_string(),
        None => "-".to_string(),
    }
}

pub(crate) fn canonicalizeTeamsCacheKey(snapshot_id: &str, params: &TeamsSearchParams) -> String {
    let sort = match params.sort {
        TeamSort::Lower => "lower",
        TeamSort::Rate => "rate",
    };
    let players = if params.uniquePlayers {
        "unique"
    } else {
        "all"
    };
    format!(
        "teams:{snapshot_id}:{sort}:{players}:{}:{}:{}",
        params.limit,
        params.offset,
        canonicalizeSlotsKey(&params.slots)
    )
}

pub(crate) fn canonicalizeDistributionCacheKey(
    snapshot_id: &str,
    params: &DistributionParams,
) -> String {
    let sort = match params.sort {
        TeamSort::Lower => "lower",
        TeamSort::Rate => "rate",
    };
    let players = if params.uniquePlayers {
        "unique"
    } else {
        "all"
    };
    format!(
        "dist:{snapshot_id}:{sort}:{players}:{}",
        canonicalizeSlotsKey(&params.slots)
    )
}

pub(crate) fn wilson(wins: i32, races: i32) -> [f64; 2] {
    if races <= 0 {
        return [0.0, 1.0];
    }
    let w = f64::from(wins);
    let n = f64::from(races);
    let z = WILSON_Z;
    let z2 = z * z;
    let p = w / n;
    let denominator = 1.0 + z2 / n;
    let centre = p + z2 / (2.0 * n);
    let spread = z * ((p * (1.0 - p) + z2 / (4.0 * n)) / n).sqrt();
    [
        ((centre - spread) / denominator).max(0.0),
        ((centre + spread) / denominator).min(1.0),
    ]
}

pub(crate) fn publicOwner(owner_key: &str) -> PublicOwner {
    let suffix = owner_key.strip_prefix('p').unwrap_or(owner_key);
    let label = match suffix.parse::<i64>() {
        Ok(index) if !suffix.is_empty() => format!("Player {}", index + 1),
        _ => format!("Player {owner_key}"),
    };
    PublicOwner {
        id: owner_key.to_string(),
        names: vec![label],
    }
}

pub(crate) fn projectTeams(
    snapshot_id: &str,
    rows: &[TeamRow],
    builds: &[BuildRow],
) -> Vec<PublicTeam> {
    let by_id: HashMap<&str, &BuildRow> = builds.iter().map(|b| (b.buildId.as_str(), b)).collect();

    rows.iter()
        .map(|row| {
            let members = row
                .memberBuildIds
                .iter()
                .map(|build_id| {
                    let mut map = Map::new();
                    map.insert("id".to_string(), Value::String(build_id.clone()));
                    if let Some(build) = by_id.get(build_id.as_str()) {
                        if let Value::Object(public_obj) = &build.publicData {
                            for (k, v) in public_obj {
                                if k != "id" && k != "input" {
                                    map.insert(k.clone(), v.clone());
                                }
                            }
                        }
                        if !map.get("fans").is_some_and(|v| !v.is_null()) {
                            if let Some(fans) = build.fans {
                                map.insert("fans".to_string(), Value::from(fans));
                            }
                        }
                        if !map.get("wins").is_some_and(|v| !v.is_null()) {
                            if let Some(wins) = build.wins {
                                map.insert("wins".to_string(), Value::from(wins));
                            }
                        }
                    }
                    Value::Object(map)
                })
                .collect();

            let evaluated_fallback = || {
                row.evaluationSnapshotId
                    .clone()
                    .unwrap_or_else(|| snapshot_id.to_string())
            };

            let (historical, evaluated_hist) = if row.isHistorical {
                (Some(true), Some(evaluated_fallback()))
            } else {
                (None, None)
            };

            let (benched, bench_reason, bench_date, evaluated_bench) = if row.isBenched {
                (
                    Some(true),
                    Some(
                        row.benchReason
                            .clone()
                            .unwrap_or_else(|| "Benched from future simulation runs".to_string()),
                    ),
                    row.benchDate
                        .as_deref()
                        .map(|d| d.chars().take(10).collect::<String>()),
                    Some(evaluated_fallback()),
                )
            } else {
                (None, None, None, None)
            };

            PublicTeam {
                id: row.teamId.clone(),
                owner: publicOwner(&row.ownerKey),
                members,
                wins: row.teamWins,
                n: row.evaluationRaces,
                ci: wilson(row.teamWins, row.evaluationRaces),
                memberWins: row.memberWins.clone(),
                newToday: row.isNewToday.then_some(true),
                historical,
                benched,
                benchReason: bench_reason,
                benchDate: bench_date,
                evaluatedSnapshotId: evaluated_bench.or(evaluated_hist),
            }
        })
        .collect()
}
