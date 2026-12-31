use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use postgres::{Client, NoTls};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::Read;
use std::path::Path;
use tracing::{info, warn};

use crate::r2::R2Client;
use crate::training::turn_parser::parseTurnDocuments;
use crate::types::training::{DeckCardSlot, NormalizedTrainingRun, ParentRecord, SparkSummary};

const CARDS_JSON: &str = include_str!("../cards.json");
const MAX_CACHED_ARCHIVES: usize = 8;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
const GZIP_MAGIC: [u8; 2] = [0x1F, 0x8B];
pub const MAX_RECORDING_BYTES: usize = 32 * 1024 * 1024;
const MAX_ARCHIVE_BYTES: usize = 512 * 1024 * 1024;

fn jsonBool(val: Option<&Value>) -> Option<bool> {
    match val? {
        Value::Bool(b) => Some(*b),
        Value::String(s) if s.eq_ignore_ascii_case("true") => Some(true),
        Value::String(s) if s.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

pub fn loadSupportCardTypeMap() -> Result<HashMap<u32, u32>> {
    let raw: Value = serde_json::from_str(CARDS_JSON).context("parse embedded src/cards.json")?;
    let mut map = HashMap::new();
    if let Some(arr) = raw.as_array() {
        for item in arr {
            let id = item.get("id").and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            });
            let raw_type = item.get("type").and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            });
            let is_group =
                jsonBool(item.get("group").or_else(|| item.get("is_group"))).unwrap_or(false);
            if let (Some(card_id), Some(t)) = (id, raw_type) {
                let normalized = match t as u32 {
                    6 if is_group => 6,
                    6 => 5,
                    other => other,
                };
                map.insert(card_id as u32, normalized);
            }
        }
    }
    Ok(map)
}

pub fn hashAccountId(account_id: &str) -> String {
    let digest = Sha256::digest(account_id.as_bytes());
    hex::encode(&digest[..8])
}

pub fn decompressBytesWithLimit(bytes: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    if bytes.starts_with(&ZSTD_MAGIC) {
        let decoder =
            zstd::stream::read::Decoder::new(bytes).context("init zstd decoder for R2 payload")?;
        let mut out = Vec::new();
        decoder
            .take((max_bytes + 1) as u64)
            .read_to_end(&mut out)
            .context("decompress zstd R2 payload")?;
        if out.len() > max_bytes {
            anyhow::bail!("decompressed zstd payload exceeds {max_bytes} byte limit");
        }
        return Ok(out);
    }

    if bytes.starts_with(&GZIP_MAGIC) {
        let decoder = GzDecoder::new(bytes);
        let mut out = Vec::new();
        decoder
            .take((max_bytes + 1) as u64)
            .read_to_end(&mut out)
            .context("gunzip R2 payload")?;
        if out.len() > max_bytes {
            anyhow::bail!("decompressed gzip payload exceeds {max_bytes} byte limit");
        }
        return Ok(out);
    }

    if bytes.len() > max_bytes {
        anyhow::bail!("raw payload exceeds {max_bytes} byte limit");
    }
    Ok(bytes.to_vec())
}

pub fn decompressPayloadBytes(bytes: &[u8]) -> Result<Vec<u8>> {
    decompressBytesWithLimit(bytes, MAX_RECORDING_BYTES)
}

pub fn gunzipBytes(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(bytes);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out).context("gunzip R2 payload")?;
    Ok(out)
}

struct ArchiveCache {
    entries: HashMap<String, HashMap<String, Value>>,
    order: VecDeque<String>,
}

impl ArchiveCache {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn getRunFromArchive(
        &mut self,
        r2: &R2Client,
        bucket: &str,
        archive_key: &str,
        run_id: &str,
    ) -> Result<Option<Value>> {
        if !self.entries.contains_key(archive_key) {
            while self.entries.len() >= MAX_CACHED_ARCHIVES {
                if let Some(oldest) = self.order.pop_front() {
                    self.entries.remove(&oldest);
                } else {
                    break;
                }
            }
            let mut by_run = HashMap::new();
            if let Some(bytes) = r2.getObjectFromBucket(bucket, archive_key)? {
                let raw = decompressBytesWithLimit(&bytes, MAX_ARCHIVE_BYTES)?;
                let text = String::from_utf8(raw).context("archive JSONL UTF-8")?;
                for line in text.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Ok(rec) = serde_json::from_str::<Value>(trimmed) {
                        if let Some(id) = rec.get("run_id").and_then(Value::as_str) {
                            by_run.insert(id.to_string(), rec);
                        }
                    }
                }
            }
            self.order.push_back(archive_key.to_string());
            self.entries.insert(archive_key.to_string(), by_run);
        }

        Ok(self
            .entries
            .get(archive_key)
            .and_then(|map| map.get(run_id))
            .cloned())
    }
}

pub fn loadRunsFromPostgresAndR2(
    database_url: &str,
    r2: Option<&R2Client>,
    runs_bucket: &str,
    card_types: &HashMap<u32, u32>,
    limit: Option<i64>,
    max_turn_fetches: usize,
) -> Result<Vec<NormalizedTrainingRun>> {
    loadRunsFromPostgresAndR2WithTables(
        database_url,
        r2,
        runs_bucket,
        card_types,
        limit,
        max_turn_fetches,
        crate::readNewStatisticsTables(),
    )
}

fn trainingRunsQuery(limit_clause: &str) -> String {
    format!(
        r#"
        SELECT
            tr.run_id::text,
            tr.account_id,
            CASE
                WHEN tr.visibility = 'public' AND NOT tr.redact_trainer THEN t.name
                ELSE NULL
            END AS public_player_name,
            CASE
                WHEN tr.visibility <> 'private' THEN tr.run_id::text
                ELSE NULL
            END AS share_id,
            tr.visibility,
            COALESCE(tr.card_id, 0) AS card_id,
            tr.scenario_id,
            tr.region,
            tr.run_mode,
            tr.status,
            tr.has_turn_log,
            tr.turn_count,
            COALESCE(tr.rank_score, 0) AS rank_score,
            tr.luck_score,
            tr.final_stats,
            tr.deck,
            tr.parents,
            tr.sparks,
            tr.summary_metrics,
            tr.r2_key,
            tr.r2_turns_prefix,
            tr.r2_log_key,
            tr.r2_archived_key,
            tr.started_at,
            COALESCE(tr.completed_at, tr.created_at) AS completed_at
        FROM training_runs tr
        LEFT JOIN companion_sync_prefs p ON p.account_id = tr.account_id
        LEFT JOIN trainer t ON t.account_id = tr.account_id
        WHERE tr.status = 'completed'
          AND (COALESCE(p.allow_anon_aggregates, TRUE) = TRUE OR tr.visibility = 'public')
        ORDER BY COALESCE(tr.completed_at, tr.created_at) DESC
        {limit_clause}
        "#
    )
}

fn careersQuery(limit_clause: &str) -> String {
    format!(
        r#"
        SELECT
            c.run_id::text,
            c.account_id,
            CASE
                WHEN c.visibility = 'public' AND NOT c.redact_trainer THEN t.name
                ELSE NULL
            END AS public_player_name,
            CASE
                WHEN c.visibility <> 'private' THEN c.run_id::text
                ELSE NULL
            END AS share_id,
            c.visibility,
            COALESCE(c.card_id, 0) AS card_id,
            c.scenario_id,
            c.region,
            c.run_mode,
            c.status,
            c.has_turn_log,
            c.turn_count::int,
            COALESCE(c.rank_score, 0)::bigint AS rank_score,
            c.luck_score,
            c.speed::int,
            c.stamina::int,
            c.power::int,
            c.guts::int,
            c.wit::int,
            c.deck_card_ids,
            c.deck_limit_breaks,
            c.blue_type,
            c.blue_stars::int,
            c.pink_type,
            c.pink_stars::int,
            c.green_stars::int,
            c.white_count::int,
            c.sparks_3star::int,
            c.fans,
            c.races_run::int,
            c.unspent_sp,
            c.extra,
            c.file_format::int,
            to_char(
                COALESCE(
                    c.file_month,
                    (COALESCE(c.started_at, c.completed_at, c.created_at) AT TIME ZONE 'UTC')::date
                ),
                'YYYY-MM'
            ) AS file_month_str,
            c.started_at,
            COALESCE(c.completed_at, c.created_at) AS completed_at
        FROM careers c
        LEFT JOIN companion_sync_prefs p ON p.account_id = c.account_id
        LEFT JOIN trainer t ON t.account_id = c.account_id
        WHERE c.status = 'completed'
          AND (COALESCE(p.allow_anon_aggregates, TRUE) = TRUE OR c.visibility = 'public')
        ORDER BY COALESCE(c.completed_at, c.created_at) DESC
        {limit_clause}
        "#
    )
}

fn buildCareerLogKey(
    account_id: &str,
    run_mode: &str,
    file_month: &str,
    run_id: &str,
    file_format: i32,
) -> Option<String> {
    (file_format == 1)
        .then(|| format!("u/{account_id}/runs/{run_mode}/{file_month}/{run_id}/log.json.zst"))
}

fn buildStatsFromCareers(
    speed: Option<i32>,
    stamina: Option<i32>,
    power: Option<i32>,
    guts: Option<i32>,
    wit: Option<i32>,
    extra: Option<&Value>,
) -> [i32; 5] {
    if let (Some(s), Some(st), Some(p), Some(g), Some(w)) = (speed, stamina, power, guts, wit) {
        return [s, st, p, g, w];
    }
    if let Some(extra_stats) = extra.and_then(|e| e.get("final_stats")) {
        return parseFinalStatsJson(extra_stats);
    }
    [
        speed.unwrap_or(0),
        stamina.unwrap_or(0),
        power.unwrap_or(0),
        guts.unwrap_or(0),
        wit.unwrap_or(0),
    ]
}

fn buildDeckFromCareers(
    card_ids: &[i32],
    limit_breaks: Option<&[i16]>,
    extra: Option<&Value>,
) -> Vec<DeckCardSlot> {
    if let Some(extra_deck) = extra.and_then(|e| e.get("deck")) {
        return parseDeckJson(extra_deck);
    }
    card_ids
        .iter()
        .enumerate()
        .filter(|&(_, &id)| id > 0)
        .map(|(idx, &card_id)| DeckCardSlot {
            card_id,
            limit_break: limit_breaks
                .and_then(|lbs| lbs.get(idx))
                .map(|&lb| i32::from(lb).clamp(0, 4))
                .unwrap_or(4),
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn buildSparksFromCareers(
    blue_type: Option<String>,
    blue_stars: i32,
    pink_type: Option<String>,
    pink_stars: i32,
    green_stars: i32,
    white_count: i32,
    sparks_3star: Option<i32>,
    extra: Option<&Value>,
) -> SparkSummary {
    if let Some(extra_sparks) = extra.and_then(|e| e.get("sparks")) {
        return parseSparksJson(extra_sparks, &Value::Null);
    }
    let computed_3star =
        i32::from(blue_stars == 3) + i32::from(pink_stars == 3) + i32::from(green_stars == 3);
    let total_3star_count = sparks_3star.unwrap_or(computed_3star);
    let white_3star_count = (total_3star_count - computed_3star).max(0);
    SparkSummary {
        blue_stat: blue_type,
        blue_stars,
        pink_type,
        pink_stars,
        green_stars,
        white_count,
        white_3star_count,
        skill_spark_ids: Vec::new(),
        total_3star_count,
    }
}

pub fn loadRunsFromPostgresAndR2WithTables(
    database_url: &str,
    r2: Option<&R2Client>,
    runs_bucket: &str,
    card_types: &HashMap<u32, u32>,
    limit: Option<i64>,
    max_turn_fetches: usize,
    use_new_tables: bool,
) -> Result<Vec<NormalizedTrainingRun>> {
    let mut client = Client::connect(database_url, NoTls)
        .context("connect PostgreSQL for training analytics")?;

    let limit_clause = limit
        .map(|n| format!("LIMIT {}", n.max(1)))
        .unwrap_or_default();

    let query = if use_new_tables {
        careersQuery(&limit_clause)
    } else {
        trainingRunsQuery(&limit_clause)
    };

    let table_name = if use_new_tables {
        "careers"
    } else {
        "training_runs"
    };
    let rows = client
        .query(&query, &[])
        .with_context(|| format!("query {table_name} for flywheel analytics"))?;

    info!(
        row_count = rows.len(),
        table = table_name,
        "loaded eligible runs from PostgreSQL"
    );

    struct PendingFetch {
        result_idx: usize,
        run_id: String,
        r2_log_key: Option<String>,
        r2_archived_key: Option<String>,
        r2_turns_prefix: Option<String>,
        r2_key: Option<String>,
        summary_json: Value,
    }

    let mut results = Vec::with_capacity(rows.len());
    let mut pending_fetches: Vec<PendingFetch> = Vec::new();

    if use_new_tables {
        for row in rows {
            let run_id: String = row.get(0);
            let account_id: String = row.get(1);
            let public_player_name: Option<String> = row.get(2);
            let share_id: Option<String> = row.get(3);
            let visibility: String = row.get(4);
            let card_id: i32 = row.get(5);
            let scenario_id: i32 = row.get(6);
            let region: String = row.get(7);
            let run_mode: String = row.get(8);
            let status: String = row.get(9);
            let has_turn_log: bool = row.get(10);
            let turn_count: i32 = row.get(11);
            let rank_score: i64 = row.get(12);
            let luck_score: Option<f64> = row.get(13);
            let speed: Option<i32> = row.get(14);
            let stamina: Option<i32> = row.get(15);
            let power: Option<i32> = row.get(16);
            let guts: Option<i32> = row.get(17);
            let wit: Option<i32> = row.get(18);
            let deck_card_ids: Vec<i32> = row.get(19);
            let deck_limit_breaks: Option<Vec<i16>> = row.get(20);
            let blue_type: Option<String> = row.get(21);
            let blue_stars: Option<i32> = row.get(22);
            let pink_type: Option<String> = row.get(23);
            let pink_stars: Option<i32> = row.get(24);
            let green_stars: Option<i32> = row.get(25);
            let white_count: Option<i32> = row.get(26);
            let sparks_3star: Option<i32> = row.get(27);
            let fans: i64 = row.get::<_, Option<i64>>(28).unwrap_or(0);
            let races_run: i32 = row.get::<_, Option<i32>>(29).unwrap_or(0);
            let unspent_sp: i32 = row.get::<_, Option<i32>>(30).unwrap_or(0);
            let extra: Option<Value> = row.get(31);
            let file_format: i32 = row.get(32);
            let file_month: String = row.get(33);
            let started_at: Option<DateTime<Utc>> = row.get(34);
            let completed_at: DateTime<Utc> = row.get(35);

            let deck =
                buildDeckFromCareers(&deck_card_ids, deck_limit_breaks.as_deref(), extra.as_ref());
            let stats = buildStatsFromCareers(speed, stamina, power, guts, wit, extra.as_ref());
            let sparks = buildSparksFromCareers(
                blue_type,
                blue_stars.unwrap_or(0),
                pink_type,
                pink_stars.unwrap_or(0),
                green_stars.unwrap_or(0),
                white_count.unwrap_or(0),
                sparks_3star,
                extra.as_ref(),
            );
            let r2_log_key =
                buildCareerLogKey(&account_id, &run_mode, &file_month, &run_id, file_format);

            let result_idx = results.len();
            if r2.is_some()
                && has_turn_log
                && run_mode == "manual"
                && r2_log_key.is_some()
                && pending_fetches.len() < max_turn_fetches
            {
                pending_fetches.push(PendingFetch {
                    result_idx,
                    run_id: run_id.clone(),
                    r2_log_key,
                    r2_archived_key: None,
                    r2_turns_prefix: None,
                    r2_key: None,
                    summary_json: Value::Null,
                });
            }

            results.push(NormalizedTrainingRun {
                run_id,
                account_hash: hashAccountId(&account_id),
                public_player_name,
                share_id,
                visibility,
                card_id,
                scenario_id,
                region,
                run_mode,
                status,
                has_turn_log,
                turn_count,
                rank_score,
                stats,
                unspent_sp,
                races_run,
                fans,
                deck,
                parents: Vec::new(),
                sparks,
                luck_score,
                started_at: started_at.map(|dt| dt.to_rfc3339()),
                completed_at: completed_at.to_rfc3339(),
                telemetry: None,
            });
        }
    } else {
        for row in rows {
            let run_id: String = row.get(0);
            let account_id: String = row.get(1);
            let public_player_name: Option<String> = row.get(2);
            let share_id: Option<String> = row.get(3);
            let visibility: String = row.get(4);
            let card_id: i32 = row.get(5);
            let scenario_id: i32 = row.get(6);
            let region: String = row.get(7);
            let run_mode: String = row.get(8);
            let status: String = row.get(9);
            let has_turn_log: bool = row.get(10);
            let turn_count: i32 = row.get(11);
            let rank_score: i64 = row.get(12);
            let luck_score: Option<f64> = row.get(13);
            let final_stats_json: Value = row.get(14);
            let deck_json: Value = row.get(15);
            let parents_json: Value = row.get(16);
            let sparks_json: Value = row.get(17);
            let summary_json: Value = row.get(18);
            let r2_key: Option<String> = row.get(19);
            let r2_turns_prefix: Option<String> = row.get(20);
            let r2_log_key: Option<String> = row.get(21);
            let r2_archived_key: Option<String> = row.get(22);
            let started_at: Option<DateTime<Utc>> = row.get(23);
            let completed_at: DateTime<Utc> = row.get(24);

            let mut deck = parseDeckJson(&deck_json);
            // Enrich LB metadata and slot positions immediately from summary_metrics.career_static
            enrichDeckFromStaticAndTurns(&mut deck, Some(&summary_json), &[]);
            let stats = parseFinalStatsJson(&final_stats_json);
            let parents = parseParentsJson(&parents_json);
            let sparks = parseSparksJson(&sparks_json, &summary_json);
            let unspent_sp = extractIntFromObjects(
                &[&summary_json, &final_stats_json],
                &["unspent_sp", "skill_points", "skill_point"],
            );
            let races_run = extractIntFromObjects(
                &[&summary_json, &final_stats_json],
                &["races_run", "total_races", "race_count"],
            );
            let fans =
                extractI64FromObjects(&[&summary_json, &final_stats_json], &["fans", "fan_count"]);

            let result_idx = results.len();
            if r2.is_some()
                && has_turn_log
                && run_mode == "manual"
                && pending_fetches.len() < max_turn_fetches
            {
                pending_fetches.push(PendingFetch {
                    result_idx,
                    run_id: run_id.clone(),
                    r2_log_key,
                    r2_archived_key,
                    r2_turns_prefix,
                    r2_key,
                    summary_json,
                });
            }

            results.push(NormalizedTrainingRun {
                run_id,
                account_hash: hashAccountId(&account_id),
                public_player_name,
                share_id,
                visibility,
                card_id,
                scenario_id,
                region,
                run_mode,
                status,
                has_turn_log,
                turn_count,
                rank_score,
                stats,
                unspent_sp,
                races_run,
                fans,
                deck,
                parents,
                sparks,
                luck_score,
                started_at: started_at.map(|dt| dt.to_rfc3339()),
                completed_at: completed_at.to_rfc3339(),
                telemetry: None,
            });
        }
    }

    // Group R2 turn fetches by archive key so every monthly .jsonl.gz is downloaded once with bounded RAM
    let mut fetched_turn_logs = 0usize;
    if let Some(r2_client) = r2 {
        pending_fetches.sort_by(|a, b| a.r2_archived_key.cmp(&b.r2_archived_key));
        let mut archive_cache = ArchiveCache::new();
        for pending in pending_fetches {
            match fetchTurnDocsFromR2(
                r2_client,
                runs_bucket,
                &mut archive_cache,
                &pending.run_id,
                pending.r2_log_key.as_deref(),
                pending.r2_archived_key.as_deref(),
                pending.r2_turns_prefix.as_deref(),
                pending.r2_key.as_deref(),
            ) {
                Ok(turn_docs) if !turn_docs.is_empty() => {
                    fetched_turn_logs += 1;
                    let run = &mut results[pending.result_idx];
                    let summary_ref =
                        (!pending.summary_json.is_null()).then_some(&pending.summary_json);
                    enrichDeckFromStaticAndTurns(&mut run.deck, summary_ref, &turn_docs);
                    let tel = parseTurnDocuments(&turn_docs, &run.deck, card_types);
                    if run.races_run == 0 {
                        run.races_run = tel.phases.iter().map(|p| p.races as i32).sum();
                    }
                    if run.fans == 0 {
                        if let Some(last) = tel.turns.last() {
                            run.fans = last.fans;
                        }
                    }
                    if run.unspent_sp == 0 {
                        if let Some(last) = tel.turns.last() {
                            run.unspent_sp = last.skill_points;
                        }
                    }
                    run.telemetry = Some(tel);
                }
                Ok(_) => {}
                Err(err) => {
                    warn!(run_id = %pending.run_id, %err, "failed to load R2 turn log; keeping run summary");
                }
            }
        }
    }

    info!(
        total_runs = results.len(),
        turn_logs_parsed = fetched_turn_logs,
        "finished loading training runs"
    );
    Ok(results)
}

#[allow(clippy::too_many_arguments)]
fn fetchTurnDocsFromR2(
    r2: &R2Client,
    runs_bucket: &str,
    archive_cache: &mut ArchiveCache,
    run_id: &str,
    r2_log_key: Option<&str>,
    r2_archived_key: Option<&str>,
    r2_turns_prefix: Option<&str>,
    r2_key: Option<&str>,
) -> Result<Vec<Value>> {
    // Path 0: single compacted log.json.zst / log.json.gz per manual run (1 R2 GET, no archive scan)
    if let Some(log_key) = r2_log_key {
        if let Some(bytes) = r2.getObjectFromBucket(runs_bucket, log_key)? {
            let raw = decompressPayloadBytes(&bytes)?;
            if let Ok(record) = serde_json::from_slice::<Value>(&raw) {
                let turns = extractTurnsFromArchivedRecord(&record);
                if !turns.is_empty() {
                    return Ok(turns);
                }
            }
        }
    }

    // Path 1: compacted monthly archive `u/{acct}/archive/manual/{YYYY-MM}.jsonl.gz`
    if let Some(archive_key) = r2_archived_key {
        if let Some(record) =
            archive_cache.getRunFromArchive(r2, runs_bucket, archive_key, run_id)?
        {
            return Ok(extractTurnsFromArchivedRecord(&record));
        }
    }

    // Path 2: per-turn folder `u/{acct}/runs/manual/{YYYY-MM}/{run_id}/turns/*.json.{zst,gz}`
    if let Some(turns_prefix) = r2_turns_prefix {
        let normalized = if turns_prefix.ends_with('/') {
            turns_prefix.to_string()
        } else {
            format!("{turns_prefix}/")
        };
        let mut keys: Vec<String> = r2
            .listKeysInBucket(runs_bucket, &normalized)?
            .into_iter()
            .filter(|k| k.ends_with(".json.zst") || k.ends_with(".json.gz") || k.ends_with(".json"))
            .collect();
        keys.sort();

        let mut docs = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(bytes) = r2.getObjectFromBucket(runs_bucket, &key)? {
                let raw = decompressPayloadBytes(&bytes)?;
                if let Ok(doc) = serde_json::from_slice::<Value>(&raw) {
                    docs.push(doc);
                }
            }
        }
        if !docs.is_empty() {
            return Ok(docs);
        }
    }

    // Path 3: monolithic run JSON `run.json.gz` or `log.json.zst` (independent careers)
    if let Some(meta_key) = r2_key {
        if let Some(bytes) = r2.getObjectFromBucket(runs_bucket, meta_key)? {
            let raw = decompressPayloadBytes(&bytes)?;
            if let Ok(doc) = serde_json::from_slice::<Value>(&raw) {
                return Ok(extractTurnsFromArchivedRecord(&doc));
            }
        }
    }

    Ok(Vec::new())
}

/// Loads training runs from a local directory mirror of R2 objects (`log.json.zst` / `run.json[.gz|.zst]`
/// + sibling `turns/*.json[.gz|.zst]` and/or `*.jsonl[.gz|.zst]` archives).
///
/// Enables 100% deterministic offline & integration testing.
pub fn loadRunsFromLocalDir(
    root: &Path,
    card_types: &HashMap<u32, u32>,
) -> Result<Vec<NormalizedTrainingRun>> {
    let mut results = Vec::new();
    collectLocalRunsRecursive(root, card_types, &mut results)?;
    Ok(results)
}

const LOCAL_RUN_FILE_PRIORITY: [&str; 6] = [
    "log.json.zst",
    "log.json.gz",
    "log.json",
    "run.json.zst",
    "run.json.gz",
    "run.json",
];

fn collectLocalRunsRecursive(
    dir: &Path,
    card_types: &HashMap<u32, u32>,
    out: &mut Vec<NormalizedTrainingRun>,
) -> Result<()> {
    if !dir.is_dir() {
        return Ok(());
    }
    let mut entries: Vec<_> = fs::read_dir(dir)?.filter_map(|e| e.ok()).collect();
    entries.sort_by_key(|e| e.file_name());

    let mut primary_run_file: Option<std::path::PathBuf> = None;
    let mut primary_priority = usize::MAX;

    for entry in &entries {
        let path = entry.path();
        if path.is_dir() {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        if let Some(priority) = LOCAL_RUN_FILE_PRIORITY
            .iter()
            .position(|&cand| cand == name)
        {
            if priority < primary_priority {
                primary_priority = priority;
                primary_run_file = Some(path);
            }
        }
    }

    if let Some(run_path) = primary_run_file {
        let doc = readJsonFileMaybeCompressed(&run_path)?;
        let mut turn_docs = extractTurnsFromArchivedRecord(&doc);
        if turn_docs.is_empty() {
            let turns_dir = dir.join("turns");
            if turns_dir.is_dir() {
                let mut turn_files: Vec<_> = fs::read_dir(&turns_dir)?
                    .filter_map(|e| e.ok())
                    .map(|e| e.path())
                    .filter(|p| {
                        p.file_name().and_then(|s| s.to_str()).is_some_and(|n| {
                            n.ends_with(".json")
                                || n.ends_with(".json.gz")
                                || n.ends_with(".json.zst")
                        })
                    })
                    .collect();
                turn_files.sort();
                for tf in turn_files {
                    if let Ok(turn_doc) = readJsonFileMaybeCompressed(&tf) {
                        turn_docs.push(turn_doc);
                    }
                }
            }
        }
        let meta = extractMetaFromLogDocument(&doc);
        if let Some(run) = normalizeRunFromJsonDocument(meta.as_ref(), &turn_docs, card_types) {
            out.push(run);
        }
    }

    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().and_then(|s| s.to_str()) == Some("turns") {
                continue;
            }
            collectLocalRunsRecursive(&path, card_types, out)?;
            continue;
        }
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();

        if name.ends_with(".jsonl") || name.ends_with(".jsonl.gz") || name.ends_with(".jsonl.zst") {
            let bytes = fs::read(&path)?;
            let raw = decompressBytesWithLimit(&bytes, MAX_ARCHIVE_BYTES)?;
            let text = String::from_utf8(raw)?;
            for line in text.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(rec) = serde_json::from_str::<Value>(trimmed) {
                    let meta = extractMetaFromLogDocument(&rec);
                    let turn_docs = extractTurnsFromArchivedRecord(&rec);
                    if let Some(run) =
                        normalizeRunFromJsonDocument(meta.as_ref(), &turn_docs, card_types)
                    {
                        out.push(run);
                    }
                }
            }
        }
    }

    Ok(())
}

fn readJsonFileMaybeCompressed(path: &Path) -> Result<Value> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let raw =
        decompressPayloadBytes(&bytes).with_context(|| format!("decompress {}", path.display()))?;
    serde_json::from_slice(&raw).with_context(|| format!("parse JSON {}", path.display()))
}

fn extractMetaFromLogDocument(doc: &Value) -> Cow<'_, Value> {
    if let Some(run) = doc.get("run").filter(|v| v.is_object()) {
        let fallback_keys = [
            "run_id",
            "account_id",
            "region",
            "scenario_id",
            "run_mode",
            "turn_count",
        ];
        if let Some(run_obj) = run.as_object() {
            let needs_fallback = fallback_keys
                .iter()
                .any(|k| !run_obj.contains_key(*k) && doc.get(*k).is_some());
            if !needs_fallback {
                return Cow::Borrowed(run);
            }
            let mut merged = run_obj.clone();
            for key in fallback_keys {
                if !merged.contains_key(key) {
                    if let Some(val) = doc.get(key) {
                        merged.insert(key.to_string(), val.clone());
                    }
                }
            }
            return Cow::Owned(Value::Object(merged));
        }
    }
    if let Some(run) = doc
        .get("payload")
        .and_then(|p| p.get("run"))
        .filter(|v| v.is_object())
    {
        return Cow::Borrowed(run);
    }
    Cow::Borrowed(doc)
}

fn normalizeRunFromJsonDocument(
    meta: &Value,
    turn_docs: &[Value],
    card_types: &HashMap<u32, u32>,
) -> Option<NormalizedTrainingRun> {
    let run_id = meta.get("run_id").and_then(Value::as_str)?.to_string();
    let account_id = meta
        .get("account_id")
        .and_then(Value::as_str)
        .unwrap_or("anon");
    let card_id = meta.get("card_id").and_then(Value::as_i64).unwrap_or(0) as i32;
    let scenario_id = meta.get("scenario_id").and_then(Value::as_i64).unwrap_or(1) as i32;
    let region = meta
        .get("region")
        .and_then(Value::as_str)
        .unwrap_or("global")
        .to_string();
    let run_mode = meta
        .get("run_mode")
        .and_then(Value::as_str)
        .unwrap_or("manual")
        .to_string();
    let status = meta
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("completed")
        .to_string();
    let rank_score = meta.get("rank_score").and_then(Value::as_i64).unwrap_or(0);
    let luck_score = meta.get("luck_score").and_then(Value::as_f64);
    let summary = meta.get("summary_metrics").cloned().unwrap_or(Value::Null);
    let mut deck = meta.get("deck").map(parseDeckJson).unwrap_or_default();
    enrichDeckFromStaticAndTurns(&mut deck, Some(&summary), turn_docs);
    let stats = meta
        .get("final_stats")
        .map(parseFinalStatsJson)
        .unwrap_or_default();
    let parents = meta
        .get("parents")
        .map(parseParentsJson)
        .unwrap_or_default();
    let sparks_val = meta.get("sparks").cloned().unwrap_or(Value::Null);
    let sparks = parseSparksJson(&sparks_val, &summary);
    let telemetry =
        (!turn_docs.is_empty()).then(|| parseTurnDocuments(turn_docs, &deck, card_types));

    let unspent_sp = extractIntFromObjects(&[&summary, meta], &["unspent_sp", "skill_points"]).max(
        telemetry
            .as_ref()
            .and_then(|t| t.turns.last().map(|last| last.skill_points))
            .unwrap_or(0),
    );
    let races_run = extractIntFromObjects(&[&summary, meta], &["races_run", "total_races"]).max(
        telemetry
            .as_ref()
            .map(|t| t.phases.iter().map(|p| p.races as i32).sum())
            .unwrap_or(0),
    );
    let fans = extractI64FromObjects(&[&summary, meta], &["fans", "fan_count"]).max(
        telemetry
            .as_ref()
            .and_then(|t| t.turns.last().map(|last| last.fans))
            .unwrap_or(0),
    );
    let turn_count = meta
        .get("turn_count")
        .and_then(Value::as_i64)
        .map(|v| v as i32)
        .unwrap_or_else(|| telemetry.as_ref().map_or(0, |t| t.turns.len() as i32));

    Some(NormalizedTrainingRun {
        run_id,
        account_hash: hashAccountId(account_id),
        public_player_name: meta
            .get("player_name")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        share_id: meta
            .get("share_id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        visibility: meta
            .get("visibility")
            .and_then(Value::as_str)
            .unwrap_or("public")
            .to_string(),
        card_id,
        scenario_id,
        region,
        run_mode,
        status,
        has_turn_log: !turn_docs.is_empty(),
        turn_count,
        rank_score,
        stats,
        unspent_sp,
        races_run,
        fans,
        deck,
        parents,
        sparks,
        luck_score,
        started_at: meta
            .get("started_at")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        completed_at: meta
            .get("completed_at")
            .and_then(Value::as_str)
            .unwrap_or("2026-12-05T00:00:00Z")
            .to_string(),
        telemetry,
    })
}

fn extractTurnsFromArchivedRecord(record: &Value) -> Vec<Value> {
    if let Some(arr) = record
        .get("payload")
        .and_then(|p| p.get("turns"))
        .and_then(Value::as_array)
    {
        return arr.clone();
    }
    if let Some(arr) = record.get("turns").and_then(Value::as_array) {
        return arr.clone();
    }
    if let Some(arr) = record.get("turn_log").and_then(|tl| {
        tl.as_array()
            .or_else(|| tl.get("turns").and_then(Value::as_array))
    }) {
        return arr.clone();
    }
    Vec::new()
}

fn extractSupportCardArray(container: &Value) -> Option<&Vec<Value>> {
    container
        .get("career_static")
        .and_then(|s| s.get("chara_info"))
        .and_then(|c| c.get("support_card_array"))
        .and_then(Value::as_array)
        .or_else(|| {
            container
                .get("home")
                .and_then(|h| {
                    h.get("single_mode_load_common")
                        .unwrap_or(h)
                        .get("chara_info")
                })
                .and_then(|c| c.get("support_card_array"))
                .and_then(Value::as_array)
        })
        .or_else(|| {
            container
                .get("chara_info")
                .and_then(|c| c.get("support_card_array"))
                .and_then(Value::as_array)
        })
}

fn collectPositionedCards(arr: &[Value], out: &mut Vec<(i32, i32, i32)>) {
    for item in arr {
        let id = item
            .get("support_card_id")
            .or_else(|| item.get("card_id"))
            .and_then(Value::as_i64)
            .unwrap_or(0) as i32;
        let lb = item
            .get("limit_break_count")
            .or_else(|| item.get("limit_break"))
            .and_then(Value::as_i64)
            .map(|v| (v as i32).clamp(0, 4));
        let pos = item
            .get("position")
            .or_else(|| item.get("slot"))
            .and_then(Value::as_i64)
            .unwrap_or(i64::from(i32::MAX)) as i32;
        if id > 0 {
            if let Some(limit_break) = lb {
                out.push((pos, id, limit_break));
            }
        }
    }
}

pub fn enrichDeckFromStaticAndTurns(
    deck: &mut Vec<DeckCardSlot>,
    summary: Option<&Value>,
    turn_docs: &[Value],
) {
    let mut positioned: Vec<(i32, i32, i32)> = Vec::new();

    if let Some(sum) = summary {
        if let Some(arr) = extractSupportCardArray(sum) {
            collectPositionedCards(arr, &mut positioned);
        }
    }
    if positioned.is_empty() {
        for doc in turn_docs {
            let payload = doc.get("payload").unwrap_or(doc);
            if let Some(arr) = extractSupportCardArray(payload) {
                collectPositionedCards(arr, &mut positioned);
                if !positioned.is_empty() {
                    break;
                }
            }
            if let Some(arr) = payload.get("deck").and_then(Value::as_array) {
                collectPositionedCards(arr, &mut positioned);
                if !positioned.is_empty() {
                    break;
                }
            }
        }
    }

    if positioned.is_empty() {
        return;
    }

    // If full 6-slot support_card_array with positions is available, preserve exact position order (1..6)
    // so target_id/training_partner_array slot references line up accurately.
    positioned.sort_by_key(|&(pos, id, _)| (pos, id));
    if deck.is_empty() || positioned.len() == deck.len() {
        *deck = positioned
            .into_iter()
            .map(|(_, card_id, limit_break)| DeckCardSlot {
                card_id,
                limit_break,
            })
            .collect();
        return;
    }

    let lbs: HashMap<i32, i32> = positioned.into_iter().map(|(_, id, lb)| (id, lb)).collect();
    for slot in deck.iter_mut() {
        if let Some(&lb) = lbs.get(&slot.card_id) {
            slot.limit_break = lb;
        }
    }
}

pub fn parseDeckJson(val: &Value) -> Vec<DeckCardSlot> {
    let Some(arr) = val.as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            if let Some(id) = item.as_i64() {
                return (id > 0).then_some(DeckCardSlot {
                    card_id: id as i32,
                    limit_break: 4,
                });
            }
            let obj = item.as_object()?;
            let id = obj
                .get("support_card_id")
                .or_else(|| obj.get("card_id"))
                .or_else(|| obj.get("id"))
                .and_then(Value::as_i64)? as i32;
            let lb = obj
                .get("limit_break")
                .or_else(|| obj.get("limit_break_count"))
                .or_else(|| obj.get("lb"))
                .and_then(Value::as_i64)
                .unwrap_or(4) as i32;
            (id > 0).then_some(DeckCardSlot {
                card_id: id,
                limit_break: lb.clamp(0, 4),
            })
        })
        .collect()
}

pub fn parseFinalStatsJson(val: &Value) -> [i32; 5] {
    if let Some(arr) = val.as_array() {
        return [
            arr.first().and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(1).and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(2).and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(3).and_then(Value::as_i64).unwrap_or(0) as i32,
            arr.get(4).and_then(Value::as_i64).unwrap_or(0) as i32,
        ];
    }
    [
        val.get("speed").and_then(Value::as_i64).unwrap_or(0) as i32,
        val.get("stamina").and_then(Value::as_i64).unwrap_or(0) as i32,
        val.get("power").and_then(Value::as_i64).unwrap_or(0) as i32,
        val.get("guts").and_then(Value::as_i64).unwrap_or(0) as i32,
        val.get("wit")
            .or_else(|| val.get("wiz"))
            .and_then(Value::as_i64)
            .unwrap_or(0) as i32,
    ]
}

pub fn parseParentsJson(val: &Value) -> Vec<ParentRecord> {
    let Some(arr) = val.as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            let obj = item.as_object()?;
            let card_id = obj
                .get("card_id")
                .or_else(|| obj.get("chara_id"))
                .and_then(Value::as_i64)
                .unwrap_or(0) as i32;
            let trained_chara_id = obj.get("trained_chara_id").and_then(Value::as_i64);
            let is_borrowed = obj
                .get("is_borrowed")
                .or_else(|| obj.get("borrowed"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let lender_account_id = obj
                .get("lender_account_id")
                .or_else(|| obj.get("owner_account_id"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let lender_name = obj
                .get("lender_name")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let factor_ids = obj
                .get("factor_ids")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_i64().map(|n| n as i32))
                        .collect()
                })
                .unwrap_or_default();
            Some(ParentRecord {
                trained_chara_id,
                card_id,
                lender_account_id,
                lender_name,
                is_borrowed,
                rank_score: obj.get("rank_score").and_then(Value::as_i64),
                blue_stars: obj.get("blue_stars").and_then(Value::as_i64).unwrap_or(0) as i32,
                pink_stars: obj.get("pink_stars").and_then(Value::as_i64).unwrap_or(0) as i32,
                green_stars: obj.get("green_stars").and_then(Value::as_i64).unwrap_or(0) as i32,
                white_count: obj.get("white_count").and_then(Value::as_i64).unwrap_or(0) as i32,
                factor_ids,
            })
        })
        .collect()
}

pub fn parseSparksJson(sparks: &Value, summary: &Value) -> SparkSummary {
    let blue_stars = sparks
        .get("blue_stars")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let pink_stars = sparks
        .get("pink_stars")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let green_stars = sparks
        .get("green_stars")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let white_count = sparks
        .get("white_count")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let white_3star_count = sparks
        .get("white_3star_count")
        .and_then(Value::as_i64)
        .unwrap_or(0) as i32;
    let skill_spark_ids = sparks
        .get("skill_spark_ids")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_i64().map(|n| n as i32))
                .collect()
        })
        .unwrap_or_default();
    let explicit_3star = sparks
        .get("total_3star_count")
        .or_else(|| summary.get("sparks_3star_count"))
        .and_then(Value::as_i64)
        .map(|v| v as i32);
    let computed_3star = i32::from(blue_stars == 3)
        + i32::from(pink_stars == 3)
        + i32::from(green_stars == 3)
        + white_3star_count;

    SparkSummary {
        blue_stat: sparks
            .get("blue_stat")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        blue_stars,
        pink_type: sparks
            .get("pink_type")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        pink_stars,
        green_stars,
        white_count,
        white_3star_count,
        skill_spark_ids,
        total_3star_count: explicit_3star.unwrap_or(computed_3star),
    }
}

fn extractIntFromObjects(objects: &[&Value], keys: &[&str]) -> i32 {
    for obj in objects {
        for key in keys {
            if let Some(v) = obj.get(*key).and_then(Value::as_i64) {
                return v as i32;
            }
        }
    }
    0
}

fn extractI64FromObjects(objects: &[&Value], keys: &[&str]) -> i64 {
    for obj in objects {
        for key in keys {
            if let Some(v) = obj.get(*key).and_then(Value::as_i64) {
                return v;
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn loadsGroupAndFriendCardTypesAccuratelyFromCardsJson() {
        let map = loadSupportCardTypeMap().unwrap();
        assert_eq!(map.get(&10021), Some(&5)); // Tazuna (Friend)
        assert_eq!(map.get(&30067), Some(&6)); // Throne (Group)
        assert_eq!(map.get(&30028), Some(&0)); // Kitasan Black (Speed)
    }

    #[test]
    fn enrichesLimitBreaksAndSlotOrderFromSummaryMetricsCareerStatic() {
        let mut deck = parseDeckJson(&json!([30010, 30005]));
        // Bare integer deck defaults to LB4 before enrichment
        assert_eq!(deck[0].limit_break, 4);

        let summary = json!({
            "turns": 72,
            "career_static": {
                "schema": "cygames.single_mode.static.v1",
                "chara_info": {
                    "support_card_array": [
                        { "position": 2, "support_card_id": 30010, "limit_break_count": 1 },
                        { "position": 1, "support_card_id": 30005, "limit_break_count": 3 }
                    ]
                }
            }
        });
        enrichDeckFromStaticAndTurns(&mut deck, Some(&summary), &[]);
        assert_eq!(deck.len(), 2);
        // Reordered by position (1 then 2) with exact LB counts
        assert_eq!(deck[0].card_id, 30005);
        assert_eq!(deck[0].limit_break, 3);
        assert_eq!(deck[1].card_id, 30010);
        assert_eq!(deck[1].limit_break, 1);
    }

    fn zstdCompressBytes(raw: &[u8]) -> Vec<u8> {
        zstd::stream::encode_all(raw, 3).unwrap()
    }

    fn gzipCompressBytes(raw: &[u8]) -> Vec<u8> {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(raw).unwrap();
        enc.finish().unwrap()
    }

    fn sampleV3CareerLogJson(run_id: &str, run_mode: &str, with_turns: bool) -> Value {
        let turns = if with_turns {
            json!([
                { "turn": 1, "stats": [100, 100, 100, 100, 100], "energy": 100, "max_energy": 100, "mood": 3, "fans": 500 },
                { "turn": 2, "stats": [130, 100, 110, 100, 100], "energy": 80, "max_energy": 100, "mood": 4, "fans": 1200 }
            ])
        } else {
            json!([])
        };
        let turn_count = turns.as_array().map_or(0, Vec::len);
        json!({
            "v": 3,
            "run_id": run_id,
            "account_id": "123456789",
            "region": "global",
            "scenario_id": 5,
            "run_mode": run_mode,
            "turn_count": turn_count,
            "turns": turns,
            "run": {
                "run_id": run_id,
                "account_id": "123456789",
                "card_id": 100601,
                "scenario_id": 5,
                "region": "global",
                "run_mode": run_mode,
                "status": "completed",
                "rank_score": 21500,
                "final_stats": { "speed": 1220, "stamina": 780, "power": 1040, "guts": 540, "wiz": 910 },
                "deck": [30028, 30037],
                "sparks": { "blue_stars": 3, "pink_stars": 2, "green_stars": 2, "white_count": 5, "white_3star_count": 1 },
                "summary_metrics": { "races_run": 15, "fans": 290000, "unspent_sp": 1650 },
                "completed_at": "2026-12-05T12:00:00Z"
            }
        })
    }

    fn spawnMockR2Server(
        objects: HashMap<String, Vec<u8>>,
        expected_requests: usize,
    ) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for _ in 0..expected_requests {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                }
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .split('?')
                    .next()
                    .unwrap_or("/");
                if let Some(body) = objects.get(path) {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(header.as_bytes()).unwrap();
                    stream.write_all(body).unwrap();
                } else {
                    let resp =
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    stream.write_all(resp.as_bytes()).unwrap();
                }
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[test]
    fn decompressesZstdGzipAndRawPayloadsByMagicBytes() {
        let payload = br#"{"v":3,"turns":[{"turn":1}]}"#;
        let zst = zstdCompressBytes(payload);
        assert!(zst.starts_with(&ZSTD_MAGIC));
        assert_eq!(decompressPayloadBytes(&zst).unwrap(), payload);

        let gz = gzipCompressBytes(payload);
        assert!(gz.starts_with(&GZIP_MAGIC));
        assert_eq!(decompressPayloadBytes(&gz).unwrap(), payload);

        assert_eq!(decompressPayloadBytes(payload).unwrap(), payload);
    }

    #[test]
    fn rejectsDecompressionBombsOverSizeLimit() {
        let small_limit = 64;
        let oversized = vec![b'a'; small_limit + 1];

        let zst_err = decompressBytesWithLimit(&zstdCompressBytes(&oversized), small_limit)
            .unwrap_err()
            .to_string();
        assert!(zst_err.contains("exceeds 64 byte limit"));

        let gz_err = decompressBytesWithLimit(&gzipCompressBytes(&oversized), small_limit)
            .unwrap_err()
            .to_string();
        assert!(gz_err.contains("exceeds 64 byte limit"));

        let raw_err = decompressBytesWithLimit(&oversized, small_limit)
            .unwrap_err()
            .to_string();
        assert!(raw_err.contains("exceeds 64 byte limit"));

        let bomb_zst = zstdCompressBytes(&vec![b' '; MAX_RECORDING_BYTES + 1]);
        let max_err = decompressPayloadBytes(&bomb_zst).unwrap_err().to_string();
        assert!(max_err.contains("byte limit"));
    }

    #[test]
    fn fetchTurnDocsFromR2HandlesZstdGzipAndRawOnLogKeyAndR2Key() {
        let v3_zst_doc = sampleV3CareerLogJson("run-r2-zst", "manual", true);
        let v2_gz_doc = json!({
            "v": 2,
            "run_id": "run-r2-gz",
            "turns": [{ "turn": 5 }, { "turn": 6 }]
        });
        let raw_doc = json!({
            "v": 2,
            "run_id": "run-r2-raw",
            "turns": [{ "turn": 9 }]
        });
        let v3_ind_doc = sampleV3CareerLogJson("run-r2-ind", "independent", false);

        let mut objects = HashMap::new();
        objects.insert(
            "/umamoe-runs/u/1/runs/manual/2026-12/run-r2-zst/log.json.zst".to_string(),
            zstdCompressBytes(&serde_json::to_vec(&v3_zst_doc).unwrap()),
        );
        objects.insert(
            "/umamoe-runs/u/1/runs/manual/2026-12/run-r2-gz/log.json.gz".to_string(),
            gzipCompressBytes(&serde_json::to_vec(&v2_gz_doc).unwrap()),
        );
        objects.insert(
            "/umamoe-runs/u/1/runs/manual/2026-12/run-r2-raw/log.json".to_string(),
            serde_json::to_vec(&raw_doc).unwrap(),
        );
        objects.insert(
            "/umamoe-runs/u/1/runs/independent/2026-12/run-r2-ind/log.json.zst".to_string(),
            zstdCompressBytes(&serde_json::to_vec(&v3_ind_doc).unwrap()),
        );
        objects.insert(
            "/umamoe-runs/u/1/runs/manual/2026-12/run-r2-zst/r2-key.json.zst".to_string(),
            zstdCompressBytes(&serde_json::to_vec(&v3_zst_doc).unwrap()),
        );

        let (endpoint, handle) = spawnMockR2Server(objects, 5);
        let r2 = R2Client::new(crate::r2::R2Config {
            endpoint,
            host: "127.0.0.1".to_string(),
            access_key_id: "TESTKEY".to_string(),
            secret_access_key: "TESTSECRET".to_string(),
            bucket: "umamoe-data".to_string(),
            prefix: String::new(),
            base_path_prefix: String::new(),
        })
        .unwrap();
        let mut cache = ArchiveCache::new();

        let turns_zst = fetchTurnDocsFromR2(
            &r2,
            "umamoe-runs",
            &mut cache,
            "run-r2-zst",
            Some("u/1/runs/manual/2026-12/run-r2-zst/log.json.zst"),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(turns_zst.len(), 2);
        assert_eq!(turns_zst[0]["turn"], 1);

        let turns_gz = fetchTurnDocsFromR2(
            &r2,
            "umamoe-runs",
            &mut cache,
            "run-r2-gz",
            Some("u/1/runs/manual/2026-12/run-r2-gz/log.json.gz"),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(turns_gz.len(), 2);
        assert_eq!(turns_gz[0]["turn"], 5);

        let turns_raw = fetchTurnDocsFromR2(
            &r2,
            "umamoe-runs",
            &mut cache,
            "run-r2-raw",
            Some("u/1/runs/manual/2026-12/run-r2-raw/log.json"),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(turns_raw.len(), 1);
        assert_eq!(turns_raw[0]["turn"], 9);

        let turns_ind_r2_key = fetchTurnDocsFromR2(
            &r2,
            "umamoe-runs",
            &mut cache,
            "run-r2-ind",
            None,
            None,
            None,
            Some("u/1/runs/independent/2026-12/run-r2-ind/log.json.zst"),
        )
        .unwrap();
        assert!(turns_ind_r2_key.is_empty());

        let turns_manual_r2_key = fetchTurnDocsFromR2(
            &r2,
            "umamoe-runs",
            &mut cache,
            "run-r2-zst",
            None,
            None,
            None,
            Some("u/1/runs/manual/2026-12/run-r2-zst/r2-key.json.zst"),
        )
        .unwrap();
        assert_eq!(turns_manual_r2_key.len(), 2);

        handle.join().unwrap();
    }

    #[test]
    fn loadRunsFromLocalDirImportsLogJsonZstV3AndJsonlZstWithoutDuplication() {
        use std::time::{SystemTime, UNIX_EPOCH};

        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let temp_root = std::env::temp_dir().join(format!("umamoe-source-zst-{nonce}"));
        let manual_dir = temp_root.join("u/123456789/runs/manual/2026-12/run-local-zst");
        let ind_dir = temp_root.join("u/123456789/runs/independent/2026-12/run-local-ind");
        let turns_zst_dir = temp_root.join("u/123456789/runs/manual/2026-12/run-turns-zst");
        let arch_dir = temp_root.join("u/123456789/archive/manual");
        fs::create_dir_all(&manual_dir).unwrap();
        fs::create_dir_all(&ind_dir).unwrap();
        fs::create_dir_all(turns_zst_dir.join("turns")).unwrap();
        fs::create_dir_all(&arch_dir).unwrap();

        let manual_v3 = sampleV3CareerLogJson("run-local-zst", "manual", true);
        fs::write(
            manual_dir.join("log.json.zst"),
            zstdCompressBytes(&serde_json::to_vec(&manual_v3).unwrap()),
        )
        .unwrap();
        fs::write(
            manual_dir.join("run.json.gz"),
            gzipCompressBytes(&serde_json::to_vec(&manual_v3["run"]).unwrap()),
        )
        .unwrap();

        let ind_v3 = sampleV3CareerLogJson("run-local-ind", "independent", false);
        fs::write(
            ind_dir.join("log.json.zst"),
            zstdCompressBytes(&serde_json::to_vec(&ind_v3).unwrap()),
        )
        .unwrap();

        let mut split_run = manual_v3["run"].clone();
        split_run["run_id"] = json!("run-turns-zst");
        fs::write(
            turns_zst_dir.join("run.json.zst"),
            zstdCompressBytes(&serde_json::to_vec(&split_run).unwrap()),
        )
        .unwrap();
        fs::write(
            turns_zst_dir.join("turns/001.json.zst"),
            zstdCompressBytes(
                &serde_json::to_vec(&json!({ "turn": 1, "stats": [100, 100, 100, 100, 100], "energy": 100, "max_energy": 100, "mood": 3, "fans": 1 })).unwrap(),
            ),
        )
        .unwrap();

        let jsonl_v3 = sampleV3CareerLogJson("run-jsonl-zst", "manual", true);
        let jsonl_line = format!("{jsonl_v3}\n");
        fs::write(
            arch_dir.join("2026-12.jsonl.zst"),
            zstdCompressBytes(jsonl_line.as_bytes()),
        )
        .unwrap();

        let card_types = loadSupportCardTypeMap().unwrap();
        let runs = loadRunsFromLocalDir(&temp_root, &card_types).unwrap();
        assert_eq!(runs.len(), 4);

        let manual = runs.iter().find(|r| r.run_id == "run-local-zst").unwrap();
        assert_eq!(manual.rank_score, 21500);
        assert!(manual.has_turn_log);
        assert_eq!(manual.telemetry.as_ref().unwrap().turns.len(), 2);

        let ind = runs.iter().find(|r| r.run_id == "run-local-ind").unwrap();
        assert_eq!(ind.run_mode, "independent");
        assert!(!ind.has_turn_log);
        assert_eq!(ind.rank_score, 21500);

        let split = runs.iter().find(|r| r.run_id == "run-turns-zst").unwrap();
        assert!(split.has_turn_log);
        assert_eq!(split.telemetry.as_ref().unwrap().turns.len(), 1);

        let jsonl_run = runs.iter().find(|r| r.run_id == "run-jsonl-zst").unwrap();
        assert!(jsonl_run.has_turn_log);
        assert_eq!(jsonl_run.telemetry.as_ref().unwrap().turns.len(), 2);

        let _ = fs::remove_dir_all(&temp_root);
    }

    #[test]
    fn buildsCareerLogKeyDeckSparksAndStatsFromCareersColumns() {
        assert_eq!(
            buildCareerLogKey("12345", "manual", "2026-12", "run-1", 1).as_deref(),
            Some("u/12345/runs/manual/2026-12/run-1/log.json.zst")
        );
        assert_eq!(
            buildCareerLogKey("12345", "manual", "2026-12", "run-1", 0),
            None
        );

        let deck = buildDeckFromCareers(&[30028, 30037], Some(&[3, 1]), None);
        assert_eq!(deck.len(), 2);
        assert_eq!(deck[0].card_id, 30028);
        assert_eq!(deck[0].limit_break, 3);
        assert_eq!(deck[1].card_id, 30037);
        assert_eq!(deck[1].limit_break, 1);

        let deck_default_lb = buildDeckFromCareers(&[30028], None, None);
        assert_eq!(deck_default_lb[0].limit_break, 4);

        let extra_deck = json!({
            "deck": [{ "support_card_id": 30010, "limit_break": 2 }]
        });
        let deck_from_extra = buildDeckFromCareers(&[], None, Some(&extra_deck));
        assert_eq!(deck_from_extra.len(), 1);
        assert_eq!(deck_from_extra[0].card_id, 30010);
        assert_eq!(deck_from_extra[0].limit_break, 2);

        let sparks = buildSparksFromCareers(
            Some("speed".to_string()),
            3,
            Some("mile".to_string()),
            2,
            2,
            5,
            Some(2),
            None,
        );
        assert_eq!(sparks.blue_stat.as_deref(), Some("speed"));
        assert_eq!(sparks.blue_stars, 3);
        assert_eq!(sparks.pink_type.as_deref(), Some("mile"));
        assert_eq!(sparks.pink_stars, 2);
        assert_eq!(sparks.white_3star_count, 1);
        assert_eq!(sparks.total_3star_count, 2);

        assert_eq!(
            buildStatsFromCareers(
                Some(1200),
                Some(800),
                Some(1000),
                Some(500),
                Some(900),
                None
            ),
            [1200, 800, 1000, 500, 900]
        );
        let extra_stats = json!({
            "final_stats": { "speed": 1100, "stamina": 700, "power": 950, "guts": 450, "wiz": 850 }
        });
        assert_eq!(
            buildStatsFromCareers(None, None, None, None, None, Some(&extra_stats)),
            [1100, 700, 950, 450, 850]
        );
    }

    #[test]
    fn careerPostgresQueryTargetsCareersTableAndColumns() {
        let legacy = trainingRunsQuery("LIMIT 10");
        assert!(legacy.contains("FROM training_runs tr"));
        assert!(legacy.contains("LIMIT 10"));

        let careers = careersQuery("LIMIT 10");
        assert!(careers.contains("FROM careers c"));
        assert!(!careers.contains("training_runs"));
        assert!(careers.contains("c.deck_card_ids"));
        assert!(careers.contains("c.deck_limit_breaks"));
        assert!(careers.contains("c.file_format::int"));
        assert!(careers.contains("c.file_month"));
        assert!(careers.contains("COALESCE(c.rank_score, 0)::bigint"));
        assert!(careers.contains("c.turn_count::int"));
        assert!(careers.contains("LIMIT 10"));
    }
}
