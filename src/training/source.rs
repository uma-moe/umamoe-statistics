use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use postgres::{Client, NoTls};
use serde_json::Value;
use sha2::{Digest, Sha256};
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
            if let Some(gz) = r2.getObjectFromBucket(bucket, archive_key)? {
                let raw = gunzipBytes(&gz)?;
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
    let mut client = Client::connect(database_url, NoTls)
        .context("connect PostgreSQL for training analytics")?;

    let limit_clause = limit
        .map(|n| format!("LIMIT {}", n.max(1)))
        .unwrap_or_default();

    let query = format!(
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
    );

    let rows = client
        .query(&query, &[])
        .context("query training_runs for flywheel analytics")?;

    info!(
        row_count = rows.len(),
        "loaded eligible training_runs from PostgreSQL"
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
                    enrichDeckFromStaticAndTurns(
                        &mut run.deck,
                        Some(&pending.summary_json),
                        &turn_docs,
                    );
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
    // Path 0: single compacted log.json.gz per manual run (1 R2 GET, no archive scan)
    if let Some(log_key) = r2_log_key {
        if let Some(gz) = r2.getObjectFromBucket(runs_bucket, log_key)? {
            let raw = gunzipBytes(&gz)?;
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

    // Path 2: per-turn folder `u/{acct}/runs/manual/{YYYY-MM}/{run_id}/turns/*.json.gz`
    if let Some(turns_prefix) = r2_turns_prefix {
        let normalized = if turns_prefix.ends_with('/') {
            turns_prefix.to_string()
        } else {
            format!("{turns_prefix}/")
        };
        let mut keys: Vec<String> = r2
            .listKeysInBucket(runs_bucket, &normalized)?
            .into_iter()
            .filter(|k| k.ends_with(".json.gz") || k.ends_with(".json"))
            .collect();
        keys.sort();

        let mut docs = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(bytes) = r2.getObjectFromBucket(runs_bucket, &key)? {
                let raw = if key.ends_with(".gz") {
                    gunzipBytes(&bytes)?
                } else {
                    bytes
                };
                if let Ok(doc) = serde_json::from_slice::<Value>(&raw) {
                    docs.push(doc);
                }
            }
        }
        if !docs.is_empty() {
            return Ok(docs);
        }
    }

    // Path 3: monolithic run JSON `run.json.gz`
    if let Some(meta_key) = r2_key {
        if let Some(bytes) = r2.getObjectFromBucket(runs_bucket, meta_key)? {
            let raw = if meta_key.ends_with(".gz") {
                gunzipBytes(&bytes)?
            } else {
                bytes
            };
            if let Ok(doc) = serde_json::from_slice::<Value>(&raw) {
                return Ok(extractTurnsFromArchivedRecord(&doc));
            }
        }
    }

    Ok(Vec::new())
}

/// Loads training runs from a local directory mirror of R2 objects (`run.json[.gz]` + sibling `turns/*.json[.gz]`
/// and/or `*.jsonl[.gz]` archives). Enables 100% deterministic offline & integration testing.
pub fn loadRunsFromLocalDir(
    root: &Path,
    card_types: &HashMap<u32, u32>,
) -> Result<Vec<NormalizedTrainingRun>> {
    let mut results = Vec::new();
    collectLocalRunsRecursive(root, card_types, &mut results)?;
    Ok(results)
}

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

        if name == "run.json" || name == "run.json.gz" {
            let meta = readJsonFileMaybeGz(&path)?;
            let turns_dir = dir.join("turns");
            let mut turn_docs = Vec::new();
            if turns_dir.is_dir() {
                let mut turn_files: Vec<_> = fs::read_dir(&turns_dir)?
                    .filter_map(|e| e.ok())
                    .map(|e| e.path())
                    .filter(|p| {
                        p.file_name()
                            .and_then(|s| s.to_str())
                            .is_some_and(|n| n.ends_with(".json") || n.ends_with(".json.gz"))
                    })
                    .collect();
                turn_files.sort();
                for tf in turn_files {
                    if let Ok(doc) = readJsonFileMaybeGz(&tf) {
                        turn_docs.push(doc);
                    }
                }
            }
            if turn_docs.is_empty() {
                turn_docs = extractTurnsFromArchivedRecord(&meta);
            }
            if let Some(run) = normalizeRunFromJsonDocument(&meta, &turn_docs, card_types) {
                out.push(run);
            }
        } else if name.ends_with(".jsonl") || name.ends_with(".jsonl.gz") {
            let bytes = fs::read(&path)?;
            let raw = if name.ends_with(".gz") {
                gunzipBytes(&bytes)?
            } else {
                bytes
            };
            let text = String::from_utf8(raw)?;
            for line in text.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(rec) = serde_json::from_str::<Value>(trimmed) {
                    let meta = rec
                        .get("payload")
                        .and_then(|p| p.get("run"))
                        .unwrap_or(&rec);
                    let turn_docs = extractTurnsFromArchivedRecord(&rec);
                    if let Some(run) = normalizeRunFromJsonDocument(meta, &turn_docs, card_types) {
                        out.push(run);
                    }
                }
            }
        }
    }

    Ok(())
}

fn readJsonFileMaybeGz(path: &Path) -> Result<Value> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let raw = if path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("gz"))
    {
        gunzipBytes(&bytes)?
    } else {
        bytes
    };
    serde_json::from_slice(&raw).with_context(|| format!("parse JSON {}", path.display()))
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
}
