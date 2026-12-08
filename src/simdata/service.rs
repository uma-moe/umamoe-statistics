use crate::simdata::filter::{
    buildTeamDistributionSql, buildTeamSearchSql, canonicalizeDistributionCacheKey,
    canonicalizeSlotsKey, canonicalizeTeamsCacheKey, projectTeams, validAggregateKey,
    validSnapshotId, validTeamId,
};
use crate::simdata::metadata::normalizeRaceConditionMetadata;
use crate::simdata::repository::SimDataStore;
use crate::simdata::{
    ApiError, CacheTier, CachedPayload, DistributionBin, DistributionParams, EditorCatalogResponse,
    ManifestResponse, OtherTeamsResponse, PublicTeam, SimDataCache, TeamDetailResponse,
    TeamDistributionResponse, TeamRow, TeamsResponse, TeamsSearchParams, CACHE_CONTROL_AGGREGATE,
    CACHE_CONTROL_MANIFEST, CACHE_CONTROL_OTHER_TEAMS, CACHE_CONTROL_SEARCH,
};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

pub(crate) async fn getManifest(
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    cache
        .getOrCompute(CacheTier::Manifest, "manifest".to_string(), async move {
            let rows = store.fetchManifestMetadata().await?;
            let snapshots = rows
                .into_iter()
                .map(normalizeRaceConditionMetadata)
                .collect();
            toCachedPayload(
                &ManifestResponse {
                    schemaVersion: 1,
                    snapshots,
                },
                CACHE_CONTROL_MANIFEST,
            )
        })
        .await
}

pub(crate) async fn getAggregate(
    snapshot_id: String,
    key: String,
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    if !validSnapshotId(&snapshot_id) || !validAggregateKey(&key) {
        return Err(ApiError::BadRequest(
            "Invalid SimData aggregate.".to_string(),
        ));
    }

    let cache_key = format!("agg:{snapshot_id}:{key}");
    cache
        .getOrCompute(CacheTier::Immutable, cache_key, async move {
            let Some(mut payload) = store.fetchAggregatePayload(&snapshot_id, &key).await? else {
                return Err(ApiError::NotFound(
                    "SimData aggregate not found.".to_string(),
                ));
            };

            if key == "uma-usage" {
                payload = enrichUmaUsageIfMissing(&snapshot_id, payload, store.as_ref()).await?;
            } else if key == "skill-overview" {
                payload =
                    enrichSkillOverviewIfMissing(&snapshot_id, payload, store.as_ref()).await?;
            }

            let normalized = normalizeRaceConditionMetadata(payload);
            toCachedPayload(&normalized, CACHE_CONTROL_AGGREGATE)
        })
        .await
}

pub(crate) async fn getEditorCatalog(
    snapshot_id: String,
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    if !validSnapshotId(&snapshot_id) {
        return Err(ApiError::BadRequest("Invalid snapshot ID.".to_string()));
    }

    let cache_key = format!("editor-catalog:{snapshot_id}");
    cache
        .getOrCompute(CacheTier::Immutable, cache_key, async move {
            let Some(row) = store.fetchEditorCatalog(&snapshot_id).await? else {
                return Err(ApiError::NotFound(
                    "SimData snapshot not found.".to_string(),
                ));
            };
            toCachedPayload(
                &EditorCatalogResponse {
                    snapshotId: snapshot_id,
                    cards: row.cardIds,
                    skills: row.skillIds,
                    supportCards: row.supportCardIds,
                },
                CACHE_CONTROL_AGGREGATE,
            )
        })
        .await
}

pub(crate) async fn searchTeams(
    snapshot_id: String,
    params: TeamsSearchParams,
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    if !validSnapshotId(&snapshot_id) {
        return Err(ApiError::BadRequest("Invalid snapshot ID.".to_string()));
    }

    let cache_key = canonicalizeTeamsCacheKey(&snapshot_id, &params);
    cache
        .getOrCompute(CacheTier::Query, cache_key, async move {
            let (sql, values) = buildTeamSearchSql(&snapshot_id, &params);
            let rows = store.queryTeams(sql, values).await?;
            let total_teams = rows.first().and_then(|r| r.totalTeams).unwrap_or(0);
            let total_owners = rows.first().and_then(|r| r.totalOwners).unwrap_or(0);
            let teams = hydrateTeams(&snapshot_id, &rows, store.as_ref()).await?;
            toCachedPayload(
                &TeamsResponse {
                    snapshotId: snapshot_id,
                    totalTeams: total_teams,
                    totalOwners: total_owners,
                    teams,
                },
                CACHE_CONTROL_SEARCH,
            )
        })
        .await
}

pub(crate) async fn getTeamDistribution(
    snapshot_id: String,
    params: DistributionParams,
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    if !validSnapshotId(&snapshot_id) {
        return Err(ApiError::BadRequest("Invalid snapshot ID.".to_string()));
    }

    let _ = canonicalizeSlotsKey(&params.slots);
    let cache_key = canonicalizeDistributionCacheKey(&snapshot_id, &params);
    cache
        .getOrCompute(CacheTier::Query, cache_key, async move {
            let (sql, values) = buildTeamDistributionSql(&snapshot_id, &params);
            let rows = store.queryTeamDistribution(sql, values).await?;
            let first = rows.first();
            let bins = rows
                .iter()
                .filter_map(|row| {
                    let index = row.binIndex?;
                    Some(DistributionBin {
                        index,
                        count: row.binCount.unwrap_or(0),
                        observedMin: row.observedMin.unwrap_or(0.0),
                        observedMax: row.observedMax.unwrap_or(0.0),
                    })
                })
                .collect();

            toCachedPayload(
                &TeamDistributionResponse {
                    snapshotId: snapshot_id,
                    totalTeams: first.map_or(0, |r| r.totalTeams),
                    averageWinRate: first.and_then(|r| r.averageWinRate),
                    median: first.and_then(|r| r.median),
                    topDecile: first.and_then(|r| r.topDecile),
                    percentiles: first.and_then(|r| r.percentiles.clone()),
                    bins,
                },
                CACHE_CONTROL_SEARCH,
            )
        })
        .await
}

pub(crate) async fn getTeam(
    snapshot_id: String,
    team_id: String,
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    if !validSnapshotId(&snapshot_id) || !validTeamId(&team_id) {
        return Err(ApiError::BadRequest("Invalid SimData team.".to_string()));
    }

    let cache_key = format!("team:{snapshot_id}:{team_id}");
    cache
        .getOrCompute(CacheTier::Immutable, cache_key, async move {
            let Some(row) = store.fetchTeam(&snapshot_id, &team_id).await? else {
                return Err(ApiError::NotFound("SimData team not found.".to_string()));
            };
            let mut teams = hydrateTeams(&snapshot_id, &[row], store.as_ref()).await?;
            let team = teams
                .pop()
                .ok_or_else(|| ApiError::NotFound("SimData team not found.".to_string()))?;
            toCachedPayload(
                &TeamDetailResponse {
                    snapshotId: snapshot_id,
                    team,
                    skills: Map::new(),
                    skillIcons: Map::new(),
                },
                CACHE_CONTROL_AGGREGATE,
            )
        })
        .await
}

pub(crate) async fn getOtherTeams(
    snapshot_id: String,
    team_id: String,
    store: Arc<dyn SimDataStore>,
    cache: Arc<SimDataCache>,
) -> Result<Arc<CachedPayload>, ApiError> {
    if !validSnapshotId(&snapshot_id) || !validTeamId(&team_id) {
        return Err(ApiError::BadRequest("Invalid SimData team.".to_string()));
    }

    let cache_key = format!("other-teams:{snapshot_id}:{team_id}");
    cache
        .getOrCompute(CacheTier::Query, cache_key, async move {
            let rows = store.fetchOtherTeams(&snapshot_id, &team_id).await?;
            if rows.is_empty() {
                return Err(ApiError::NotFound("SimData team not found.".to_string()));
            }
            let teams = hydrateTeams(&snapshot_id, &rows, store.as_ref()).await?;
            toCachedPayload(
                &OtherTeamsResponse {
                    snapshotId: snapshot_id,
                    sourceTeamId: team_id,
                    teams,
                },
                CACHE_CONTROL_OTHER_TEAMS,
            )
        })
        .await
}

async fn hydrateTeams(
    snapshot_id: &str,
    rows: &[TeamRow],
    store: &dyn SimDataStore,
) -> Result<Vec<PublicTeam>, ApiError> {
    let mut seen = HashSet::new();
    let mut build_ids = Vec::new();
    for row in rows {
        for build_id in &row.memberBuildIds {
            if seen.insert(build_id.as_str()) {
                build_ids.push(build_id.clone());
            }
        }
    }

    let builds = if build_ids.is_empty() {
        Vec::new()
    } else {
        store.fetchBuilds(snapshot_id, &build_ids).await?
    };

    Ok(projectTeams(snapshot_id, rows, &builds))
}

async fn enrichUmaUsageIfMissing(
    snapshot_id: &str,
    mut payload: Value,
    store: &dyn SimDataStore,
) -> Result<Value, ApiError> {
    let has_counts = payload
        .as_object()
        .and_then(|obj| obj.get("allTeamCounts"))
        .is_some_and(|v| !v.is_null() && !matches!(v, Value::Bool(false)));
    if has_counts {
        return Ok(payload);
    }

    let counts = store.fetchUmaUsageAllTeamCounts(snapshot_id).await?;
    let mut total_players = 0;
    let mut pairs = Vec::new();
    let mut card_players = Map::new();

    for row in counts {
        match (row.card, row.chara, row.style) {
            (None, _, _) => total_players = row.players,
            (Some(card), _, None) => {
                card_players.insert(card.to_string(), json!(row.players));
            }
            (Some(card), Some(chara), Some(style)) => {
                pairs.push(json!({
                    "card": card,
                    "chara": chara,
                    "style": style,
                    "players": row.players,
                }));
            }
            (Some(_), None, Some(_)) => {}
        }
    }

    if let Some(obj) = payload.as_object_mut() {
        obj.insert(
            "allTeamCounts".to_string(),
            json!({
                "totalPlayers": total_players,
                "pairs": pairs,
                "cardPlayers": card_players,
            }),
        );
    }
    Ok(payload)
}

async fn enrichSkillOverviewIfMissing(
    snapshot_id: &str,
    mut payload: Value,
    store: &dyn SimDataStore,
) -> Result<Value, ApiError> {
    let has_counts = payload
        .as_object()
        .and_then(|obj| obj.get("buildCounts"))
        .is_some_and(|v| !v.is_null() && !matches!(v, Value::Bool(false)));
    if has_counts {
        return Ok(payload);
    }

    let variants = payload
        .get("variants")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));

    let include_excluded = payload
        .get("rows")
        .and_then(Value::as_array)
        .is_some_and(|rows| {
            rows.iter().any(|row| {
                row.as_array()
                    .and_then(|items| items.first())
                    .and_then(Value::as_i64)
                    .is_some_and(|id| id == 110071 || id == 910071)
            })
        });

    let counts = store
        .fetchSkillOverviewBuildCounts(snapshot_id, variants, include_excluded)
        .await?;

    let mut all_counts: BTreeMap<i32, i32> = BTreeMap::new();
    let mut by_style_counts: BTreeMap<i32, BTreeMap<String, i32>> = BTreeMap::new();
    let mut all_ids = BTreeSet::new();

    for row in counts {
        all_ids.insert(row.id);
        match row.style {
            None => {
                all_counts.insert(row.id, row.builds);
            }
            Some(style) => {
                by_style_counts
                    .entry(row.id)
                    .or_default()
                    .insert(style, row.builds);
            }
        }
    }

    let mut build_counts = Map::new();
    for id in all_ids {
        let mut by_style_json = Map::new();
        if let Some(styles) = by_style_counts.get(&id) {
            for (style, count) in styles {
                by_style_json.insert(style.clone(), json!(count));
            }
        }
        build_counts.insert(
            id.to_string(),
            json!({
                "all": all_counts.get(&id).copied().unwrap_or(0),
                "byStyle": by_style_json,
            }),
        );
    }

    if let Some(obj) = payload.as_object_mut() {
        obj.insert("buildCounts".to_string(), Value::Object(build_counts));
    }
    Ok(payload)
}

fn toCachedPayload<T: Serialize>(
    value: &T,
    cache_control: &'static str,
) -> Result<Arc<CachedPayload>, ApiError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|err| ApiError::Upstream(format!("Serialize SimData JSON: {err}")))?;
    Ok(CachedPayload::fromJsonBytes(bytes, cache_control))
}
