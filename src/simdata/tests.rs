use super::metadata::normalizeRaceConditionMetadata;
use super::rate_limit::IpRateLimiter;
use super::repository::{extractNonNegativeInt, SimDataStore, StoreFuture};
use super::{
    buildRouter, ApiError, BuildRow, EditorCatalogRow, QueryParam, SimDataApiConfig,
    SimDataAppState, SimDataCache, SkillBuildCountRow, TeamDistributionRow, TeamRow,
    UmaUsageCountRow, DEFAULT_CACHE_MAX_BYTES, DEFAULT_DB_MAX_CONNS,
    DEFAULT_DB_STATEMENT_TIMEOUT_MS, DEFAULT_IMMUTABLE_CACHE_TTL_SECS,
    DEFAULT_MANIFEST_CACHE_TTL_SECS, DEFAULT_MAX_INFLIGHT_DB_QUERIES, DEFAULT_QUERY_CACHE_TTL_SECS,
};
use axum::body::Body;
use axum::http::header::{
    ACCEPT_ENCODING, ACCESS_CONTROL_ALLOW_ORIGIN, CACHE_CONTROL, CONTENT_ENCODING, ETAG,
    IF_NONE_MATCH, RETRY_AFTER, VARY,
};
use axum::http::{Method, Request, StatusCode};
use flate2::read::GzDecoder;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

#[derive(Default)]
struct MockState {
    calls: Vec<String>,
    sqlLog: Vec<(String, Vec<QueryParam>)>,
    manifestRows: Vec<Value>,
    aggregates: VecDeque<Option<Value>>,
    umaUsageCounts: Vec<UmaUsageCountRow>,
    skillBuildCounts: Vec<SkillBuildCountRow>,
    editorCatalog: Option<EditorCatalogRow>,
    teams: Vec<TeamRow>,
    distributions: Vec<TeamDistributionRow>,
    singleTeam: Option<TeamRow>,
    teamsByKey: HashMap<(String, String), TeamRow>,
    otherTeams: Vec<TeamRow>,
    otherTeamsByKey: HashMap<(String, String), Vec<TeamRow>>,
    builds: Vec<BuildRow>,
    supersededSnapshots: HashMap<String, String>,
    teamAliases: HashMap<(String, String), String>,
    delayMs: u64,
    failManifestError: Option<String>,
    pingOk: bool,
}

struct MockStore {
    state: Mutex<MockState>,
    aggregateCallCount: AtomicUsize,
}

impl MockStore {
    fn new(state: MockState) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(state),
            aggregateCallCount: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> Vec<String> {
        self.state.lock().unwrap().calls.clone()
    }

    fn sqlLog(&self) -> Vec<(String, Vec<QueryParam>)> {
        self.state.lock().unwrap().sqlLog.clone()
    }
}

impl SimDataStore for MockStore {
    fn ping(&self) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let ok = self.state.lock().unwrap().pingOk;
            if ok {
                Ok(())
            } else {
                Err(ApiError::Upstream("db down".to_string()))
            }
        })
    }

    fn fetchManifestMetadata(&self) -> StoreFuture<'_, Vec<Value>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard.calls.push("manifest".to_string());
            if let Some(err) = &guard.failManifestError {
                return Err(ApiError::Upstream(err.clone()));
            }
            Ok(guard.manifestRows.clone())
        })
    }

    fn fetchAggregatePayload<'a>(
        &'a self,
        snapshot_id: &'a str,
        key: &'a str,
    ) -> StoreFuture<'a, Option<Value>> {
        Box::pin(async move {
            self.aggregateCallCount.fetch_add(1, Ordering::SeqCst);
            let (delay_ms, next) = {
                let mut guard = self.state.lock().unwrap();
                guard.calls.push(format!("aggregate:{snapshot_id}:{key}"));
                let val = guard
                    .aggregates
                    .pop_front()
                    .unwrap_or(Some(json!({ "snapshotId": snapshot_id, "key": key })));
                (guard.delayMs, val)
            };
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Ok(next)
        })
    }

    fn fetchUmaUsageAllTeamCounts<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Vec<UmaUsageCountRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard
                .calls
                .push(format!("uma-usage-fallback:{snapshot_id}"));
            Ok(guard.umaUsageCounts.clone())
        })
    }

    fn fetchSkillOverviewBuildCounts<'a>(
        &'a self,
        snapshot_id: &'a str,
        variants: Value,
        include_excluded: bool,
    ) -> StoreFuture<'a, Vec<SkillBuildCountRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard.calls.push(format!(
                "skill-build-counts:{snapshot_id}:{include_excluded}:{variants}"
            ));
            Ok(guard.skillBuildCounts.clone())
        })
    }

    fn fetchEditorCatalog<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Option<EditorCatalogRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard.calls.push(format!("editor:{snapshot_id}"));
            Ok(guard.editorCatalog.clone())
        })
    }

    fn queryTeams(&self, sql: String, params: Vec<QueryParam>) -> StoreFuture<'_, Vec<TeamRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            let snap = match params.first() {
                Some(QueryParam::Text(s)) => s.clone(),
                _ => String::new(),
            };
            guard.calls.push(format!("teams:{snap}"));
            guard.sqlLog.push((sql, params));
            Ok(guard.teams.clone())
        })
    }

    fn queryTeamDistribution(
        &self,
        sql: String,
        params: Vec<QueryParam>,
    ) -> StoreFuture<'_, Vec<TeamDistributionRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            let snap = match params.first() {
                Some(QueryParam::Text(s)) => s.clone(),
                _ => String::new(),
            };
            guard.calls.push(format!("distribution:{snap}"));
            guard.sqlLog.push((sql, params));
            Ok(guard.distributions.clone())
        })
    }

    fn fetchTeam<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Option<TeamRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard.calls.push(format!("team:{snapshot_id}:{team_id}"));
            if !guard.teamsByKey.is_empty() {
                return Ok(guard
                    .teamsByKey
                    .get(&(snapshot_id.to_string(), team_id.to_string()))
                    .cloned());
            }
            Ok(guard.singleTeam.clone())
        })
    }

    fn fetchOtherTeams<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Vec<TeamRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard
                .calls
                .push(format!("other-teams:{snapshot_id}:{team_id}"));
            if !guard.otherTeamsByKey.is_empty() {
                return Ok(guard
                    .otherTeamsByKey
                    .get(&(snapshot_id.to_string(), team_id.to_string()))
                    .cloned()
                    .unwrap_or_default());
            }
            Ok(guard.otherTeams.clone())
        })
    }

    fn fetchBuilds<'a>(
        &'a self,
        snapshot_id: &'a str,
        build_ids: &'a [String],
    ) -> StoreFuture<'a, Vec<BuildRow>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard
                .calls
                .push(format!("builds:{snapshot_id}:{}", build_ids.len()));
            Ok(guard.builds.clone())
        })
    }

    fn resolveSupersededSnapshot<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Option<String>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard.calls.push(format!("resolve-snapshot:{snapshot_id}"));
            Ok(guard.supersededSnapshots.get(snapshot_id).cloned())
        })
    }

    fn resolveTeamAlias<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Option<String>> {
        Box::pin(async move {
            let mut guard = self.state.lock().unwrap();
            guard
                .calls
                .push(format!("resolve-alias:{snapshot_id}:{team_id}"));
            Ok(guard
                .teamAliases
                .get(&(snapshot_id.to_string(), team_id.to_string()))
                .cloned())
        })
    }
}

fn testConfig(rate_limit_enabled: bool) -> SimDataApiConfig {
    SimDataApiConfig {
        bindAddr: "127.0.0.1:0".to_string(),
        databaseUrl: "postgres://user:pass@127.0.0.1:5432/db".to_string(),
        dbMaxConns: DEFAULT_DB_MAX_CONNS,
        maxInflightDbQueries: DEFAULT_MAX_INFLIGHT_DB_QUERIES,
        dbStatementTimeoutMs: DEFAULT_DB_STATEMENT_TIMEOUT_MS,
        dbReadOnly: true,
        cacheMaxBytes: DEFAULT_CACHE_MAX_BYTES,
        manifestCacheTtlSecs: DEFAULT_MANIFEST_CACHE_TTL_SECS,
        immutableCacheTtlSecs: DEFAULT_IMMUTABLE_CACHE_TTL_SECS,
        queryCacheTtlSecs: DEFAULT_QUERY_CACHE_TTL_SECS,
        rateLimitEnabled: rate_limit_enabled,
    }
}

fn buildTestRouter(store: Arc<MockStore>, rate_limit_enabled: bool) -> axum::Router {
    buildRouter(SimDataAppState {
        store,
        cache: Arc::new(SimDataCache::fromConfig(&testConfig(rate_limit_enabled))),
        rateLimiter: Arc::new(IpRateLimiter::new(rate_limit_enabled)),
    })
}

async fn sendReq(app: &axum::Router, uri: &str) -> (StatusCode, axum::http::HeaderMap, Value) {
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, headers, json)
}

fn sampleTeamId() -> String {
    "a".repeat(64)
}

fn sampleBuildIds() -> Vec<String> {
    vec!["b".repeat(64), "c".repeat(64), "d".repeat(64)]
}

#[tokio::test]
async fn routesAllSimDataEndpointsWithoutCollision() {
    let team_id = sampleTeamId();
    let mut state = MockState::default();
    state.pingOk = true;
    state.aggregates = VecDeque::from([
        Some(json!({ "snapshotId": "cm19-v2" })),
        Some(json!({ "snapshotId": "cm19-v2" })),
        Some(json!({ "snapshotId": "cm19-v2" })),
        Some(json!({ "snapshotId": "cm19-v2" })),
        Some(
            json!({ "snapshotId": "cm19-v2", "allTeamCounts": { "totalPlayers": 1, "pairs": [], "cardPlayers": {} } }),
        ),
        Some(json!({ "snapshotId": "cm19-v2" })),
    ]);
    state.editorCatalog = Some(EditorCatalogRow {
        cardIds: vec![100101],
        skillIds: vec![200331],
        supportCardIds: vec![30028],
    });
    state.singleTeam = Some(TeamRow {
        teamId: team_id.clone(),
        ownerKey: "p0".to_string(),
        memberBuildIds: sampleBuildIds(),
        evaluationRaces: 96,
        teamWins: 32,
        memberWins: vec![20, 10, 2],
        ..Default::default()
    });
    state.otherTeams = vec![state.singleTeam.clone().unwrap()];
    state.builds = sampleBuildIds()
        .into_iter()
        .map(|id| BuildRow {
            buildId: id,
            publicData: json!({ "card": 1, "skills": [] }),
            fans: None,
            wins: None,
        })
        .collect();

    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    let paths = [
        "/api/simdata/manifest".to_string(),
        "/api/simdata/snapshots/cm19-v2/summary".to_string(),
        "/api/simdata/snapshots/cm19-v2/skill-effects".to_string(),
        "/api/simdata/snapshots/cm19-v2/skills/overview".to_string(),
        "/api/simdata/snapshots/cm19-v2/support-cards".to_string(),
        "/api/simdata/snapshots/cm19-v2/skills/details/100101".to_string(),
        "/api/simdata/snapshots/cm19-v2/editor-catalog".to_string(),
        "/api/simdata/snapshots/cm19-v2/team-distribution".to_string(),
        "/api/simdata/snapshots/cm19-v2/uma-usage".to_string(),
        "/api/simdata/snapshots/cm19-v2/characters/100101-2".to_string(),
        "/api/simdata/snapshots/cm19-v2/teams".to_string(),
        format!("/api/simdata/snapshots/cm19-v2/teams/{team_id}/other-teams"),
        format!("/api/simdata/snapshots/cm19-v2/teams/{team_id}"),
        "/api/simdata/snapshots/cm19-v2/coverage".to_string(),
    ];

    for path in &paths {
        let (status, headers, _) = sendReq(&app, path).await;
        assert_eq!(status, StatusCode::OK, "failed route {path}");
        assert_eq!(headers.get(ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(), "*");
    }

    let (legacy_status, _, _) = sendReq(&app, "/api/simdata/teams?snapshotId=cm19-v2").await;
    assert_eq!(legacy_status, StatusCode::NOT_FOUND);

    let (hz_status, _, hz_body) = sendReq(&app, "/healthz").await;
    assert_eq!(hz_status, StatusCode::OK);
    assert_eq!(hz_body, json!({ "ok": true }));

    let (rz_status, _, rz_body) = sendReq(&app, "/readyz").await;
    assert_eq!(rz_status, StatusCode::OK);
    assert_eq!(rz_body, json!({ "ok": true }));

    let opt_req = Request::builder()
        .method(Method::OPTIONS)
        .uri("/api/simdata/manifest")
        .body(Body::empty())
        .unwrap();
    let opt_resp = app.clone().oneshot(opt_req).await.unwrap();
    assert_eq!(opt_resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        opt_resp.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
        "*"
    );

    let calls = store.calls();
    assert!(calls.contains(&"manifest".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:summary".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:skill-effects".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:skill-overview".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:support-cards".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:skill-detail:100101".to_string()));
    assert!(calls.contains(&"editor:cm19-v2".to_string()));
    assert!(calls.contains(&"distribution:cm19-v2".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:uma-usage".to_string()));
    assert!(calls.contains(&"aggregate:cm19-v2:character:100101:2".to_string()));
    assert!(calls.contains(&"teams:cm19-v2".to_string()));
    assert!(calls.contains(&format!("other-teams:cm19-v2:{team_id}")));
    assert!(calls.contains(&format!("team:cm19-v2:{team_id}")));
}

#[test]
fn normalizesRaceConditionMetadataAcrossCampaigns() {
    let cm19 = normalizeRaceConditionMetadata(json!({
        "snapshotId": "cm19-v2",
        "label": "CM19 · Mile",
        "meta": {
            "course": "Tokyo 1,600 m · Turf · G1",
            "conditions": "Good ground · Sunny · Great motivation"
        }
    }));
    assert_eq!(cm19["label"], "CM19 - Mile");
    assert_eq!(cm19["meta"]["course"], "Tokyo 1,600 m - Turf");
    assert_eq!(
        cm19["meta"]["conditions"],
        "Firm ground - Sunny - Great mood"
    );

    let cm17 = normalizeRaceConditionMetadata(json!({
        "snapshotId": "cm17-2026-08-01",
        "meta": {
            "course": "Teio Sho · 2,000 m - G1",
            "conditions": "Firm ground · Night"
        }
    }));
    assert_eq!(cm17["meta"]["course"], "Ooi - 2,000 m");
    assert_eq!(cm17["meta"]["conditions"], "Firm ground - Night");

    let cm23 = normalizeRaceConditionMetadata(json!({
        "cmId": "cm23",
        "meta": {
            "course": "CM23 · Nakayama 2,000 m · Turf",
            "conditions": "Firm ground · Sunny · Spring · Great mood"
        }
    }));
    assert_eq!(cm23["meta"]["course"], "CM23 - Nakayama 2,000 m - Turf");
}

#[tokio::test]
async fn umaUsageReadsPrecomputedAndFallsBackWhenMissing() {
    let precomputed = json!({
        "schemaVersion": 1,
        "snapshotId": "cm20-test",
        "totalPlayers": 100,
        "pairs": [],
        "allTeamCounts": { "totalPlayers": 100, "pairs": [], "cardPlayers": {} }
    });
    let mut state = MockState::default();
    state.aggregates = VecDeque::from([Some(precomputed.clone())]);
    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    let (status, _, body) = sendReq(&app, "/api/simdata/snapshots/cm20-test/uma-usage").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, precomputed);
    assert_eq!(store.calls(), vec!["aggregate:cm20-test:uma-usage"]);

    // Missing allTeamCounts triggers fallback query
    let mut state2 = MockState::default();
    state2.aggregates = VecDeque::from([Some(json!({
        "snapshotId": "cm19-old",
        "totalPlayers": 1,
        "pairs": [{ "card": 100101, "chara": 1001, "style": 1, "players": 1 }]
    }))]);
    state2.umaUsageCounts = vec![
        UmaUsageCountRow {
            card: None,
            chara: None,
            style: None,
            players: 3,
        },
        UmaUsageCountRow {
            card: Some(100101),
            chara: Some(1001),
            style: None,
            players: 3,
        },
        UmaUsageCountRow {
            card: Some(100101),
            chara: Some(1001),
            style: Some(1),
            players: 2,
        },
        UmaUsageCountRow {
            card: Some(100101),
            chara: Some(1001),
            style: Some(4),
            players: 2,
        },
    ];
    let store2 = MockStore::new(state2);
    let app2 = buildTestRouter(store2.clone(), false);

    let (status2, _, body2) = sendReq(&app2, "/api/simdata/snapshots/cm19-old/uma-usage").await;
    assert_eq!(status2, StatusCode::OK);
    assert_eq!(body2["totalPlayers"], 1);
    assert_eq!(body2["allTeamCounts"]["totalPlayers"], 3);
    assert_eq!(body2["allTeamCounts"]["cardPlayers"]["100101"], 3);
    assert_eq!(body2["allTeamCounts"]["pairs"].as_array().unwrap().len(), 2);

    // Invalid snapshot vs missing snapshot
    let mut state3 = MockState::default();
    state3.aggregates = VecDeque::from([None]);
    let store3 = MockStore::new(state3);
    let app3 = buildTestRouter(store3.clone(), false);
    let (bad_status, _, _) = sendReq(&app3, "/api/simdata/snapshots/..%2Finvalid/uma-usage").await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);
    assert!(store3.calls().is_empty());

    let (miss_status, _, _) = sendReq(&app3, "/api/simdata/snapshots/cm20-missing/uma-usage").await;
    assert_eq!(miss_status, StatusCode::NOT_FOUND);
    assert_eq!(store3.calls().len(), 1);
}

#[tokio::test]
async fn skillOverviewEnrichesMissingBuildCountsOnlyWhenNeeded() {
    let precomputed = json!({
        "snapshotId": "cm20-test",
        "buildCounts": { "123": { "all": 1, "byStyle": { "Oikomi": 1 } } }
    });
    let mut state = MockState::default();
    state.aggregates = VecDeque::from([Some(precomputed.clone())]);
    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    let (status, _, body) = sendReq(&app, "/api/simdata/snapshots/cm20-test/skills/overview").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, precomputed);
    assert_eq!(store.calls(), vec!["aggregate:cm20-test:skill-overview"]);

    let mut state2 = MockState::default();
    state2.aggregates = VecDeque::from([Some(json!({
        "snapshotId": "cm19-old",
        "variants": { "100401": [100401, 900401] }
    }))]);
    state2.skillBuildCounts = vec![
        SkillBuildCountRow {
            id: 100401,
            style: None,
            builds: 3,
        },
        SkillBuildCountRow {
            id: 100401,
            style: Some("Oikomi".to_string()),
            builds: 2,
        },
        SkillBuildCountRow {
            id: 100401,
            style: Some("Sashi".to_string()),
            builds: 1,
        },
    ];
    let store2 = MockStore::new(state2);
    let app2 = buildTestRouter(store2.clone(), false);

    let (status2, _, body2) =
        sendReq(&app2, "/api/simdata/snapshots/cm19-old/skills/overview").await;
    assert_eq!(status2, StatusCode::OK);
    assert_eq!(
        body2["buildCounts"]["100401"],
        json!({ "all": 3, "byStyle": { "Oikomi": 2, "Sashi": 1 } })
    );
    assert_eq!(store2.calls().len(), 2);
}

#[tokio::test]
async fn editorCatalogReturnsListsAnd404WhenMissing() {
    let mut state = MockState::default();
    state.editorCatalog = Some(EditorCatalogRow {
        cardIds: vec![100101, 100602],
        skillIds: vec![200331, 200521, 900011],
        supportCardIds: vec![30028, 30107],
    });
    let store = MockStore::new(state);
    let app = buildTestRouter(store, false);

    let (status, _, body) = sendReq(
        &app,
        "/api/simdata/snapshots/cm23-2026-12-03/editor-catalog",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({
            "snapshotId": "cm23-2026-12-03",
            "cards": [100101, 100602],
            "skills": [200331, 200521, 900011],
            "supportCards": [30028, 30107]
        })
    );

    let store_missing = MockStore::new(MockState::default());
    let app_missing = buildTestRouter(store_missing, false);
    let (miss_status, _, _) = sendReq(
        &app_missing,
        "/api/simdata/snapshots/cm23-missing/editor-catalog",
    )
    .await;
    assert_eq!(miss_status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn teamSearchHydratesPublicBuildsOnlyAndNeverLeaksInput() {
    let team_id = sampleTeamId();
    let build_ids = sampleBuildIds();
    let mut state = MockState::default();
    state.teams = vec![TeamRow {
        teamId: team_id.clone(),
        ownerKey: "p7".to_string(),
        memberBuildIds: build_ids.clone(),
        evaluationRaces: 100,
        teamWins: 40,
        memberWins: vec![20, 15, 5],
        totalTeams: Some(12),
        totalOwners: Some(9),
        ..Default::default()
    }];
    state.builds = build_ids
        .iter()
        .enumerate()
        .map(|(idx, id)| BuildRow {
            buildId: id.clone(),
            publicData: json!({
                "card": 100100 + idx,
                "chara": 1001 + idx,
                "style": idx + 1,
                "stats": [1, 2, 3, 4, 5],
                "skills": [],
                "input": { "secret": "must-not-leak" }
            }),
            fans: Some(250_000 + idx as i64),
            wins: Some(10 + idx as i64),
        })
        .collect();

    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    let encoded_slots = "%5B%7B%22style%22%3A1%7D%2C%7B%7D%2C%7B%7D%5D";
    let (status, _, payload) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm19-v2/teams?slots={encoded_slots}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["totalTeams"], 12);
    assert_eq!(payload["totalOwners"], 9);
    assert_eq!(payload["teams"][0]["id"], team_id);
    assert_eq!(
        payload["teams"][0]["owner"],
        json!({ "id": "p7", "names": ["Player 8"] })
    );
    assert_eq!(payload["teams"][0]["memberWins"], json!([20, 15, 5]));
    assert_eq!(payload["teams"][0]["members"][0]["id"], build_ids[0]);
    assert_eq!(payload["teams"][0]["members"][0]["fans"], 250_000);
    assert_eq!(payload["teams"][0]["members"][0]["wins"], 10);
    assert!(payload["teams"][0]["members"][0].get("input").is_none());

    let log = store.sqlLog();
    assert!(log[0].0.contains("member_styles"));
    assert!(log[0].0.contains("totals AS MATERIALIZED"));
    assert!(!log[0].0.contains("NOT t.is_historical"));
    assert!(!log[0].0.contains("NOT t.is_benched"));

    for endpoint in ["teams", "team-distribution"] {
        for mode in ["all", "unique"] {
            let mode_store = MockStore::new(MockState::default());
            let mode_app = buildTestRouter(mode_store.clone(), false);
            let (s, _, _) = sendReq(
                &mode_app,
                &format!("/api/simdata/snapshots/cm19-v2/{endpoint}?players={mode}"),
            )
            .await;
            assert_eq!(s, StatusCode::OK);
            let mode_log = mode_store.sqlLog();
            let q = &mode_log[0].0;
            if mode == "all" {
                assert!(!q.contains("NOT t.is_historical"));
                assert!(!q.contains("NOT t.is_benched"));
            } else {
                assert!(q.contains("NOT t.is_historical"));
                assert!(q.contains("NOT t.is_benched"));
                assert!(q.contains("NOT t.consistent_usage OR t.best_owner_rank = 1"));
            }
        }
    }
}

#[tokio::test]
async fn teamSearchCompilesLowerBoundExclusionsDetailsAndPagination() {
    let store = MockStore::new(MockState::default());
    let app = buildTestRouter(store.clone(), false);

    // Lower bound + balanced parens
    let (s1, _, _) = sendReq(
        &app,
        "/api/simdata/snapshots/cm19-v2/teams?sort=lower&limit=15&offset=30",
    )
    .await;
    assert_eq!(s1, StatusCode::OK);
    let log = store.sqlLog();
    let sql = &log[0].0;
    assert!(sql.contains("sqrt("));
    assert!(sql.contains("LIMIT $2 OFFSET $3"));
    assert_eq!(log[0].1.get(1), Some(&QueryParam::Int64(15)));
    assert_eq!(log[0].1.get(2), Some(&QueryParam::Int64(30)));
    let mut balance = 0_i32;
    for ch in sql.chars() {
        if ch == '(' {
            balance += 1;
        } else if ch == ')' {
            balance -= 1;
        }
        assert!(balance >= 0, "SQL closes parenthesis before opening");
    }
    assert_eq!(balance, 0);

    // Without + anyOf + details
    let slots = json!([
        {
            "anyOf": [{ "chara": 1020, "style": 1 }, { "chara": 1026, "style": 1 }],
            "details": [
                { "kind": "number", "field": "speed", "min": 1500 },
                { "kind": "number", "field": "wit", "max": 1200 },
                { "kind": "number", "field": "skillPoints", "min": 3200, "max": 5200 },
                { "kind": "aptitude", "field": "distance", "mode": "atLeast", "grade": 7 },
                { "kind": "skill", "id": 200331, "exclude": true },
                { "kind": "support", "id": 30028, "lb": 4 }
            ]
        },
        { "style": 6 },
        {},
        { "anyOf": [{ "chara": 1006, "style": 4 }, { "chara": 1044, "style": 4 }], "exclude": true }
    ]);
    let encoded =
        url::form_urlencoded::byte_serialize(slots.to_string().as_bytes()).collect::<String>();
    let (s2, _, _) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm19-v2/teams?slots={encoded}"),
    )
    .await;
    assert_eq!(s2, StatusCode::OK);
    let log2 = store.sqlLog();
    let (sql2, params2) = &log2[1];
    assert!(sql2.contains("JOIN simulation_builds b1"));
    assert!(sql2.contains("public_data->'stats'->>4"));
    assert!(sql2.contains("(b1.public_data->>'skillPoints')::int"));
    assert!(sql2.contains("strpos('gfedcbas', lower(b1.public_data->'aptitudes'->>0))"));
    assert!(sql2.contains("jsonb_array_elements(b1.public_data->'skills')"));
    assert!(sql2.contains("jsonb_array_elements(b1.public_data->'deck')"));
    assert!(sql2.contains("NOT ("));
    assert!(params2.contains(&QueryParam::Int(1500)));
    assert!(params2.contains(&QueryParam::Int(3200)));
    assert!(params2.contains(&QueryParam::Int(5200)));
    assert!(params2.contains(&QueryParam::Int(200331)));
    assert!(params2.contains(&QueryParam::Int(30028)));

    // Validation failures -> 400
    for bad in [
        json!([{ "exclude": true }, {}, {}]),
        json!([{ "style": 1 }, { "style": 2 }, { "style": 3 }, { "style": 4 }]),
        json!([{ "details": [{ "kind": "number", "field": "speed" }] }]),
        json!([{ "details": [{ "kind": "number", "field": "skillPoints", "min": 5000, "max": 3000 }] }]),
        json!([{ "details": [{ "kind": "skill", "id": 200331, "lb": 1 }] }]),
    ] {
        let enc =
            url::form_urlencoded::byte_serialize(bad.to_string().as_bytes()).collect::<String>();
        let (bad_status, _, _) = sendReq(
            &app,
            &format!("/api/simdata/snapshots/cm19-v2/teams?slots={enc}"),
        )
        .await;
        assert_eq!(
            bad_status,
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad}"
        );
    }
}

#[tokio::test]
async fn teamDistributionFormatsBinsQuantilesZeroesAndModes() {
    let mut state = MockState::default();
    let sample_percentiles: Vec<f64> = (0..=100).map(|p| f64::from(p) / 200.0).collect();
    state.distributions = vec![
        TeamDistributionRow {
            totalTeams: 3,
            averageWinRate: Some(0.48333333333333334),
            median: Some(0.31),
            topDecile: Some(0.48),
            percentiles: Some(sample_percentiles.clone()),
            binIndex: Some(7),
            binCount: Some(2),
            observedMin: Some(0.3),
            observedMax: Some(0.55),
        },
        TeamDistributionRow {
            totalTeams: 3,
            averageWinRate: Some(0.48333333333333334),
            median: Some(0.31),
            topDecile: Some(0.48),
            percentiles: Some(sample_percentiles),
            binIndex: Some(15),
            binCount: Some(1),
            observedMin: Some(0.6),
            observedMax: Some(0.6),
        },
    ];
    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    let (status, _, body) = sendReq(
        &app,
        "/api/simdata/snapshots/cm19-v2/team-distribution?players=unique&sort=rate",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["totalTeams"], 3);
    assert_eq!(body["median"], 0.31);
    assert_eq!(body["topDecile"], 0.48);
    assert_eq!(body["percentiles"].as_array().unwrap().len(), 101);
    assert_eq!(body["percentiles"][90], 0.45);
    assert_eq!(
        body["bins"],
        json!([
            { "index": 7, "count": 2, "observedMin": 0.3, "observedMax": 0.55 },
            { "index": 15, "count": 1, "observedMin": 0.6, "observedMax": 0.6 }
        ])
    );

    let log = store.sqlLog();
    assert!(log[0].0.contains("percentile_cont(0.5)"));
    assert!(log[0].0.contains("percentile_cont(ARRAY[0.00, 0.01"));
    assert!(log[0]
        .0
        .contains("1.00]::double precision[]) WITHIN GROUP (ORDER BY lower_bound) AS percentiles"));
    assert!(log[0].0.contains("owner_rank = 1"));
    assert!(log[0].0.contains("observed_rate DESC NULLS LAST"));

    // players=all mode omits historical/benched exclusions
    let (s_all, _, _) = sendReq(
        &app,
        "/api/simdata/snapshots/cm19-v2/team-distribution?players=all",
    )
    .await;
    assert_eq!(s_all, StatusCode::OK);
    let log2 = store.sqlLog();
    assert!(!log2[1].0.contains("NOT t.is_historical"));
    assert!(!log2[1].0.contains("NOT t.is_benched"));

    // Empty / 0.0 cohorts preserved
    let mut state_zero = MockState::default();
    state_zero.distributions = vec![TeamDistributionRow {
        totalTeams: 1,
        averageWinRate: Some(0.0),
        median: Some(0.0),
        topDecile: Some(0.0),
        percentiles: None,
        binIndex: Some(0),
        binCount: Some(1),
        observedMin: Some(0.0),
        observedMax: Some(0.0),
    }];
    let app_zero = buildTestRouter(MockStore::new(state_zero), false);
    let (_, _, bz) = sendReq(
        &app_zero,
        "/api/simdata/snapshots/cm19-v2/team-distribution",
    )
    .await;
    assert_eq!(bz["averageWinRate"], 0.0);
    assert!(bz.get("percentiles").is_none());
    assert_eq!(bz["bins"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn teamDetailAndOtherTeamsExposeBenchedAndHistoricalStatus() {
    let team_id = sampleTeamId();
    let second_id = "e".repeat(64);
    let build_ids = sampleBuildIds();

    let mut state = MockState::default();
    state.otherTeams = vec![
        TeamRow {
            teamId: team_id.clone(),
            ownerKey: "p7".to_string(),
            memberBuildIds: build_ids.clone(),
            evaluationRaces: 2159,
            teamWins: 1772,
            memberWins: vec![1200, 400, 172],
            isBenched: true,
            benchReason: Some("95% interval separated".to_string()),
            benchDate: Some("2026-09-24".to_string()),
            evaluationSnapshotId: Some("cm20-2026-09-23".to_string()),
            isNewToday: true,
            isHistorical: false,
            ..Default::default()
        },
        TeamRow {
            teamId: second_id.clone(),
            ownerKey: "p7".to_string(),
            memberBuildIds: build_ids.clone(),
            evaluationRaces: 3884,
            teamWins: 2329,
            memberWins: vec![1800, 400, 129],
            isBenched: false,
            isHistorical: true,
            evaluationSnapshotId: Some("cm20-2026-09-28".to_string()),
            ..Default::default()
        },
    ];
    state.builds = build_ids
        .into_iter()
        .map(|id| BuildRow {
            buildId: id,
            publicData: json!({ "card": 1, "chara": 1, "style": 1, "skills": [] }),
            fans: None,
            wins: None,
        })
        .collect();
    let app = buildTestRouter(MockStore::new(state), false);

    let (bad_status, _, _) = sendReq(&app, "/api/simdata/snapshots/cm20-v1/teams/t12").await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);

    let (status, _, payload) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm20-v1/teams/{team_id}/other-teams"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["teams"][0]["benched"], true);
    assert_eq!(payload["teams"][0]["benchDate"], "2026-09-24");
    assert_eq!(payload["teams"][0]["newToday"], true);
    assert_eq!(
        payload["teams"][0]["evaluatedSnapshotId"],
        "cm20-2026-09-23"
    );
    assert_eq!(payload["teams"][1]["historical"], true);
    assert!(payload["teams"][1].get("benched").is_none());
    assert_eq!(
        payload["teams"][1]["evaluatedSnapshotId"],
        "cm20-2026-09-28"
    );
}

#[tokio::test]
async fn teamDetailProjectsFansAndWinsFromPublicDataOrFallback() {
    let team_id = sampleTeamId();
    let build_ids = sampleBuildIds();
    let mut state = MockState::default();
    state.singleTeam = Some(TeamRow {
        teamId: team_id.clone(),
        ownerKey: "p0".to_string(),
        memberBuildIds: build_ids.clone(),
        evaluationRaces: 100,
        teamWins: 50,
        memberWins: vec![20, 20, 10],
        ..Default::default()
    });
    state.builds = vec![
        BuildRow {
            buildId: build_ids[0].clone(),
            publicData: json!({ "card": 100101, "fans": 320_000, "wins": 14, "skills": [] }),
            fans: Some(100_000),
            wins: Some(5),
        },
        BuildRow {
            buildId: build_ids[1].clone(),
            publicData: json!({ "card": 100201, "fans": null, "skills": [] }),
            fans: Some(180_000),
            wins: Some(9),
        },
        BuildRow {
            buildId: build_ids[2].clone(),
            publicData: json!({ "card": 100301, "skills": [] }),
            fans: None,
            wins: None,
        },
    ];
    let app = buildTestRouter(MockStore::new(state), false);

    let (status, _, payload) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm23-2026-12-03/teams/{team_id}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let members = payload["team"]["members"].as_array().unwrap();
    assert_eq!(members[0]["fans"], 320_000);
    assert_eq!(members[0]["wins"], 14);
    assert_eq!(members[1]["fans"], 180_000);
    assert_eq!(members[1]["wins"], 9);
    assert!(members[2].get("fans").is_none());
    assert!(members[2].get("wins").is_none());

    assert_eq!(extractNonNegativeInt(Some(json!(0))), Some(0));
    assert_eq!(extractNonNegativeInt(Some(json!(250_000))), Some(250_000));
    assert_eq!(extractNonNegativeInt(Some(json!(-1))), None);
    assert_eq!(extractNonNegativeInt(Some(json!("250000"))), None);
    assert_eq!(extractNonNegativeInt(Some(Value::Null)), None);
    assert_eq!(extractNonNegativeInt(None), None);
}

#[tokio::test]
async fn singleflightCoalescesConcurrentCacheMisses() {
    let mut state = MockState::default();
    state.delayMs = 40;
    state.aggregates = VecDeque::from([Some(json!({ "snapshotId": "cm23", "rows": [1, 2, 3] }))]);
    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    let mut handles = Vec::new();
    for _ in 0..16 {
        let router = app.clone();
        handles.push(tokio::spawn(async move {
            sendReq(&router, "/api/simdata/snapshots/cm23/summary").await
        }));
    }

    for handle in handles {
        let (status, _, body) = handle.await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"], json!([1, 2, 3]));
    }

    assert_eq!(store.aggregateCallCount.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn supportsEtagNotModifiedGzipAndSanitizedErrors() {
    let mut state = MockState::default();
    state.aggregates = VecDeque::from([Some(json!({
        "snapshotId": "cm23",
        "rows": vec![1_i32; 64]
    }))]);
    let store = MockStore::new(state);
    let app = buildTestRouter(store, false);

    // Gzip + ETag response
    let gz_req = Request::builder()
        .uri("/api/simdata/snapshots/cm23/summary")
        .header(ACCEPT_ENCODING, "gzip, deflate")
        .body(Body::empty())
        .unwrap();
    let gz_resp = app.clone().oneshot(gz_req).await.unwrap();
    assert_eq!(gz_resp.status(), StatusCode::OK);
    assert_eq!(gz_resp.headers().get(CONTENT_ENCODING).unwrap(), "gzip");
    assert_eq!(gz_resp.headers().get(VARY).unwrap(), "Accept-Encoding");
    let etag = gz_resp
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let gz_bytes = gz_resp.into_body().collect().await.unwrap().to_bytes();
    let mut decoder = GzDecoder::new(&gz_bytes[..]);
    let mut plain = String::new();
    decoder.read_to_string(&mut plain).unwrap();
    let parsed: Value = serde_json::from_str(&plain).unwrap();
    assert_eq!(parsed["snapshotId"], "cm23");

    // 304 Not Modified on strong and weak ETag
    for tag in [etag.clone(), format!("W/{etag}")] {
        let inm_req = Request::builder()
            .uri("/api/simdata/snapshots/cm23/summary")
            .header(IF_NONE_MATCH, tag)
            .body(Body::empty())
            .unwrap();
        let inm_resp = app.clone().oneshot(inm_req).await.unwrap();
        assert_eq!(inm_resp.status(), StatusCode::NOT_MODIFIED);
        let bytes = inm_resp.into_body().collect().await.unwrap().to_bytes();
        assert!(bytes.is_empty());
    }

    // Internal DB errors return sanitized 502 without leaking internal text
    let mut err_state = MockState::default();
    err_state.failManifestError = Some("password auth failed for 192.168.100.2".to_string());
    let err_app = buildTestRouter(MockStore::new(err_state), false);
    let (err_status, _, err_body) = sendReq(&err_app, "/api/simdata/manifest").await;
    assert_eq!(err_status, StatusCode::BAD_GATEWAY);
    assert_eq!(err_body["error"], "Upstream database query failed.");
    assert!(!err_body.to_string().contains("192.168.100.2"));
}

#[tokio::test]
async fn rateLimiterEnforcesPerIpQuotaBeforeStoreQuery() {
    let store = MockStore::new(MockState::default());
    let app = buildTestRouter(store.clone(), true);

    for _ in 0..60 {
        let req = Request::builder()
            .uri("/api/simdata/snapshots/cm23/teams")
            .header("cf-connecting-ip", "203.0.113.10")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    let calls_before_limit = store.calls().len();
    let limited_req = Request::builder()
        .uri("/api/simdata/snapshots/cm23/teams")
        .header("cf-connecting-ip", "203.0.113.10")
        .body(Body::empty())
        .unwrap();
    let limited_resp = app.clone().oneshot(limited_req).await.unwrap();
    assert_eq!(limited_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(limited_resp.headers().get(RETRY_AFTER).is_some());
    assert_eq!(
        limited_resp.headers().get(CACHE_CONTROL).unwrap(),
        "no-store"
    );
    assert_eq!(store.calls().len(), calls_before_limit);

    // Separate IP still allowed
    let other_req = Request::builder()
        .uri("/api/simdata/snapshots/cm23/teams")
        .header("cf-connecting-ip", "203.0.113.11")
        .body(Body::empty())
        .unwrap();
    let other_resp = app.clone().oneshot(other_req).await.unwrap();
    assert_eq!(other_resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn supersededDailySnapshotAndLegacyTeamAliasResolveToActiveSnapshot() {
    let old_team_id = "8".repeat(64);
    let canonical_team_id = "f".repeat(64);
    let stable_team_id = "9".repeat(64);
    let build_ids = sampleBuildIds();

    let canonical_row = TeamRow {
        teamId: canonical_team_id.clone(),
        ownerKey: "p4".to_string(),
        memberBuildIds: build_ids.clone(),
        evaluationRaces: 1200,
        teamWins: 600,
        memberWins: vec![300, 200, 100],
        ..Default::default()
    };
    let stable_row = TeamRow {
        teamId: stable_team_id.clone(),
        ownerKey: "p5".to_string(),
        memberBuildIds: build_ids.clone(),
        evaluationRaces: 1000,
        teamWins: 400,
        memberWins: vec![200, 150, 50],
        ..Default::default()
    };

    let mut state = MockState::default();
    state
        .supersededSnapshots
        .insert("cm23-2026-12-19".to_string(), "cm23-2026-12-20".to_string());
    state.teamAliases.insert(
        ("cm23-2026-12-20".to_string(), old_team_id.clone()),
        canonical_team_id.clone(),
    );
    state.teamsByKey.insert(
        ("cm23-2026-12-20".to_string(), canonical_team_id.clone()),
        canonical_row.clone(),
    );
    state.teamsByKey.insert(
        ("cm23-2026-12-20".to_string(), stable_team_id.clone()),
        stable_row.clone(),
    );
    state.otherTeamsByKey.insert(
        ("cm23-2026-12-20".to_string(), canonical_team_id.clone()),
        vec![canonical_row.clone()],
    );
    state.aggregates = VecDeque::from([
        None,
        Some(json!({ "snapshotId": "cm23-2026-12-20", "meta": { "course": "CM23" } })),
    ]);
    state.builds = build_ids
        .into_iter()
        .map(|id| BuildRow {
            buildId: id,
            publicData: json!({ "card": 100101, "skills": [] }),
            fans: None,
            wins: None,
        })
        .collect();

    let store = MockStore::new(state);
    let app = buildTestRouter(store.clone(), false);

    // 1. Old daily snapshot + old pre-fix team_id resolves via snapshot fallback + alias lookup.
    let (status, headers, body) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm23-2026-12-19/teams/{old_team_id}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["snapshotId"], "cm23-2026-12-20");
    assert_eq!(body["team"]["id"], canonical_team_id);
    assert_eq!(headers.get(CACHE_CONTROL).unwrap(), "public, max-age=60");

    // 2. Active daily snapshot + old pre-fix team_id resolves directly via alias lookup.
    let (status2, _, body2) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm23-2026-12-20/teams/{old_team_id}"),
    )
    .await;
    assert_eq!(status2, StatusCode::OK);
    assert_eq!(body2["snapshotId"], "cm23-2026-12-20");
    assert_eq!(body2["team"]["id"], canonical_team_id);

    // 3. Old daily snapshot + already-stable team_id resolves via snapshot fallback without alias query.
    let (status3, _, body3) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm23-2026-12-19/teams/{stable_team_id}"),
    )
    .await;
    assert_eq!(status3, StatusCode::OK);
    assert_eq!(body3["snapshotId"], "cm23-2026-12-20");
    assert_eq!(body3["team"]["id"], stable_team_id);

    // 4. Other-teams endpoint resolves old snapshot + alias and returns canonical sourceTeamId.
    let (status4, headers4, body4) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm23-2026-12-19/teams/{old_team_id}/other-teams"),
    )
    .await;
    assert_eq!(status4, StatusCode::OK);
    assert_eq!(body4["snapshotId"], "cm23-2026-12-20");
    assert_eq!(body4["sourceTeamId"], canonical_team_id);
    assert_eq!(body4["teams"][0]["id"], canonical_team_id);
    assert_eq!(headers4.get(CACHE_CONTROL).unwrap(), "public, max-age=60");

    // 5. Aggregate endpoint resolves superseded daily snapshot to active snapshot.
    let (status5, headers5, body5) =
        sendReq(&app, "/api/simdata/snapshots/cm23-2026-12-19/summary").await;
    assert_eq!(status5, StatusCode::OK);
    assert_eq!(body5["snapshotId"], "cm23-2026-12-20");
    assert_eq!(headers5.get(CACHE_CONTROL).unwrap(), "public, max-age=60");

    // 6. Unknown team ID still returns 404.
    let unknown_id = "0".repeat(64);
    let (status6, _, _) = sendReq(
        &app,
        &format!("/api/simdata/snapshots/cm23-2026-12-19/teams/{unknown_id}"),
    )
    .await;
    assert_eq!(status6, StatusCode::NOT_FOUND);
}
