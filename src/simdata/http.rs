use crate::simdata::filter::{parseLimit, parseOffset, parseRequirements};
use crate::simdata::rate_limit::IpRateLimiter;
use crate::simdata::repository::SimDataStore;
use crate::simdata::service;
use crate::simdata::{
    ApiError, CachedPayload, DistributionParams, RateLimitPolicy, SimDataCache, TeamSort,
    TeamsSearchParams, CACHE_CONTROL_NO_STORE, POLICY_AGGREGATE, POLICY_EDITOR_CATALOG,
    POLICY_MANIFEST, POLICY_OTHER_TEAMS, POLICY_TEAM_DETAIL, POLICY_TEAM_DISTRIBUTION,
    POLICY_TEAM_SEARCH, POLICY_UMA_USAGE,
};
use axum::body::Body;
use axum::extract::{ConnectInfo, FromRequestParts, Path, Query, State};
use axum::http::header::{
    ACCEPT_ENCODING, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, ETAG,
    IF_NONE_MATCH, RETRY_AFTER, VARY,
};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::Router;
use serde::Deserialize;
use serde_json::json;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::warn;

#[derive(Clone)]
pub struct SimDataAppState {
    pub store: Arc<dyn SimDataStore>,
    pub cache: Arc<SimDataCache>,
    pub rateLimiter: Arc<IpRateLimiter>,
}

struct OptionalPeer(Option<SocketAddr>);

impl<S: Send + Sync> FromRequestParts<S> for OptionalPeer {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let addr = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0);
        Ok(Self(addr))
    }
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct TeamSearchQuery {
    pub slots: Option<String>,
    pub limit: Option<String>,
    pub offset: Option<String>,
    pub players: Option<String>,
    pub sort: Option<String>,
}

pub fn buildRouter(state: SimDataAppState) -> Router {
    Router::new()
        .route("/healthz", get(handleHealthz))
        .route("/readyz", get(handleReadyz))
        .route("/api/simdata/manifest", get(handleManifest))
        .route(
            "/api/simdata/snapshots/{snapshot_id}/summary",
            get(handleFixedAggregate("summary")),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/coverage",
            get(handleFixedAggregate("coverage")),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/skill-effects",
            get(handleFixedAggregate("skill-effects")),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/skills/overview",
            get(handleFixedAggregate("skill-overview")),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/support-cards",
            get(handleFixedAggregate("support-cards")),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/skills/details/{skill_id}",
            get(handleSkillDetail),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/uma-usage",
            get(handleUmaUsage),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/characters/{card_style}",
            get(handleCharacter),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/editor-catalog",
            get(handleEditorCatalog),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/teams",
            get(handleSearchTeams),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/team-distribution",
            get(handleTeamDistribution),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/teams/{team_id}",
            get(handleTeamDetail),
        )
        .route(
            "/api/simdata/snapshots/{snapshot_id}/teams/{team_id}/other-teams",
            get(handleOtherTeams),
        )
        .method_not_allowed_fallback(handleMethodNotAllowed)
        .fallback(any(handleFallback))
        .with_state(state)
}

async fn handleMethodNotAllowed(method: Method) -> Response {
    if method == Method::OPTIONS {
        return handleOptionsResponse();
    }
    jsonStatusResponse(
        StatusCode::METHOD_NOT_ALLOWED,
        json!({ "error": "Method not allowed." }),
        CACHE_CONTROL_NO_STORE,
        None,
    )
}

fn handleOptionsResponse() -> Response {
    let mut resp = Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response());
    applyCorsHeaders(resp.headers_mut());
    resp.headers_mut().insert(
        CACHE_CONTROL,
        HeaderValue::from_static(CACHE_CONTROL_NO_STORE),
    );
    resp
}

async fn handleHealthz() -> Response {
    jsonStatusResponse(
        StatusCode::OK,
        json!({ "ok": true }),
        CACHE_CONTROL_NO_STORE,
        None,
    )
}

async fn handleReadyz(State(state): State<SimDataAppState>) -> Response {
    match state.store.ping().await {
        Ok(()) => jsonStatusResponse(
            StatusCode::OK,
            json!({ "ok": true }),
            CACHE_CONTROL_NO_STORE,
            None,
        ),
        Err(_) => jsonStatusResponse(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "Database is not ready." }),
            CACHE_CONTROL_NO_STORE,
            None,
        ),
    }
}

async fn handleFallback(method: Method) -> Response {
    if method == Method::OPTIONS {
        return handleOptionsResponse();
    }
    jsonStatusResponse(
        StatusCode::NOT_FOUND,
        json!({ "error": "Not found." }),
        CACHE_CONTROL_NO_STORE,
        None,
    )
}

async fn handleManifest(
    State(state): State<SimDataAppState>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_MANIFEST) {
        return resp;
    }
    match service::getManifest(state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

fn handleFixedAggregate(
    key: &'static str,
) -> impl Fn(
    State<SimDataAppState>,
    Path<String>,
    HeaderMap,
    OptionalPeer,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Response> + Send>>
       + Clone {
    move |State(state), Path(snapshot_id), headers, OptionalPeer(peer)| {
        Box::pin(async move {
            if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_AGGREGATE) {
                return resp;
            }
            match service::getAggregate(snapshot_id, key.to_string(), state.store, state.cache)
                .await
            {
                Ok(payload) => writeCachedResponse(&headers, &payload),
                Err(err) => errorResponse(err),
            }
        })
    }
}

async fn handleSkillDetail(
    State(state): State<SimDataAppState>,
    Path((snapshot_id, skill_id)): Path<(String, String)>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_AGGREGATE) {
        return resp;
    }
    let key = format!("skill-detail:{skill_id}");
    match service::getAggregate(snapshot_id, key, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleUmaUsage(
    State(state): State<SimDataAppState>,
    Path(snapshot_id): Path<String>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_UMA_USAGE) {
        return resp;
    }
    match service::getAggregate(
        snapshot_id,
        "uma-usage".to_string(),
        state.store,
        state.cache,
    )
    .await
    {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleCharacter(
    State(state): State<SimDataAppState>,
    Path((snapshot_id, card_style)): Path<(String, String)>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_AGGREGATE) {
        return resp;
    }
    let Some((card, style)) = card_style.split_once('-') else {
        return jsonStatusResponse(
            StatusCode::NOT_FOUND,
            json!({ "error": "Not found." }),
            CACHE_CONTROL_NO_STORE,
            None,
        );
    };
    if card.is_empty()
        || !card.bytes().all(|b| b.is_ascii_digit())
        || !matches!(style, "1" | "2" | "3" | "4" | "5" | "6")
    {
        return jsonStatusResponse(
            StatusCode::NOT_FOUND,
            json!({ "error": "Not found." }),
            CACHE_CONTROL_NO_STORE,
            None,
        );
    }

    let key = format!("character:{card}:{style}");
    match service::getAggregate(snapshot_id, key, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleEditorCatalog(
    State(state): State<SimDataAppState>,
    Path(snapshot_id): Path<String>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_EDITOR_CATALOG) {
        return resp;
    }
    match service::getEditorCatalog(snapshot_id, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleSearchTeams(
    State(state): State<SimDataAppState>,
    Path(snapshot_id): Path<String>,
    Query(query): Query<TeamSearchQuery>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_TEAM_SEARCH) {
        return resp;
    }
    let slots = match parseRequirements(query.slots.as_deref()) {
        Ok(slots) => slots,
        Err(err) => return errorResponse(err),
    };
    let params = TeamsSearchParams {
        slots,
        limit: parseLimit(query.limit.as_deref()),
        offset: parseOffset(query.offset.as_deref()),
        uniquePlayers: query.players.as_deref() == Some("unique"),
        sort: if query.sort.as_deref() == Some("lower") {
            TeamSort::Lower
        } else {
            TeamSort::Rate
        },
    };
    match service::searchTeams(snapshot_id, params, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleTeamDistribution(
    State(state): State<SimDataAppState>,
    Path(snapshot_id): Path<String>,
    Query(query): Query<TeamSearchQuery>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_TEAM_DISTRIBUTION) {
        return resp;
    }
    let slots = match parseRequirements(query.slots.as_deref()) {
        Ok(slots) => slots,
        Err(err) => return errorResponse(err),
    };
    let params = DistributionParams {
        slots,
        uniquePlayers: query.players.as_deref() == Some("unique"),
        sort: if query.sort.as_deref() == Some("rate") {
            TeamSort::Rate
        } else {
            TeamSort::Lower
        },
    };
    match service::getTeamDistribution(snapshot_id, params, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleTeamDetail(
    State(state): State<SimDataAppState>,
    Path((snapshot_id, team_id)): Path<(String, String)>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_TEAM_DETAIL) {
        return resp;
    }
    match service::getTeam(snapshot_id, team_id, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

async fn handleOtherTeams(
    State(state): State<SimDataAppState>,
    Path((snapshot_id, team_id)): Path<(String, String)>,
    headers: HeaderMap,
    OptionalPeer(peer): OptionalPeer,
) -> Response {
    if let Some(resp) = enforceRateLimit(&state, &headers, peer, POLICY_OTHER_TEAMS) {
        return resp;
    }
    match service::getOtherTeams(snapshot_id, team_id, state.store, state.cache).await {
        Ok(payload) => writeCachedResponse(&headers, &payload),
        Err(err) => errorResponse(err),
    }
}

fn enforceRateLimit(
    state: &SimDataAppState,
    headers: &HeaderMap,
    peer: Option<SocketAddr>,
    policy: RateLimitPolicy,
) -> Option<Response> {
    let retry_after = state.rateLimiter.check(headers, peer, policy)?;
    Some(errorResponse(ApiError::RateLimited {
        retryAfterSecs: retry_after,
    }))
}

fn writeCachedResponse(request_headers: &HeaderMap, payload: &CachedPayload) -> Response {
    let mut headers = HeaderMap::new();
    applyCorsHeaders(&mut headers);
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static(payload.cacheControl),
    );
    headers.insert(VARY, HeaderValue::from_static("Accept-Encoding"));
    if let Ok(etag) = HeaderValue::from_str(&payload.etag) {
        headers.insert(ETAG, etag);
    }

    if shouldReturnNotModified(request_headers, &payload.etag) {
        return (StatusCode::NOT_MODIFIED, headers, Body::empty()).into_response();
    }

    let body = if acceptsGzip(request_headers) && !payload.gzip.is_empty() {
        headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        Body::from(payload.gzip.clone())
    } else {
        Body::from(payload.json.clone())
    };

    (StatusCode::OK, headers, body).into_response()
}

fn shouldReturnNotModified(headers: &HeaderMap, etag: &str) -> bool {
    let Some(raw) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let target = etag.trim().strip_prefix("W/").unwrap_or(etag.trim());
    raw.split(',').any(|candidate| {
        let cleaned = candidate.trim();
        let cleaned = cleaned.strip_prefix("W/").unwrap_or(cleaned);
        cleaned == "*" || cleaned == target
    })
}

fn acceptsGzip(headers: &HeaderMap) -> bool {
    let Some(raw) = headers.get(ACCEPT_ENCODING).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    raw.split(',').any(|part| {
        let mut segments = part.trim().split(';');
        let encoding = segments.next().unwrap_or("").trim();
        if !encoding.eq_ignore_ascii_case("gzip") {
            return false;
        }
        !segments.any(|param| {
            let trimmed = param.trim();
            trimmed.eq_ignore_ascii_case("q=0")
                || trimmed.eq_ignore_ascii_case("q=0.0")
                || trimmed.eq_ignore_ascii_case("q=0.00")
                || trimmed.eq_ignore_ascii_case("q=0.000")
        })
    })
}

fn applyCorsHeaders(headers: &mut HeaderMap) {
    headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    headers.insert(
        ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET,OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(
            "Content-Type,If-None-Match,Idempotency-Key,X-Simulation-Batch-Token",
        ),
    );
}

fn errorResponse(err: ApiError) -> Response {
    match err {
        ApiError::BadRequest(msg) => jsonStatusResponse(
            StatusCode::BAD_REQUEST,
            json!({ "error": msg }),
            CACHE_CONTROL_NO_STORE,
            None,
        ),
        ApiError::NotFound(msg) => jsonStatusResponse(
            StatusCode::NOT_FOUND,
            json!({ "error": msg }),
            CACHE_CONTROL_NO_STORE,
            None,
        ),
        ApiError::RateLimited { retryAfterSecs } => jsonStatusResponse(
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "error": "Rate limit exceeded. Please slow down and try again shortly." }),
            CACHE_CONTROL_NO_STORE,
            Some(retryAfterSecs),
        ),
        ApiError::ServiceUnavailable(msg) => jsonStatusResponse(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": msg }),
            CACHE_CONTROL_NO_STORE,
            Some(2),
        ),
        ApiError::Upstream(detail) => {
            warn!(error = %detail, "returning sanitized 502 error response");
            jsonStatusResponse(
                StatusCode::BAD_GATEWAY,
                json!({ "error": "Upstream database query failed." }),
                CACHE_CONTROL_NO_STORE,
                None,
            )
        }
    }
}

fn jsonStatusResponse(
    status: StatusCode,
    body: serde_json::Value,
    cache_control: &'static str,
    retry_after_secs: Option<u64>,
) -> Response {
    let mut headers = HeaderMap::new();
    applyCorsHeaders(&mut headers);
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    headers.insert(CACHE_CONTROL, HeaderValue::from_static(cache_control));
    if let Some(secs) = retry_after_secs {
        if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
            headers.insert(RETRY_AFTER, val);
        }
    }
    let bytes = serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec());
    (status, headers, Body::from(bytes)).into_response()
}
