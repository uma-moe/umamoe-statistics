pub const WILSON_Z: f64 = 1.959963984540054;
pub const WILSON_Z2: f64 = 3.841458820694124;
pub(crate) const SLOT_ASSIGNMENTS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

pub const DEFAULT_BIND_ADDR: &str = "0.0.0.0:3005";
pub const DEFAULT_DB_MAX_CONNS: usize = 24;
pub const DEFAULT_MAX_INFLIGHT_DB_QUERIES: usize = 20;
pub const DEFAULT_DB_STATEMENT_TIMEOUT_MS: u64 = 25_000;
pub const DEFAULT_CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;
pub const DEFAULT_MANIFEST_CACHE_TTL_SECS: u64 = 30;
pub const DEFAULT_IMMUTABLE_CACHE_TTL_SECS: u64 = 600;
pub const DEFAULT_QUERY_CACHE_TTL_SECS: u64 = 60;
pub(crate) const DEFAULT_RATE_LIMIT_MAX_BUCKETS: usize = 100_000;

pub const CACHE_CONTROL_MANIFEST: &str = "public, max-age=300";
pub const CACHE_CONTROL_AGGREGATE: &str = "public, max-age=3600";
pub const CACHE_CONTROL_OTHER_TEAMS: &str = "public, max-age=300";
pub const CACHE_CONTROL_SEARCH: &str = "public, max-age=60";
pub const CACHE_CONTROL_NO_STORE: &str = "no-store";

pub(crate) const POLICY_MANIFEST: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-manifest",
    limit: 120,
    windowSecs: 60,
};
pub(crate) const POLICY_AGGREGATE: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-aggregate",
    limit: 120,
    windowSecs: 60,
};
pub(crate) const POLICY_EDITOR_CATALOG: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-editor-catalog",
    limit: 120,
    windowSecs: 60,
};
pub(crate) const POLICY_UMA_USAGE: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-uma-usage",
    limit: 60,
    windowSecs: 60,
};
pub(crate) const POLICY_TEAM_SEARCH: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-team-search",
    limit: 60,
    windowSecs: 60,
};
pub(crate) const POLICY_TEAM_DISTRIBUTION: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-team-distribution",
    limit: 60,
    windowSecs: 60,
};
pub(crate) const POLICY_TEAM_DETAIL: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-team-detail",
    limit: 60,
    windowSecs: 60,
};
pub(crate) const POLICY_OTHER_TEAMS: RateLimitPolicy = RateLimitPolicy {
    key: "simdata-other-teams",
    limit: 60,
    windowSecs: 60,
};

#[derive(Clone, Debug)]
pub struct SimDataApiConfig {
    pub bindAddr: String,
    pub databaseUrl: String,
    pub dbMaxConns: usize,
    pub maxInflightDbQueries: usize,
    pub dbStatementTimeoutMs: u64,
    pub dbReadOnly: bool,
    pub cacheMaxBytes: u64,
    pub manifestCacheTtlSecs: u64,
    pub immutableCacheTtlSecs: u64,
    pub queryCacheTtlSecs: u64,
    pub rateLimitEnabled: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TeamMatcher {
    pub card: Option<i32>,
    pub chara: Option<i32>,
    pub style: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatField {
    Speed,
    Stamina,
    Power,
    Guts,
    Wit,
    SkillPoints,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AptitudeField {
    Distance,
    Surface,
    Style,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AptitudeMode {
    Exact,
    Not,
    AtLeast,
    AtMost,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DetailFilter {
    Number {
        field: StatField,
        min: Option<i32>,
        max: Option<i32>,
    },
    Aptitude {
        field: AptitudeField,
        mode: AptitudeMode,
        grade: i32,
    },
    Skill {
        id: i32,
        exclude: bool,
    },
    Support {
        id: i32,
        exclude: bool,
        lb: Option<i32>,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Requirement {
    pub card: Option<i32>,
    pub chara: Option<i32>,
    pub style: Option<i32>,
    pub exclude: bool,
    pub anyOf: Vec<TeamMatcher>,
    pub details: Vec<DetailFilter>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TeamSort {
    Rate,
    Lower,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TeamsSearchParams {
    pub slots: Vec<Requirement>,
    pub limit: i64,
    pub offset: i64,
    pub uniquePlayers: bool,
    pub sort: TeamSort,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DistributionParams {
    pub slots: Vec<Requirement>,
    pub uniquePlayers: bool,
    pub sort: TeamSort,
}

#[derive(Clone, Debug, PartialEq)]
pub enum QueryParam {
    Text(String),
    Int(i32),
    Int64(i64),
    Bool(bool),
    Json(Value),
}

#[derive(Clone, Debug, Default)]
pub struct TeamRow {
    pub teamId: String,
    pub ownerKey: String,
    pub memberBuildIds: Vec<String>,
    pub evaluationRaces: i32,
    pub teamWins: i32,
    pub memberWins: Vec<i32>,
    pub isBenched: bool,
    pub benchReason: Option<String>,
    pub benchDate: Option<String>,
    pub evaluationSnapshotId: Option<String>,
    pub isNewToday: bool,
    pub isHistorical: bool,
    pub totalTeams: Option<i32>,
    pub totalOwners: Option<i32>,
}

#[derive(Clone, Debug)]
pub struct BuildRow {
    pub buildId: String,
    pub publicData: Value,
    pub fans: Option<i64>,
    pub wins: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct UmaUsageCountRow {
    pub card: Option<i32>,
    pub chara: Option<i32>,
    pub style: Option<i32>,
    pub players: i32,
}

#[derive(Clone, Debug)]
pub struct SkillBuildCountRow {
    pub id: i32,
    pub style: Option<String>,
    pub builds: i32,
}

#[derive(Clone, Debug)]
pub struct EditorCatalogRow {
    pub cardIds: Vec<i32>,
    pub skillIds: Vec<i32>,
    pub supportCardIds: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct TeamDistributionRow {
    pub totalTeams: i32,
    pub averageWinRate: Option<f64>,
    pub median: Option<f64>,
    pub topDecile: Option<f64>,
    pub percentiles: Option<Vec<f64>>,
    pub binIndex: Option<i32>,
    pub binCount: Option<i32>,
    pub observedMin: Option<f64>,
    pub observedMax: Option<f64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestResponse {
    pub schemaVersion: u32,
    pub snapshots: Vec<Value>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicOwner {
    pub id: String,
    pub names: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicTeam {
    pub id: String,
    pub owner: PublicOwner,
    pub members: Vec<Value>,
    pub wins: i32,
    pub n: i32,
    pub ci: [f64; 2],
    pub memberWins: Vec<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newToday: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historical: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benched: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benchReason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benchDate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evaluatedSnapshotId: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamsResponse {
    pub snapshotId: String,
    pub totalTeams: i32,
    pub totalOwners: i32,
    pub teams: Vec<PublicTeam>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamDetailResponse {
    pub snapshotId: String,
    pub team: PublicTeam,
    pub skills: serde_json::Map<String, Value>,
    pub skillIcons: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OtherTeamsResponse {
    pub snapshotId: String,
    pub sourceTeamId: String,
    pub teams: Vec<PublicTeam>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DistributionBin {
    pub index: i32,
    pub count: i32,
    pub observedMin: f64,
    pub observedMax: f64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamDistributionResponse {
    pub snapshotId: String,
    pub totalTeams: i32,
    pub averageWinRate: Option<f64>,
    pub median: Option<f64>,
    pub topDecile: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percentiles: Option<Vec<f64>>,
    pub bins: Vec<DistributionBin>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EditorCatalogResponse {
    pub snapshotId: String,
    pub cards: Vec<i32>,
    pub skills: Vec<i32>,
    pub supportCards: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct CachedPayload {
    pub json: Bytes,
    pub gzip: Bytes,
    pub etag: String,
    pub cacheControl: &'static str,
}

#[derive(Clone, Copy, Debug)]
pub struct RateLimitPolicy {
    pub key: &'static str,
    pub limit: u32,
    pub windowSecs: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RateLimitBucket {
    pub count: u32,
    pub resetAtEpochMs: u64,
}

#[derive(Clone, Copy, Debug)]
pub enum CacheTier {
    Manifest,
    Immutable,
    Query,
}

#[derive(Clone, Debug, Error)]
pub enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    #[error("Rate limit exceeded. Please slow down and try again shortly.")]
    RateLimited { retryAfterSecs: u64 },
    #[error("{0}")]
    ServiceUnavailable(String),
    #[error("{0}")]
    Upstream(String),
}
