use crate::simdata::{
    ApiError, BuildRow, EditorCatalogRow, QueryParam, SimDataApiConfig, SkillBuildCountRow,
    TeamDistributionRow, TeamRow, UmaUsageCountRow,
};
use chrono::NaiveDate;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime, Timeouts};
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Config, NoTls, Row};
use tracing::error;

pub(crate) type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, ApiError>> + Send + 'a>>;

pub trait SimDataStore: Send + Sync {
    fn ping(&self) -> StoreFuture<'_, ()>;
    fn fetchManifestMetadata(&self) -> StoreFuture<'_, Vec<Value>>;
    fn fetchAggregatePayload<'a>(
        &'a self,
        snapshot_id: &'a str,
        key: &'a str,
    ) -> StoreFuture<'a, Option<Value>>;
    fn fetchUmaUsageAllTeamCounts<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Vec<UmaUsageCountRow>>;
    fn fetchSkillOverviewBuildCounts<'a>(
        &'a self,
        snapshot_id: &'a str,
        variants: Value,
        include_excluded: bool,
    ) -> StoreFuture<'a, Vec<SkillBuildCountRow>>;
    fn fetchEditorCatalog<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Option<EditorCatalogRow>>;
    fn queryTeams(&self, sql: String, params: Vec<QueryParam>) -> StoreFuture<'_, Vec<TeamRow>>;
    fn queryTeamDistribution(
        &self,
        sql: String,
        params: Vec<QueryParam>,
    ) -> StoreFuture<'_, Vec<TeamDistributionRow>>;
    fn fetchTeam<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Option<TeamRow>>;
    fn fetchOtherTeams<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Vec<TeamRow>>;
    fn fetchBuilds<'a>(
        &'a self,
        snapshot_id: &'a str,
        build_ids: &'a [String],
    ) -> StoreFuture<'a, Vec<BuildRow>>;
    fn resolveSupersededSnapshot<'a>(
        &'a self,
        _snapshot_id: &'a str,
    ) -> StoreFuture<'a, Option<String>> {
        Box::pin(async { Ok(None) })
    }
    fn resolveTeamAlias<'a>(
        &'a self,
        _snapshot_id: &'a str,
        _team_id: &'a str,
    ) -> StoreFuture<'a, Option<String>> {
        Box::pin(async { Ok(None) })
    }
}

impl QueryParam {
    fn asToSql(&self) -> &(dyn ToSql + Sync) {
        match self {
            QueryParam::Text(v) => v,
            QueryParam::Int(v) => v,
            QueryParam::Int64(v) => v,
            QueryParam::Bool(v) => v,
            QueryParam::Json(v) => v,
        }
    }
}

pub struct PostgresSimDataStore {
    pool: Pool,
    inflight: Arc<Semaphore>,
}

impl PostgresSimDataStore {
    pub fn fromConfig(config: &SimDataApiConfig) -> Result<Self, ApiError> {
        let mut pg_config: Config = config
            .databaseUrl
            .parse()
            .map_err(|err| ApiError::Upstream(format!("Invalid PostgreSQL URL: {err}")))?;

        let mut session_options = format!(
            "-c search_path=cm_analytics,public -c statement_timeout={}",
            config.dbStatementTimeoutMs.max(1_000)
        );
        if config.dbReadOnly {
            session_options.push_str(" -c default_transaction_read_only=on");
        }
        if let Some(existing) = pg_config.get_options() {
            if !existing.is_empty() {
                session_options = format!("{existing} {session_options}");
            }
        }
        pg_config.options(&session_options);
        if pg_config.get_application_name().is_none() {
            pg_config.application_name("umamoe-simdata-api");
        }
        pg_config.keepalives(true);
        pg_config.keepalives_idle(Duration::from_secs(30));

        let mgr = Manager::from_config(
            pg_config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = Pool::builder(mgr)
            .max_size(config.dbMaxConns.max(1))
            .timeouts(Timeouts {
                wait: Some(Duration::from_secs(5)),
                create: Some(Duration::from_secs(5)),
                recycle: Some(Duration::from_secs(5)),
            })
            .runtime(Runtime::Tokio1)
            .build()
            .map_err(|err| ApiError::Upstream(format!("Build DB pool: {err}")))?;

        Ok(Self {
            pool,
            inflight: Arc::new(Semaphore::new(config.maxInflightDbQueries.max(1))),
        })
    }

    async fn queryRows(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, ApiError> {
        let _permit = tokio::time::timeout(Duration::from_secs(5), self.inflight.acquire())
            .await
            .map_err(|_| {
                ApiError::ServiceUnavailable("Database concurrency limit reached.".to_string())
            })?
            .map_err(|_| ApiError::ServiceUnavailable("Database pool closed.".to_string()))?;

        let client = self.pool.get().await.map_err(|err| {
            error!(error = %err, "failed to acquire postgres connection");
            ApiError::ServiceUnavailable("Database connection pool exhausted.".to_string())
        })?;

        client.query(sql, params).await.map_err(|err| {
            error!(error = %err, "postgres query failed");
            ApiError::Upstream("Upstream database query failed.".to_string())
        })
    }
}

impl SimDataStore for PostgresSimDataStore {
    fn ping(&self) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.queryRows("SELECT 1", &[]).await?;
            Ok(())
        })
    }

    fn fetchManifestMetadata(&self) -> StoreFuture<'_, Vec<Value>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "SELECT public_metadata FROM simulation_snapshots
                     WHERE enabled AND public_metadata <> '{}'::jsonb
                     ORDER BY created_at DESC",
                    &[],
                )
                .await?;
            Ok(rows
                .into_iter()
                .map(|row| row.get::<_, Value>("public_metadata"))
                .collect())
        })
    }

    fn fetchAggregatePayload<'a>(
        &'a self,
        snapshot_id: &'a str,
        key: &'a str,
    ) -> StoreFuture<'a, Option<Value>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "SELECT a.payload
                     FROM simulation_aggregate_payloads a
                     JOIN simulation_snapshots s USING (snapshot_id)
                     WHERE a.snapshot_id = $1 AND a.aggregate_key = $2 AND s.enabled
                     LIMIT 1",
                    &[&snapshot_id, &key],
                )
                .await?;
            Ok(rows
                .into_iter()
                .next()
                .map(|row| row.get::<_, Value>("payload")))
        })
    }

    fn fetchUmaUsageAllTeamCounts<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Vec<UmaUsageCountRow>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "WITH members AS (
                        SELECT t.owner_key, t.member_card_ids[i] AS card, t.member_chara_ids[i] AS chara, t.member_styles[i] AS style
                        FROM simulation_teams t CROSS JOIN LATERAL generate_subscripts(t.member_card_ids, 1) AS member(i)
                        WHERE t.snapshot_id = $1
                    )
                    SELECT card, chara, style, count(DISTINCT owner_key)::int AS players
                    FROM members GROUP BY GROUPING SETS ((card, chara, style), (card, chara), ())",
                    &[&snapshot_id],
                )
                .await?;
            Ok(rows
                .into_iter()
                .map(|row| UmaUsageCountRow {
                    card: row.get("card"),
                    chara: row.get("chara"),
                    style: row.get("style"),
                    players: row.get("players"),
                })
                .collect())
        })
    }

    fn fetchSkillOverviewBuildCounts<'a>(
        &'a self,
        snapshot_id: &'a str,
        variants: Value,
        include_excluded: bool,
    ) -> StoreFuture<'a, Vec<SkillBuildCountRow>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "WITH evaluated AS MATERIALIZED (
                        SELECT DISTINCT unnest(member_build_ids) AS build_id FROM simulation_teams
                        WHERE snapshot_id=$1 AND NOT is_historical AND evaluation_races>0
                    ), builds AS MATERIALIZED (
                        SELECT b.build_id, b.public_data->'skills' AS skills,
                            CASE WHEN (b.public_data->>'racingStyle')::int=1
                                AND b.public_data->'skills' @> '[[202051]]'::jsonb THEN 'Oonige'
                                ELSE CASE (b.public_data->>'racingStyle')::int
                                    WHEN 1 THEN 'Nige' WHEN 2 THEN 'Senko' WHEN 3 THEN 'Sashi'
                                    WHEN 4 THEN 'Oikomi' WHEN 5 THEN 'Oonige' END END AS style
                        FROM evaluated e JOIN simulation_builds b ON b.snapshot_id=$1 AND b.build_id=e.build_id
                        WHERE ($3::boolean OR NOT (b.public_data->'skills' @> '[[110071]]'::jsonb
                            OR b.public_data->'skills' @> '[[910071]]'::jsonb))
                    ), variants AS MATERIALIZED (
                        SELECT key::int AS canonical, variant::int FROM jsonb_each($2::jsonb) g(key, ids)
                        CROSS JOIN LATERAL jsonb_array_elements_text(ids) v(variant)
                    ), learned AS (
                        SELECT DISTINCT b.build_id, coalesce(v.canonical,(skill->>0)::int) AS id, b.style
                        FROM builds b CROSS JOIN LATERAL jsonb_array_elements(b.skills) skill
                        LEFT JOIN variants v ON v.variant=(skill->>0)::int
                    ) SELECT id, style, count(*)::int AS builds FROM learned
                    GROUP BY GROUPING SETS ((id, style), (id))",
                    &[&snapshot_id, &variants, &include_excluded],
                )
                .await?;
            Ok(rows
                .into_iter()
                .map(|row| SkillBuildCountRow {
                    id: row.get("id"),
                    style: row.get("style"),
                    builds: row.get("builds"),
                })
                .collect())
        })
    }

    fn fetchEditorCatalog<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Option<EditorCatalogRow>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "WITH builds AS MATERIALIZED (
                        SELECT b.public_data
                        FROM simulation_builds b
                        WHERE b.snapshot_id = $1
                    )
                    SELECT
                        ARRAY(SELECT DISTINCT (public_data->>'card')::int FROM builds WHERE public_data ? 'card' ORDER BY 1) AS card_ids,
                        ARRAY(
                            SELECT DISTINCT (skill.value->>0)::int
                            FROM builds CROSS JOIN LATERAL jsonb_array_elements(COALESCE(public_data->'skills', '[]'::jsonb)) AS skill(value)
                            ORDER BY 1
                        ) AS skill_ids,
                        ARRAY(
                            SELECT DISTINCT (support.value->>'id')::int
                            FROM builds CROSS JOIN LATERAL jsonb_array_elements(COALESCE(public_data->'deck', '[]'::jsonb)) AS support(value)
                            ORDER BY 1
                        ) AS support_card_ids
                    FROM simulation_snapshots s
                    WHERE s.snapshot_id = $1 AND s.enabled",
                    &[&snapshot_id],
                )
                .await?;
            Ok(rows.into_iter().next().map(|row| EditorCatalogRow {
                cardIds: row.get("card_ids"),
                skillIds: row.get("skill_ids"),
                supportCardIds: row.get("support_card_ids"),
            }))
        })
    }

    fn queryTeams(&self, sql: String, params: Vec<QueryParam>) -> StoreFuture<'_, Vec<TeamRow>> {
        Box::pin(async move {
            let sql_params: Vec<&(dyn ToSql + Sync)> =
                params.iter().map(QueryParam::asToSql).collect();
            let rows = self.queryRows(&sql, &sql_params).await?;
            Ok(rows.iter().map(decodeTeamRowWithTotals).collect())
        })
    }

    fn queryTeamDistribution(
        &self,
        sql: String,
        params: Vec<QueryParam>,
    ) -> StoreFuture<'_, Vec<TeamDistributionRow>> {
        Box::pin(async move {
            let sql_params: Vec<&(dyn ToSql + Sync)> =
                params.iter().map(QueryParam::asToSql).collect();
            let rows = self.queryRows(&sql, &sql_params).await?;
            Ok(rows
                .into_iter()
                .map(|row| {
                    let percentiles = row
                        .get::<_, Option<Vec<Option<f64>>>>("percentiles")
                        .and_then(|vals| vals.into_iter().collect::<Option<Vec<f64>>>());
                    TeamDistributionRow {
                        totalTeams: row.get("total_teams"),
                        averageWinRate: row.get("average_win_rate"),
                        median: row.get("median"),
                        topDecile: row.get("top_decile"),
                        percentiles,
                        binIndex: row.get("bin_index"),
                        binCount: row.get("bin_count"),
                        observedMin: row.get("observed_min"),
                        observedMax: row.get("observed_max"),
                    }
                })
                .collect())
        })
    }

    fn fetchTeam<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Option<TeamRow>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "SELECT t.team_id, t.owner_key, t.member_build_ids, t.evaluation_races, t.team_wins, t.member_wins,
                            t.is_benched, t.bench_reason, t.bench_date, t.evaluation_snapshot_id, t.is_new_today, t.is_historical
                     FROM simulation_teams t JOIN simulation_snapshots s USING (snapshot_id)
                     WHERE t.snapshot_id = $1 AND t.team_id = $2 AND s.enabled
                     LIMIT 1",
                    &[&snapshot_id, &team_id],
                )
                .await?;
            Ok(rows.first().map(decodeTeamRowBase))
        })
    }

    fn fetchOtherTeams<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Vec<TeamRow>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "SELECT candidate.team_id, candidate.owner_key, candidate.member_build_ids,
                            candidate.evaluation_races, candidate.team_wins, candidate.member_wins,
                            candidate.is_benched, candidate.bench_reason, candidate.bench_date, candidate.evaluation_snapshot_id,
                            candidate.is_new_today, candidate.is_historical
                     FROM simulation_teams source
                     JOIN simulation_snapshots s ON s.snapshot_id = source.snapshot_id
                     JOIN simulation_teams candidate
                       ON candidate.snapshot_id = source.snapshot_id AND candidate.owner_key = source.owner_key
                     WHERE source.snapshot_id = $1 AND source.team_id = $2 AND s.enabled
                     ORDER BY candidate.is_benched, candidate.is_historical,
                              candidate.team_wins::double precision / NULLIF(candidate.evaluation_races, 0) DESC NULLS LAST,
                              candidate.evaluation_races DESC, candidate.team_id",
                    &[&snapshot_id, &team_id],
                )
                .await?;
            Ok(rows.iter().map(decodeTeamRowBase).collect())
        })
    }

    fn fetchBuilds<'a>(
        &'a self,
        snapshot_id: &'a str,
        build_ids: &'a [String],
    ) -> StoreFuture<'a, Vec<BuildRow>> {
        Box::pin(async move {
            if build_ids.is_empty() {
                return Ok(Vec::new());
            }
            let rows = self
                .queryRows(
                    "SELECT build_id,
                            public_data,
                            COALESCE(
                                NULLIF(input->'fanCount', 'null'::jsonb),
                                NULLIF(input->'fan_count', 'null'::jsonb)
                            ) AS input_fans,
                            COALESCE(
                                NULLIF(input->'singleModeWinCount', 'null'::jsonb),
                                NULLIF(input->'single_mode_win_count', 'null'::jsonb)
                            ) AS input_wins
                     FROM simulation_builds
                     WHERE snapshot_id = $1 AND build_id = ANY($2::text[])",
                    &[&snapshot_id, &build_ids],
                )
                .await?;
            Ok(rows
                .into_iter()
                .map(|row| BuildRow {
                    buildId: row.get("build_id"),
                    publicData: row.get("public_data"),
                    fans: extractNonNegativeInt(row.get("input_fans")),
                    wins: extractNonNegativeInt(row.get("input_wins")),
                })
                .collect())
        })
    }

    fn resolveSupersededSnapshot<'a>(
        &'a self,
        snapshot_id: &'a str,
    ) -> StoreFuture<'a, Option<String>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "SELECT active.snapshot_id
                     FROM simulation_snapshots requested
                     JOIN simulation_snapshots active
                       ON active.enabled
                      AND COALESCE(NULLIF(active.public_metadata->>'cmId', ''), split_part(active.snapshot_id, '-', 1))
                        = COALESCE(NULLIF(requested.public_metadata->>'cmId', ''), split_part(requested.snapshot_id, '-', 1))
                     WHERE requested.snapshot_id = $1
                       AND NOT requested.enabled
                     ORDER BY active.created_at DESC, active.snapshot_id DESC
                     LIMIT 1",
                    &[&snapshot_id],
                )
                .await?;
            Ok(rows
                .into_iter()
                .next()
                .map(|row| row.get::<_, String>("snapshot_id")))
        })
    }

    fn resolveTeamAlias<'a>(
        &'a self,
        snapshot_id: &'a str,
        team_id: &'a str,
    ) -> StoreFuture<'a, Option<String>> {
        Box::pin(async move {
            let rows = self
                .queryRows(
                    "SELECT a.canonical_team_id
                     FROM simulation_snapshots s
                     JOIN simulation_team_aliases a
                       ON a.campaign_id = COALESCE(NULLIF(s.public_metadata->>'cmId', ''), split_part(s.snapshot_id, '-', 1))
                      AND a.alias_team_id = $2
                     WHERE s.snapshot_id = $1
                       AND s.enabled
                     LIMIT 1",
                    &[&snapshot_id, &team_id],
                )
                .await?;
            Ok(rows
                .into_iter()
                .next()
                .map(|row| row.get::<_, String>("canonical_team_id")))
        })
    }
}

fn decodeTeamRowBase(row: &Row) -> TeamRow {
    let bench_date: Option<NaiveDate> = row.get("bench_date");
    TeamRow {
        teamId: row.get("team_id"),
        ownerKey: row.get("owner_key"),
        memberBuildIds: row.get("member_build_ids"),
        evaluationRaces: row.get("evaluation_races"),
        teamWins: row.get("team_wins"),
        memberWins: row.get("member_wins"),
        isBenched: row.get("is_benched"),
        benchReason: row.get("bench_reason"),
        benchDate: bench_date.map(|d| d.format("%Y-%m-%d").to_string()),
        evaluationSnapshotId: row.get("evaluation_snapshot_id"),
        isNewToday: row.get("is_new_today"),
        isHistorical: row.get("is_historical"),
        totalTeams: None,
        totalOwners: None,
    }
}

fn decodeTeamRowWithTotals(row: &Row) -> TeamRow {
    let mut base = decodeTeamRowBase(row);
    base.totalTeams = row.try_get("total_teams").ok();
    base.totalOwners = row.try_get("total_owners").ok();
    base
}

pub(crate) fn extractNonNegativeInt(value: Option<Value>) -> Option<i64> {
    value.and_then(|v| v.as_i64()).filter(|&n| n >= 0)
}
