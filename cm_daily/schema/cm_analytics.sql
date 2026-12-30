-- Idempotent schema for unified Champions Meeting analytics inside honsemoe_db.
-- Keeps all CM capture, orchestration, and serving snapshot tables isolated in cm_analytics.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.schemata WHERE schema_name = 'cm_analytics'
    ) THEN
        EXECUTE 'CREATE SCHEMA cm_analytics';
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS cm_analytics.cm_team_captures (
    event_id integer NOT NULL,
    capture_sha256 text NOT NULL,
    owner_key text NOT NULL,
    captured_at timestamp with time zone NOT NULL,
    ingested_at timestamp with time zone DEFAULT now() NOT NULL,
    source_name text NOT NULL,
    payload jsonb NOT NULL,
    archived_at timestamp with time zone,
    CONSTRAINT cm_team_captures_pkey PRIMARY KEY (event_id, capture_sha256),
    CONSTRAINT cm_team_captures_capture_sha256_check CHECK (capture_sha256 ~ '^[a-f0-9]{64}$'),
    CONSTRAINT cm_team_captures_event_id_check CHECK (event_id > 0)
);

CREATE INDEX IF NOT EXISTS cm_team_captures_cutoff
    ON cm_analytics.cm_team_captures USING btree (event_id, ingested_at, captured_at);

CREATE INDEX IF NOT EXISTS cm_team_captures_owner_event_time
    ON cm_analytics.cm_team_captures USING btree (owner_key, event_id, captured_at DESC);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_daily_runs (
    campaign_id text NOT NULL,
    study_date date NOT NULL,
    state jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cm_daily_runs_pkey PRIMARY KEY (campaign_id, study_date),
    CONSTRAINT cm_daily_runs_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$')
);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_daily_priors (
    campaign_id text NOT NULL,
    study_date date NOT NULL,
    priors jsonb NOT NULL,
    snapshot_id text NOT NULL,
    CONSTRAINT cm_daily_priors_pkey PRIMARY KEY (campaign_id, study_date),
    CONSTRAINT cm_daily_priors_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$')
);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_selection_state (
    campaign_id text NOT NULL,
    campaign_start date NOT NULL,
    study_date date NOT NULL,
    policy_hash text NOT NULL,
    engine_identity text NOT NULL,
    state jsonb NOT NULL,
    CONSTRAINT cm_selection_state_pkey PRIMARY KEY (campaign_id, campaign_start, study_date),
    CONSTRAINT cm_selection_state_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$')
);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_known_teams (
    campaign_id text NOT NULL,
    viewer_id text NOT NULL,
    signature text NOT NULL,
    first_evaluated_at date NOT NULL,
    last_evaluated_at date NOT NULL,
    is_benched boolean DEFAULT false NOT NULL,
    benched_at date,
    reason text,
    evidence jsonb,
    team_data jsonb NOT NULL,
    builds_data jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cm_known_teams_pkey PRIMARY KEY (campaign_id, viewer_id, signature),
    CONSTRAINT cm_known_teams_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$'),
    CONSTRAINT cm_known_teams_check CHECK ((NOT is_benched) OR (benched_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_cm_known_teams_campaign_team_id
    ON cm_analytics.cm_known_teams USING btree (campaign_id, (team_data->>'teamId'), viewer_id);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_benched_teams (
    viewer_id text NOT NULL,
    signature text NOT NULL,
    benched_at date NOT NULL,
    reason text NOT NULL,
    evidence jsonb NOT NULL,
    team_data jsonb NOT NULL,
    builds_data jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    campaign_id text NOT NULL,
    CONSTRAINT cm_benched_teams_pkey PRIMARY KEY (campaign_id, viewer_id, signature),
    CONSTRAINT cm_benched_teams_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$')
);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_team_reviews (
    campaign_id text NOT NULL,
    viewer_id text NOT NULL,
    signature text NOT NULL,
    last_reviewed_at date NOT NULL,
    review_count integer DEFAULT 1 NOT NULL,
    decision jsonb NOT NULL,
    CONSTRAINT cm_team_reviews_pkey PRIMARY KEY (campaign_id, viewer_id, signature),
    CONSTRAINT cm_team_reviews_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$')
);

CREATE TABLE IF NOT EXISTS cm_analytics.simulation_snapshots (
    snapshot_id text NOT NULL,
    description text NOT NULL,
    base_input jsonb NOT NULL,
    source_manifest_sha256 text,
    public_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    enabled boolean DEFAULT false NOT NULL,
    CONSTRAINT simulation_snapshots_pkey PRIMARY KEY (snapshot_id),
    CONSTRAINT simulation_snapshots_base_input_check CHECK (jsonb_typeof(base_input) = 'object')
);

CREATE TABLE IF NOT EXISTS cm_analytics.simulation_builds (
    snapshot_id text NOT NULL,
    build_id text NOT NULL,
    input jsonb NOT NULL,
    popularity_score double precision NOT NULL,
    card_id integer NOT NULL,
    chara_id integer NOT NULL,
    running_style integer NOT NULL,
    display_name text DEFAULT ''::text NOT NULL,
    public_data jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT simulation_builds_pkey PRIMARY KEY (snapshot_id, build_id),
    CONSTRAINT simulation_builds_build_id_check CHECK (build_id ~ '^[a-f0-9]{64}$'),
    CONSTRAINT simulation_builds_input_check CHECK (jsonb_typeof(input) = 'object'),
    CONSTRAINT simulation_builds_snapshot_id_fkey
        FOREIGN KEY (snapshot_id) REFERENCES cm_analytics.simulation_snapshots(snapshot_id) ON DELETE RESTRICT
)
WITH (autovacuum_analyze_scale_factor = '0.005', autovacuum_analyze_threshold = '500');

CREATE TABLE IF NOT EXISTS cm_analytics.simulation_teams (
    snapshot_id text NOT NULL,
    team_id text NOT NULL,
    owner_key text NOT NULL,
    display_name text DEFAULT ''::text NOT NULL,
    member_build_ids text[] NOT NULL,
    member_card_ids integer[] NOT NULL,
    member_chara_ids integer[] NOT NULL,
    member_styles integer[] NOT NULL,
    search_document text DEFAULT ''::text NOT NULL,
    last_seen_at timestamp with time zone,
    evaluation_races integer DEFAULT 0 NOT NULL,
    team_wins integer DEFAULT 0 NOT NULL,
    member_wins integer[] DEFAULT ARRAY[0, 0, 0] NOT NULL,
    is_benched boolean DEFAULT false NOT NULL,
    bench_reason text,
    evaluation_snapshot_id text,
    is_new_today boolean DEFAULT false NOT NULL,
    is_historical boolean DEFAULT false NOT NULL,
    bench_date date,
    CONSTRAINT simulation_teams_pkey PRIMARY KEY (snapshot_id, team_id),
    CONSTRAINT simulation_teams_member_build_ids_check CHECK (cardinality(member_build_ids) = 3),
    CONSTRAINT simulation_teams_member_card_ids_check CHECK (cardinality(member_card_ids) = 3),
    CONSTRAINT simulation_teams_member_chara_ids_check CHECK (cardinality(member_chara_ids) = 3),
    CONSTRAINT simulation_teams_member_styles_check CHECK (cardinality(member_styles) = 3),
    CONSTRAINT simulation_teams_team_id_check CHECK (team_id ~ '^[a-f0-9]{64}$'),
    CONSTRAINT simulation_teams_snapshot_id_fkey
        FOREIGN KEY (snapshot_id) REFERENCES cm_analytics.simulation_snapshots(snapshot_id) ON DELETE RESTRICT
)
WITH (autovacuum_analyze_scale_factor = '0.005', autovacuum_analyze_threshold = '500');

CREATE INDEX IF NOT EXISTS idx_simulation_teams_member_cards
    ON cm_analytics.simulation_teams USING gin (member_card_ids);

CREATE INDEX IF NOT EXISTS idx_simulation_teams_member_charas
    ON cm_analytics.simulation_teams USING gin (member_chara_ids);

CREATE INDEX IF NOT EXISTS idx_simulation_teams_performance
    ON cm_analytics.simulation_teams USING btree (snapshot_id, team_wins DESC, evaluation_races DESC);

CREATE INDEX IF NOT EXISTS idx_simulation_teams_search_document
    ON cm_analytics.simulation_teams USING btree (snapshot_id, lower(search_document) text_pattern_ops);

CREATE INDEX IF NOT EXISTS idx_simulation_teams_snapshot_benched_owner
    ON cm_analytics.simulation_teams USING btree (snapshot_id, is_benched, owner_key);

CREATE INDEX IF NOT EXISTS idx_simulation_teams_snapshot_owner
    ON cm_analytics.simulation_teams USING btree (snapshot_id, owner_key);

CREATE TABLE IF NOT EXISTS cm_analytics.simulation_aggregate_payloads (
    snapshot_id text NOT NULL,
    aggregate_key text NOT NULL,
    payload jsonb NOT NULL,
    CONSTRAINT simulation_aggregate_payloads_pkey PRIMARY KEY (snapshot_id, aggregate_key),
    CONSTRAINT simulation_aggregate_payloads_payload_check CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT simulation_aggregate_payloads_snapshot_id_fkey
        FOREIGN KEY (snapshot_id) REFERENCES cm_analytics.simulation_snapshots(snapshot_id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_snapshot_owners (
    snapshot_id text NOT NULL,
    viewer_id text NOT NULL,
    owner_key text NOT NULL,
    CONSTRAINT cm_snapshot_owners_pkey PRIMARY KEY (snapshot_id, viewer_id, owner_key),
    CONSTRAINT cm_snapshot_owners_snapshot_id_fkey
        FOREIGN KEY (snapshot_id) REFERENCES cm_analytics.simulation_snapshots(snapshot_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_cm_snapshot_owners_snapshot_owner
    ON cm_analytics.cm_snapshot_owners USING btree (snapshot_id, owner_key);

CREATE TABLE IF NOT EXISTS cm_analytics.cm_campaign_keys (
    campaign_id text NOT NULL,
    team_id_key text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cm_campaign_keys_pkey PRIMARY KEY (campaign_id),
    CONSTRAINT cm_campaign_keys_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$'),
    CONSTRAINT cm_campaign_keys_key_check CHECK (team_id_key ~ '^[a-f0-9]{64}$')
);

CREATE TABLE IF NOT EXISTS cm_analytics.simulation_team_aliases (
    campaign_id text NOT NULL,
    alias_team_id text NOT NULL,
    canonical_team_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT simulation_team_aliases_pkey PRIMARY KEY (campaign_id, alias_team_id),
    CONSTRAINT simulation_team_aliases_campaign_id_check CHECK (campaign_id ~ '^[a-z0-9][a-z0-9_-]*$'),
    CONSTRAINT simulation_team_aliases_alias_check CHECK (alias_team_id ~ '^[a-f0-9]{64}$'),
    CONSTRAINT simulation_team_aliases_canonical_check CHECK (canonical_team_id ~ '^[a-f0-9]{64}$')
);

CREATE INDEX IF NOT EXISTS idx_simulation_team_aliases_canonical
    ON cm_analytics.simulation_team_aliases USING btree (campaign_id, canonical_team_id);

ALTER TABLE cm_analytics.cm_daily_priors
    DROP CONSTRAINT IF EXISTS cm_daily_priors_snapshot_id_fkey;
ALTER TABLE cm_analytics.cm_daily_priors
    ADD CONSTRAINT cm_daily_priors_snapshot_id_fkey
    FOREIGN KEY (snapshot_id) REFERENCES cm_analytics.simulation_snapshots(snapshot_id);

-- Grant least-privilege read access to cross-service consumers when their roles exist.
-- `honsemoe` (umamoe-backend) serves GET /api/v4/cm/teams and reads only the simulation
-- tables plus the viewer_id bridge tables (`cm_snapshot_owners`, `cm_known_teams`, `cm_daily_priors`).
-- `simdata_ro` (optional read-only role for umamoe-simdata-api) stays isolated to the
-- anonymized `simulation_*` tables. Neither role receives access to `cm_campaign_keys`.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        EXECUTE 'GRANT USAGE ON SCHEMA cm_analytics TO honsemoe';
        EXECUTE 'GRANT SELECT ON
            cm_analytics.simulation_snapshots,
            cm_analytics.simulation_teams,
            cm_analytics.simulation_builds,
            cm_analytics.simulation_team_aliases,
            cm_analytics.cm_snapshot_owners,
            cm_analytics.cm_known_teams,
            cm_analytics.cm_daily_priors
            TO honsemoe';
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'simdata_ro') THEN
        EXECUTE 'GRANT USAGE ON SCHEMA cm_analytics TO simdata_ro';
        EXECUTE 'GRANT SELECT ON
            cm_analytics.simulation_snapshots,
            cm_analytics.simulation_builds,
            cm_analytics.simulation_teams,
            cm_analytics.simulation_team_aliases,
            cm_analytics.simulation_aggregate_payloads
            TO simdata_ro';
    END IF;
END
$$;
