CREATE TABLE IF NOT EXISTS community_stat_snapshots (
    name text PRIMARY KEY,
    refreshed_at timestamptz NOT NULL,
    payload jsonb NOT NULL
);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON community_stat_snapshots TO honsemoe;
    END IF;
END $$;
