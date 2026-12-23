WITH scores AS (
    SELECT r.scenario_id, count(*)::bigint AS sample_runs,
           percentile_disc(ARRAY(
               SELECT p::double precision / 100 FROM generate_series(0, 100) p ORDER BY p
           )) WITHIN GROUP (ORDER BY r.rank_score) AS rating_cutoffs
    FROM training_runs r
    LEFT JOIN companion_sync_prefs prefs USING (account_id)
    LEFT JOIN user_privacy_settings privacy USING (account_id)
    WHERE r.status = 'completed' AND r.rank_score > 0 AND r.scenario_id > 0
      AND r.visibility = 'public' AND r.share_id IS NOT NULL AND r.share_id <> ''
      AND EXISTS (
          SELECT 1 FROM linked_accounts linked
          WHERE linked.account_id = r.account_id AND linked.verification_status = 'verified'
      )
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(privacy.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(privacy.hidden_sections), FALSE)
      AND NOT COALESCE('companion_summary' = ANY(privacy.hidden_sections), FALSE)
    GROUP BY r.scenario_id
    HAVING count(DISTINCT r.account_id) >= $1
), scenarios AS (
    SELECT scenario_id, sample_runs,
           -- PostgreSQL arrays start at one, with P0 in the first position.
           jsonb_build_object(
               'p10', rating_cutoffs[11], 'p25', rating_cutoffs[26], 'p50', rating_cutoffs[51],
               'p75', rating_cutoffs[76], 'p90', rating_cutoffs[91], 'p95', rating_cutoffs[96],
               'p99', rating_cutoffs[100]
           ) AS score_percentiles,
           rating_cutoffs, '[]'::jsonb AS turn_curves
    FROM scores
), snapshot AS (
    INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
    SELECT 'log-scores-v1', ($3::text)::timestamptz, jsonb_build_object(
        'schema_version', 1,
        'study_date', $2::text,
        'calculated_at', to_char((($3::text)::timestamptz) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
        'freeze_utc_hour', $4::int,
        'scenarios', COALESCE(jsonb_agg(scenarios ORDER BY scenario_id), '[]'::jsonb)
    )
    FROM scenarios
    ON CONFLICT (name) DO UPDATE SET refreshed_at = excluded.refreshed_at, payload = excluded.payload
)
SELECT scenario_id, sample_runs, rating_cutoffs
FROM scores
ORDER BY scenario_id;
