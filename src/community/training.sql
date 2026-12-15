WITH samples AS (
    SELECT r.scenario_id AS group_id, spark.metric, r.run_mode AS mode, r.region,
           count(*) AS attempts, count(*) FILTER (WHERE spark.stars = '3') AS hits,
           count(DISTINCT r.account_id) AS trainers
    FROM training_runs r
    LEFT JOIN companion_sync_prefs prefs USING (account_id)
    LEFT JOIN user_privacy_settings privacy USING (account_id)
    CROSS JOIN LATERAL (VALUES
        ('blue', r.sparks->>'blue_stars'),
        ('pink', r.sparks->>'pink_stars')
    ) AS spark(metric, stars)
    WHERE r.status = 'completed' AND spark.stars IN ('1', '2', '3')
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(privacy.profile_hidden, FALSE)
      AND NOT COALESCE('companion_summary' = ANY(privacy.hidden_sections), FALSE)
    GROUP BY r.scenario_id, spark.metric, r.run_mode, r.region
    HAVING count(DISTINCT r.account_id) >= $1
)
INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
SELECT 'training-v1', now(), jsonb_build_object('community',
       COALESCE(jsonb_agg(samples ORDER BY group_id DESC, metric, mode, region), '[]'::jsonb))
FROM samples
ON CONFLICT (name) DO UPDATE SET refreshed_at = excluded.refreshed_at, payload = excluded.payload;
