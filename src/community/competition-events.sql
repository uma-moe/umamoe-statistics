WITH cm_eligible AS (
    SELECT DISTINCT COALESCE(r.region, 'global') AS region, r.cm_id AS event_id
    FROM trainer_cm_event_summary r
    LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE r.cm_id > 0
      AND EXISTS (
          SELECT 1 FROM linked_accounts l
          WHERE l.account_id = r.account_id AND l.verification_status = 'verified'
      )
      AND COALESCE(s.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(p.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
      AND NOT COALESCE('cm_results' = ANY(p.hidden_sections), FALSE)
), loh_eligible AS (
    SELECT DISTINCT COALESCE(r.region, 'global') AS region, r.heroes_id AS event_id
    FROM trainer_loh_results r
    LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE r.heroes_id > 0
      AND EXISTS (
          SELECT 1 FROM linked_accounts l
          WHERE l.account_id = r.account_id AND l.verification_status = 'verified'
      )
      AND COALESCE(s.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(p.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
      AND NOT COALESCE('loh_results' = ANY(p.hidden_sections), FALSE)
)
INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
VALUES (
    'competition-events-v1',
    now(),
    jsonb_build_object(
        'cm', jsonb_build_object(
            'all', COALESCE((SELECT jsonb_agg(event_id ORDER BY event_id DESC) FROM (SELECT DISTINCT event_id FROM cm_eligible) t), '[]'::jsonb),
            'global', COALESCE((SELECT jsonb_agg(event_id ORDER BY event_id DESC) FROM cm_eligible WHERE region = 'global'), '[]'::jsonb),
            'jp', COALESCE((SELECT jsonb_agg(event_id ORDER BY event_id DESC) FROM cm_eligible WHERE region = 'jp'), '[]'::jsonb)
        ),
        'loh', jsonb_build_object(
            'all', COALESCE((SELECT jsonb_agg(event_id ORDER BY event_id DESC) FROM (SELECT DISTINCT event_id FROM loh_eligible) t), '[]'::jsonb),
            'global', COALESCE((SELECT jsonb_agg(event_id ORDER BY event_id DESC) FROM loh_eligible WHERE region = 'global'), '[]'::jsonb),
            'jp', COALESCE((SELECT jsonb_agg(event_id ORDER BY event_id DESC) FROM loh_eligible WHERE region = 'jp'), '[]'::jsonb)
        )
    )
)
ON CONFLICT (name) DO UPDATE SET
    refreshed_at = excluded.refreshed_at,
    payload = excluded.payload;
