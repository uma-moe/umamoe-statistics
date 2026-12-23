WITH replay_regions AS (
    SELECT rr.account_id,
           CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
    FROM (
        SELECT DISTINCT account_id
        FROM race_replays
        WHERE race_kind IN ('cm', 'champions_meeting')
          AND cm_id IS NOT NULL AND cm_id > 0
          AND owner_overview IS NOT NULL
          AND owner_overview ? 'won'
    ) rr
    CROSS JOIN (VALUES ('global'), ('jp')) AS server(region)
    WHERE EXISTS (
        SELECT 1 FROM trainer_inventory_sync i
        WHERE i.account_id = rr.account_id AND i.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM trainer_loh_results l
        WHERE l.account_id = rr.account_id AND l.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM training_runs tr
        WHERE tr.account_id = rr.account_id AND tr.region = server.region
    ) OR EXISTS (
        SELECT 1 FROM trainer_play_rewards pr
        WHERE pr.account_id = rr.account_id AND pr.region = server.region
    )
    GROUP BY rr.account_id
), cm_sources AS (
    SELECT r.account_id, COALESCE(r.region, 'global') AS region, r.cm_id AS event_id
    FROM trainer_cm_event_summary r
    WHERE r.cm_id > 0
    UNION
    SELECT r.account_id, COALESCE(rr.region, 'global') AS region, r.cm_id AS event_id
    FROM race_replays r
    LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
    WHERE r.race_kind IN ('cm', 'champions_meeting')
      AND r.cm_id IS NOT NULL AND r.cm_id > 0
      AND r.owner_overview IS NOT NULL
      AND r.owner_overview->>'won' IN ('true', 'false')
), cm_eligible AS (
    SELECT DISTINCT r.region, r.event_id
    FROM cm_sources r
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE EXISTS (
          SELECT 1 FROM linked_accounts l
          WHERE l.account_id = r.account_id AND l.verification_status = 'verified'
      )
      AND COALESCE(s.allow_anon_aggregates, TRUE)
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
