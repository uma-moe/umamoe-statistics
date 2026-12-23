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
), result_standings AS (
    SELECT COALESCE(r.region, 'global') AS region, r.cm_id AS event,
           COALESCE(trim((array_agg(r.league ORDER BY r.round_no DESC))[1]), '') AS league,
           sum(r.wins)::double precision AS wins,
           (sum(r.wins) + sum(r.losses))::double precision AS races
    FROM trainer_cm_results_with_region r
    LEFT JOIN companion_sync_prefs prefs USING (account_id)
    WHERE r.cm_id > 0
      AND EXISTS (
          SELECT 1 FROM linked_accounts linked
          WHERE linked.account_id = r.account_id AND linked.verification_status = 'verified'
      )
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
    GROUP BY COALESCE(r.region, 'global'), r.cm_id, r.account_id
    HAVING bool_and(r.wins >= 0 AND r.losses >= 0)
       AND sum(r.wins) + sum(r.losses) BETWEEN 1 AND 81
), replay_standings AS (
    SELECT COALESCE(rr.region, 'global') AS region, r.cm_id AS event,
           ''::text AS league,
           COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'true')::double precision AS wins,
           COUNT(*) FILTER (WHERE r.owner_overview->>'won' IN ('true', 'false'))::double precision AS races
    FROM race_replays r
    LEFT JOIN replay_regions rr ON rr.account_id = r.account_id
    LEFT JOIN companion_sync_prefs prefs ON prefs.account_id = r.account_id
    WHERE r.race_kind IN ('cm', 'champions_meeting')
      AND r.cm_id IS NOT NULL AND r.cm_id > 0
      AND r.owner_overview IS NOT NULL
      AND r.owner_overview ? 'won'
      AND EXISTS (
          SELECT 1 FROM linked_accounts linked
          WHERE linked.account_id = r.account_id AND linked.verification_status = 'verified'
      )
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
      AND NOT EXISTS (
          SELECT 1 FROM trainer_cm_results_with_region t
          WHERE t.account_id = r.account_id AND t.cm_id = r.cm_id
      )
    GROUP BY COALESCE(rr.region, 'global'), r.cm_id, r.account_id
    HAVING COUNT(*) FILTER (WHERE r.owner_overview->>'won' IN ('true', 'false')) BETWEEN 1 AND 81
), standings AS (
    SELECT region, event, league, wins, races FROM result_standings
    UNION ALL
    SELECT region, event, league, wins, races FROM replay_standings
), scores AS (
    SELECT region, event, league,
           round(1000000 * greatest(0,
               (wins + z * z / 2 - z * sqrt(wins * (1 - wins / races) + z * z / 4))
               / (races + z * z)
           ))::integer AS score
    FROM standings
    CROSS JOIN (VALUES (1.96::double precision)) AS confidence(z)
), events AS (
    SELECT region, event, league, count(*) AS sample_trainers,
           percentile_disc(ARRAY(
               SELECT p::double precision / 100 FROM generate_series(0, 100) p ORDER BY p
           )) WITHIN GROUP (ORDER BY score) AS cutoffs
    FROM scores
    GROUP BY region, event, league
    HAVING count(*) >= $1
)
INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
SELECT 'cm-scores-v1', now(), jsonb_build_object(
    'schema_version', 1,
    'events', COALESCE(jsonb_agg(events ORDER BY region, event, league), '[]'::jsonb)
)
FROM events
ON CONFLICT (name) DO UPDATE SET refreshed_at = excluded.refreshed_at, payload = excluded.payload;
