WITH standings AS (
    SELECT COALESCE(r.region, 'global') AS region, r.cm_id AS event,
           COALESCE(trim((array_agg(r.league ORDER BY r.round_no DESC))[1]), '') AS league,
           sum(r.wins)::double precision AS wins,
           (sum(r.wins) + sum(r.losses))::double precision AS races
    FROM trainer_cm_results_with_region r
    LEFT JOIN companion_sync_prefs prefs USING (account_id)
    LEFT JOIN user_privacy_settings privacy USING (account_id)
    WHERE r.cm_id > 0
      AND EXISTS (
          SELECT 1 FROM linked_accounts linked
          WHERE linked.account_id = r.account_id AND linked.verification_status = 'verified'
      )
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(privacy.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(privacy.hidden_sections), FALSE)
      AND NOT COALESCE('cm_results' = ANY(privacy.hidden_sections), FALSE)
    GROUP BY COALESCE(r.region, 'global'), r.cm_id, r.account_id
    HAVING bool_and(r.wins >= 0 AND r.losses >= 0)
       AND sum(r.wins) + sum(r.losses) BETWEEN 1 AND 81
), scores AS (
    -- The lower 95% Wilson bound rewards sustained wins over short streaks.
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
