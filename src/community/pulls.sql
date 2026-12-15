WITH eligible AS MATERIALIZED (
    SELECT p.account_id, p.banner_id, p.gacha_type, p.rarity, p.pulled_at, p.is_free
    FROM trainer_gacha_pulls p
    LEFT JOIN companion_sync_prefs prefs USING (account_id)
    LEFT JOIN user_privacy_settings privacy USING (account_id)
    WHERE p.gacha_type IN ('character', 'support') AND p.banner_id > 0
      AND p.pulled_at <= now()
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(privacy.profile_hidden, FALSE)
      AND NOT COALESCE('companion_summary' = ANY(privacy.hidden_sections), FALSE)
), monthly AS (
    SELECT to_char(pulled_at AT TIME ZONE 'UTC', 'YYYY-MM') AS month, banner_id, gacha_type,
           count(*) AS pulls, count(*) FILTER (WHERE is_free) AS free_pulls,
           count(DISTINCT account_id) AS trainers
    FROM eligible
    GROUP BY 1, 2, 3
    HAVING count(DISTINCT account_id) >= $1
), windows(recent) AS (
    VALUES (false), (true)
), banners AS (
    SELECT recent, banner_id AS group_id, gacha_type AS metric, count(*) AS attempts,
           count(*) FILTER (WHERE rarity = 3) AS hits,
           count(*) FILTER (WHERE rarity = 2) AS second_hits,
           count(DISTINCT account_id) AS trainers
    FROM eligible CROSS JOIN windows
    WHERE rarity IN (1, 2, 3) AND (NOT recent OR pulled_at >= now() - interval '720 hours')
    GROUP BY recent, banner_id, gacha_type
    HAVING count(DISTINCT account_id) >= $1
), counts AS (
    -- Pool only publishable banners, weighting every pull equally.
    SELECT * FROM banners
    UNION ALL
    SELECT recent, NULL, COALESCE(metric, 'all'), sum(attempts)::bigint, sum(hits)::bigint,
           sum(second_hits)::bigint, NULL
    FROM banners
    GROUP BY GROUPING SETS ((recent, metric), (recent))
), rates AS (
    SELECT recent, group_id, metric, trainers,
           jsonb_build_object(
               'attempts', attempts, 'hits', hits, 'second_hits', second_hits,
               'odds', jsonb_build_object(
                   'high', hits::float8 / attempts,
                   'middle', second_hits::float8 / attempts,
                   'low', (attempts - hits - second_hits)::float8 / attempts,
                   'average', 1 + (2 * hits + second_hits)::float8 / attempts
               )
           ) AS stats
    FROM counts
), comparisons AS (
    SELECT recent, jsonb_build_object(
        'community', COALESCE(jsonb_agg(stats || jsonb_build_object(
            'group_id', group_id, 'metric', metric, 'mode', '', 'region', '', 'trainers', trainers
        ) ORDER BY group_id DESC, metric) FILTER (WHERE group_id IS NOT NULL), '[]'::jsonb),
        'community_totals', COALESCE(jsonb_object_agg(metric, stats)
            FILTER (WHERE metric IS NOT NULL AND group_id IS NULL), '{}'::jsonb)
    ) AS payload
    FROM windows LEFT JOIN rates USING (recent)
    GROUP BY recent
)
INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
SELECT 'pulls-v1', now(), lifetime.payload || jsonb_build_object('last_30_days', rolling.payload)
FROM comparisons lifetime CROSS JOIN comparisons rolling
WHERE NOT lifetime.recent AND rolling.recent
UNION ALL
SELECT 'activity-v1', now(), COALESCE(jsonb_agg(monthly ORDER BY month, banner_id, gacha_type), '[]'::jsonb)
FROM monthly
ON CONFLICT (name) DO UPDATE SET refreshed_at = excluded.refreshed_at, payload = excluded.payload;
