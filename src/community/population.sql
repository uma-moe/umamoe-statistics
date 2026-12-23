WITH privacy_filter AS (
    SELECT account_id, profile_hidden, hidden_sections
    FROM user_privacy_settings
), prefs_filter AS (
    SELECT account_id, allow_anon_aggregates
    FROM companion_sync_prefs
), raw_items AS (
    SELECT 'title'::text AS kind, 'all'::text AS region, a.account_id, a.item_id AS group_item, TRUE AS is_award
    FROM trainer_achievements a
    WHERE a.kind = 'title' AND a.item_id > 0
    UNION ALL
    SELECT 'trophy'::text, 'all'::text, a.account_id, a.item_id, TRUE
    FROM trainer_achievements a
    WHERE a.kind = 'trophy' AND a.item_id > 0
    UNION ALL
    SELECT 'mission'::text, 'all'::text, a.account_id,
           CASE
               WHEN CASE
                   WHEN a.meta_json ? 'completed' THEN a.meta_json->>'completed' = 'true'
                   ELSE NOT (a.meta_json ? 'progress')
               END THEN a.item_id
           END AS group_item,
           TRUE
    FROM trainer_achievements a
    WHERE a.kind = 'achievement' AND a.meta_json->>'category' = 'mission' AND a.item_id > 0
    UNION ALL
    SELECT 'trainee'::text, t.region, t.account_id, t.card_id, FALSE
    FROM trainer_trainees t
    WHERE t.card_id > 0 AND t.region IN ('global', 'jp')
    UNION ALL
    SELECT 'support'::text, s.region, s.account_id, s.support_card_id, FALSE
    FROM trainer_support_roster s
    WHERE s.support_card_id > 0 AND s.region IN ('global', 'jp')
), eligible AS (
    SELECT r.kind, r.region, r.account_id, r.group_item
    FROM raw_items r
    LEFT JOIN prefs_filter p USING (account_id)
    LEFT JOIN privacy_filter u USING (account_id)
    WHERE COALESCE(p.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(u.profile_hidden, FALSE)
      AND (NOT r.is_award OR NOT COALESCE('achievements' = ANY(u.hidden_sections), FALSE))
), totals AS (
    SELECT kind, region, COUNT(DISTINCT account_id)::bigint AS trainers
    FROM eligible
    GROUP BY kind, region
), item_counts AS (
    SELECT kind, region, group_item AS item_id, COUNT(DISTINCT account_id)::bigint AS cnt
    FROM eligible
    WHERE group_item IS NOT NULL
    GROUP BY kind, region, group_item
), scopes(kind, region) AS (
    VALUES
        ('title', 'all'),
        ('trophy', 'all'),
        ('mission', 'all'),
        ('trainee', 'global'),
        ('trainee', 'jp'),
        ('support', 'global'),
        ('support', 'jp')
), assembled AS (
    SELECT
        s.kind,
        s.region,
        CASE WHEN COALESCE(t.trainers, 0) >= $1 THEN t.trainers END AS trainers,
        CASE
            WHEN COALESCE(t.trainers, 0) >= $1 THEN COALESCE(
                (
                    SELECT jsonb_object_agg(ic.item_id::text, ic.cnt ORDER BY ic.item_id)
                    FROM item_counts ic
                    WHERE ic.kind = s.kind AND ic.region = s.region
                ),
                '{}'::jsonb
            )
            ELSE '{}'::jsonb
        END AS owners
    FROM scopes s
    LEFT JOIN totals t ON t.kind = s.kind AND t.region = s.region
)
INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
SELECT
    'population-v1:' || kind || ':' || region,
    now(),
    jsonb_build_object('trainers', trainers, 'owners', owners)
FROM assembled
ON CONFLICT (name) DO UPDATE SET
    refreshed_at = excluded.refreshed_at,
    payload = excluded.payload;
