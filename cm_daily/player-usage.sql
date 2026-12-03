WITH ranked AS (
            SELECT t.*, row_number() OVER (PARTITION BY t.owner_key ORDER BY
                t.team_wins::double precision / NULLIF(t.evaluation_races, 0) DESC NULLS LAST,
                t.evaluation_races DESC, t.team_id) AS owner_rank
            FROM simulation_teams t JOIN simulation_snapshots s USING (snapshot_id)
            WHERE t.snapshot_id = $1 AND NOT t.is_benched AND NOT t.is_historical
        ), selected AS MATERIALIZED (
            SELECT * FROM ranked WHERE owner_rank = 1
        ) , roster AS MATERIALIZED (
            SELECT owner_key, member_card_ids[i] AS card, member_chara_ids[i] AS chara,
                member_styles[i] AS style, member_build_ids[i] AS build_id,
                array_to_string(ARRAY(SELECT unnest(member_styles) ORDER BY 1), '-') AS archetype
            FROM selected CROSS JOIN LATERAL generate_subscripts(member_card_ids, 1) AS member(i)
        ), members AS (
            SELECT DISTINCT owner_key, member_card_ids[i] AS card,
                member_chara_ids[i] AS chara, member_styles[i] AS style
            FROM selected CROSS JOIN LATERAL generate_subscripts(member_card_ids, 1) AS member(i)
        ), counts AS (
            SELECT card, chara, style, count(*)::int AS players FROM members GROUP BY card, chara, style
        ), skill_members AS MATERIALIZED (
            SELECT DISTINCT r.owner_key, coalesce(v.canonical, (skill->>0)::int) AS id,
                CASE WHEN (b.public_data->>'racingStyle')::int = 1
                    AND EXISTS (SELECT 1 FROM jsonb_array_elements(b.public_data->'skills') learned WHERE (learned->>0)::int=202051)
                    THEN 5 ELSE (b.public_data->>'racingStyle')::int END AS style
            FROM roster r JOIN simulation_builds b ON b.snapshot_id=$1 AND b.build_id=r.build_id
            CROSS JOIN LATERAL jsonb_array_elements(b.public_data->'skills') skill
            LEFT JOIN (
                SELECT key::int AS canonical, value::int AS variant
                FROM simulation_aggregate_payloads a
                CROSS JOIN LATERAL jsonb_each(a.payload->'variants') groups(key, variants)
                CROSS JOIN LATERAL jsonb_array_elements_text(variants) variants(value)
                WHERE a.snapshot_id=$1 AND a.aggregate_key='skill-overview'
            ) v ON v.variant=(skill->>0)::int
        ), totals AS (
            SELECT count(*)::int AS total_players FROM selected
        )
        SELECT counts.*, totals.total_players,
            CASE WHEN row_number() OVER (ORDER BY counts.card, counts.style) = 1 THEN jsonb_build_object(
                'archetypes', (SELECT coalesce(jsonb_object_agg(archetype, players), '{}'::jsonb) FROM (
                    SELECT archetype, count(DISTINCT owner_key) AS players FROM roster GROUP BY archetype) a),
                'contexts', (SELECT coalesce(jsonb_object_agg(key, players), '{}'::jsonb) FROM (
                    SELECT card || ':' || style || '/' || archetype AS key, count(DISTINCT owner_key) AS players
                    FROM roster GROUP BY card, style, archetype) c),
                'skills', (SELECT coalesce(jsonb_agg(k), '[]'::jsonb) FROM (
                    SELECT id, coalesce(style, 0) AS style, count(DISTINCT owner_key)::int AS players
                    FROM skill_members GROUP BY GROUPING SETS ((id, style), (id))) k)
            ) END AS cohort
        FROM totals LEFT JOIN counts ON TRUE
        ORDER BY card, style
