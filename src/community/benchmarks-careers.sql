, samples AS (
    SELECT r.region, r.run_mode, r.scenario_id, r.card_id, r.account_id, r.rank_score,
           r.blue_stars::text AS blue, r.pink_stars::text AS pink,
           CASE
               WHEN r.speed IS NOT NULL AND r.stamina IS NOT NULL AND r.power IS NOT NULL
                    AND r.guts IS NOT NULL AND r.wit IS NOT NULL
                    AND r.speed >= 0 AND r.stamina >= 0 AND r.power >= 0
                    AND r.guts >= 0 AND r.wit >= 0
               THEN ARRAY[r.speed::integer, r.stamina::integer, r.power::integer, r.guts::integer, r.wit::integer]
           END AS final_stats,
           CASE
               WHEN r.speed IS NOT NULL AND r.stamina IS NOT NULL AND r.power IS NOT NULL
                    AND r.guts IS NOT NULL AND r.wit IS NOT NULL
                    AND r.speed >= 0 AND r.stamina >= 0 AND r.power >= 0
                    AND r.guts >= 0 AND r.wit >= 0
               THEN (r.speed::integer + r.stamina::integer + r.power::integer + r.guts::integer + r.wit::integer)::bigint
           END AS total,
           priced.cost
    FROM public_runs r
    LEFT JOIN unnest($2::text[], $3::integer[]) AS priced(run_key, cost) ON priced.run_key = r.run_id::text
), distributions AS (
    SELECT region, run_mode, scenario_id, card_id,
           count(DISTINCT account_id) AS trainers, count(*) AS runs,
           percentile_disc($4::float8[]) WITHIN GROUP (ORDER BY rank_score) AS scores,
           count(DISTINCT account_id) FILTER (WHERE total IS NOT NULL) >= $1 AS show_stats,
           count(total) AS stat_samples,
           percentile_disc($4) WITHIN GROUP (ORDER BY final_stats[1]) AS speed,
           percentile_disc($4) WITHIN GROUP (ORDER BY final_stats[2]) AS stamina,
           percentile_disc($4) WITHIN GROUP (ORDER BY final_stats[3]) AS power,
           percentile_disc($4) WITHIN GROUP (ORDER BY final_stats[4]) AS guts,
           percentile_disc($4) WITHIN GROUP (ORDER BY final_stats[5]) AS wit,
           percentile_disc($4) WITHIN GROUP (ORDER BY total) AS total_stats,
           count(DISTINCT account_id) FILTER (WHERE cost IS NOT NULL) >= $1 AS show_sp,
           count(cost) AS effective_sp_samples,
           percentile_disc($4) WITHIN GROUP (ORDER BY cost) AS effective_sp,
           count(DISTINCT account_id) FILTER (WHERE blue IN ('1','2','3')) >= $1 AS show_blue,
           count(*) FILTER (WHERE blue = '3') AS blue,
           count(*) FILTER (WHERE blue IN ('1','2','3')) AS blue_total,
           count(DISTINCT account_id) FILTER (WHERE pink IN ('1','2','3')) >= $1 AS show_pink,
           count(*) FILTER (WHERE pink = '3') AS pink,
           count(*) FILTER (WHERE pink IN ('1','2','3')) AS pink_total
    FROM samples
    GROUP BY region, run_mode, scenario_id, GROUPING SETS ((), (card_id))
    HAVING count(DISTINCT account_id) >= $1 AND (grouping(card_id) = 1 OR card_id > 0)
), cohorts AS (
    SELECT region, run_mode, scenario_id, card_id, trainers, runs, scores,
           CASE WHEN show_stats THEN stat_samples ELSE 0 END AS stat_samples,
           CASE WHEN show_stats THEN speed END AS speed,
           CASE WHEN show_stats THEN stamina END AS stamina,
           CASE WHEN show_stats THEN power END AS power,
           CASE WHEN show_stats THEN guts END AS guts,
           CASE WHEN show_stats THEN wit END AS wit,
           CASE WHEN show_stats THEN total_stats END AS total_stats,
           CASE WHEN show_stats THEN total_stats[3] END AS median_stats,
           CASE WHEN show_sp THEN effective_sp_samples ELSE 0 END AS effective_sp_samples,
           CASE WHEN show_sp THEN effective_sp END AS effective_sp,
           CASE WHEN show_blue THEN blue ELSE 0 END AS blue,
           CASE WHEN show_blue THEN blue_total ELSE 0 END AS blue_total,
           CASE WHEN show_pink THEN pink ELSE 0 END AS pink,
           CASE WHEN show_pink THEN pink_total ELSE 0 END AS pink_total
    FROM distributions
), scopes AS (
    SELECT * FROM (VALUES ('global'), ('jp')) AS regions(region)
    CROSS JOIN (VALUES ('manual'), ('independent')) AS modes(run_mode)
)
INSERT INTO community_stat_snapshots (name, refreshed_at, payload)
SELECT 'training-benchmarks-v1:' || region || ':' || run_mode, now(),
       COALESCE(jsonb_agg(to_jsonb(c) - 'region' - 'run_mode'
           ORDER BY scenario_id, card_id IS NOT NULL, runs DESC, card_id)
           FILTER (WHERE c.scenario_id IS NOT NULL), '[]'::jsonb)
FROM scopes LEFT JOIN cohorts c USING (region, run_mode)
GROUP BY region, run_mode
ON CONFLICT (name) DO UPDATE SET refreshed_at = excluded.refreshed_at, payload = excluded.payload;
