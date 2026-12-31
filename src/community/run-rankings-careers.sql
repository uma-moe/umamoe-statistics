WITH eligible_runs AS (
    SELECT
        r.run_id,
        r.account_id,
        r.card_id,
        r.scenario_id,
        r.region,
        r.run_mode,
        r.rank_score::bigint AS score,
        r.share_id,
        r.turn_count,
        r.completed_at,
        COALESCE(
            r.extra->'final_stats',
            CASE
                WHEN r.speed IS NOT NULL OR r.stamina IS NOT NULL OR r.power IS NOT NULL
                     OR r.guts IS NOT NULL OR r.wit IS NOT NULL
                THEN jsonb_strip_nulls(jsonb_build_object(
                    'speed', r.speed,
                    'stamina', r.stamina,
                    'power', r.power,
                    'guts', r.guts,
                    'wit', r.wit
                ))
            END
        ) AS final_stats,
        COALESCE(r.extra->'deck', to_jsonb(r.deck_card_ids)) AS deck,
        r.deck_limit_breaks,
        r.talent_level,
        r.final_skill_ids,
        r.historical_log_score,
        r.historical_log_score_runs,
        r.current_log_score,
        r.log_score_locked_at,
        (
            NOT r.redact_trainer
            AND EXISTS (
                SELECT 1 FROM linked_accounts l
                WHERE l.account_id = r.account_id AND l.verification_status = 'verified'
            )
        ) AS claimed,
        (
            r.share_scope = 'full_replay'
            AND r.has_turn_log
            AND r.turn_count > 0
            AND r.run_mode = 'manual'
        ) AS full_log,
        NOT COALESCE('veterans' = ANY(p.hidden_sections), FALSE) AS veteran_visible
    FROM careers r
    LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
    WHERE r.status = 'completed'
      AND r.rank_score > 0
      AND r.visibility = 'public'
      AND COALESCE(s.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(p.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
      AND NOT COALESCE('companion_summary' = ANY(p.hidden_sections), FALSE)
), scoped AS (
    SELECT region AS scope_region, 0::int AS scope_scenario_id, e.*
    FROM eligible_runs e
    UNION ALL
    SELECT 'all'::varchar(16) AS scope_region, 0::int AS scope_scenario_id, e.*
    FROM eligible_runs e
    UNION ALL
    SELECT region AS scope_region, scenario_id AS scope_scenario_id, e.*
    FROM eligible_runs e
    WHERE e.scenario_id > 0
    UNION ALL
    SELECT 'all'::varchar(16) AS scope_region, scenario_id AS scope_scenario_id, e.*
    FROM eligible_runs e
    WHERE e.scenario_id > 0
), best AS (
    SELECT DISTINCT ON (scope_region, run_mode, scope_scenario_id, account_id) *
    FROM scoped
    ORDER BY scope_region, run_mode, scope_scenario_id, account_id, score DESC, completed_at ASC, run_id
), ranked AS (
    SELECT
        b.scope_region,
        b.run_mode,
        b.scope_scenario_id,
        b.account_id,
        RANK() OVER (PARTITION BY b.scope_region, b.run_mode, b.scope_scenario_id ORDER BY b.score DESC)::bigint AS position,
        COUNT(*) OVER (PARTITION BY b.scope_region, b.run_mode, b.scope_scenario_id)::bigint AS total,
        b.claimed,
        CASE WHEN b.claimed THEN t.name END AS trainer_name,
        b.run_id,
        b.card_id,
        b.scenario_id,
        b.region,
        b.score,
        CASE WHEN b.claimed THEN b.share_id END AS share_id,
        (b.claimed AND b.full_log) AS full_log,
        CASE WHEN b.claimed THEN b.turn_count END AS turn_count,
        CASE WHEN b.claimed THEN b.completed_at END AS completed_at,
        CASE WHEN b.claimed THEN b.final_stats END AS final_stats,
        CASE WHEN b.claimed THEN b.deck END AS deck,
        CASE WHEN b.claimed AND b.full_log AND b.veteran_visible THEN b.talent_level END AS talent_level,
        CASE WHEN b.claimed AND b.full_log AND b.veteran_visible THEN b.final_skill_ids END AS final_skill_ids,
        b.historical_log_score,
        b.historical_log_score_runs,
        b.current_log_score,
        b.log_score_locked_at
    FROM best b
    LEFT JOIN trainer t ON b.claimed AND t.account_id = b.account_id
), upserted AS (
    INSERT INTO companion_public_best_runs (
        scope_region, run_mode, scope_scenario_id, account_id,
        position, total, claimed, trainer_name,
        run_id, card_id, scenario_id, region, score, share_id,
        full_log, turn_count, completed_at, final_stats, deck,
        talent_level, final_skill_ids,
        historical_log_score, historical_log_score_runs, current_log_score, log_score_locked_at,
        refreshed_at
    )
    SELECT
        scope_region, run_mode, scope_scenario_id, account_id,
        position, total, claimed, trainer_name,
        run_id, card_id, scenario_id, region, score, share_id,
        full_log, turn_count, completed_at, final_stats, deck,
        talent_level, final_skill_ids,
        historical_log_score, historical_log_score_runs, current_log_score, log_score_locked_at,
        now()
    FROM ranked
    ON CONFLICT (scope_region, run_mode, scope_scenario_id, account_id) DO UPDATE SET
        position = excluded.position,
        total = excluded.total,
        claimed = excluded.claimed,
        trainer_name = excluded.trainer_name,
        run_id = excluded.run_id,
        card_id = excluded.card_id,
        scenario_id = excluded.scenario_id,
        region = excluded.region,
        score = excluded.score,
        share_id = excluded.share_id,
        full_log = excluded.full_log,
        turn_count = excluded.turn_count,
        completed_at = excluded.completed_at,
        final_stats = excluded.final_stats,
        deck = excluded.deck,
        talent_level = excluded.talent_level,
        final_skill_ids = excluded.final_skill_ids,
        historical_log_score = excluded.historical_log_score,
        historical_log_score_runs = excluded.historical_log_score_runs,
        current_log_score = excluded.current_log_score,
        log_score_locked_at = excluded.log_score_locked_at,
        refreshed_at = excluded.refreshed_at
    RETURNING scope_region, run_mode, scope_scenario_id, account_id
)
DELETE FROM companion_public_best_runs existing
WHERE NOT EXISTS (
    SELECT 1 FROM upserted u
    WHERE u.scope_region = existing.scope_region
      AND u.run_mode = existing.run_mode
      AND u.scope_scenario_id = existing.scope_scenario_id
      AND u.account_id = existing.account_id
);
