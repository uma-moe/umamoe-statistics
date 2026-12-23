WITH eligible_accounts AS (
    SELECT
        a.account_id,
        a.title_count::bigint AS titles,
        a.trophy_count::bigint AS trophies,
        (a.title_count + a.trophy_count)::bigint AS awards,
        a.completionist_count::bigint AS completionists,
        a.completionist_trainee_ids,
        EXISTS (
            SELECT 1 FROM linked_accounts l
            WHERE l.account_id = a.account_id AND l.verification_status = 'verified'
        ) AS claimed
    FROM trainer_award_summary a
    LEFT JOIN user_privacy_settings p ON p.account_id = a.account_id
    LEFT JOIN companion_sync_prefs s ON s.account_id = a.account_id
    WHERE COALESCE(s.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(p.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
      AND NOT COALESCE('achievements' = ANY(p.hidden_sections), FALSE)
), boards AS (
    SELECT 'awards'::varchar(24) AS board, account_id, claimed, awards AS score,
           titles, trophies, NULL::int[] AS completionist_trainee_ids
    FROM eligible_accounts WHERE awards > 0
    UNION ALL
    SELECT 'titles'::varchar(24), account_id, claimed, titles AS score,
           titles, trophies, NULL::int[]
    FROM eligible_accounts WHERE titles > 0
    UNION ALL
    SELECT 'trophies'::varchar(24), account_id, claimed, trophies AS score,
           titles, trophies, NULL::int[]
    FROM eligible_accounts WHERE trophies > 0
    UNION ALL
    SELECT 'completionists'::varchar(24), account_id, claimed, completionists AS score,
           titles, trophies, completionist_trainee_ids
    FROM eligible_accounts WHERE completionists > 0
), ranked AS (
    SELECT
        b.board,
        b.account_id,
        RANK() OVER (PARTITION BY b.board ORDER BY b.score DESC)::bigint AS position,
        COUNT(*) OVER (PARTITION BY b.board)::bigint AS total,
        b.claimed,
        CASE WHEN b.claimed THEN t.name END AS trainer_name,
        b.score,
        b.titles,
        b.trophies,
        CASE WHEN b.claimed THEN b.completionist_trainee_ids END AS completionist_trainee_ids
    FROM boards b
    LEFT JOIN trainer t ON b.claimed AND t.account_id = b.account_id
), upserted AS (
    INSERT INTO companion_award_rankings (
        board, account_id, position, total, claimed, trainer_name,
        score, titles, trophies, completionist_trainee_ids, refreshed_at
    )
    SELECT
        board, account_id, position, total, claimed, trainer_name,
        score, titles, trophies, completionist_trainee_ids, now()
    FROM ranked
    ON CONFLICT (board, account_id) DO UPDATE SET
        position = excluded.position,
        total = excluded.total,
        claimed = excluded.claimed,
        trainer_name = excluded.trainer_name,
        score = excluded.score,
        titles = excluded.titles,
        trophies = excluded.trophies,
        completionist_trainee_ids = excluded.completionist_trainee_ids,
        refreshed_at = excluded.refreshed_at
    RETURNING board, account_id
)
DELETE FROM companion_award_rankings existing
WHERE NOT EXISTS (
    SELECT 1 FROM upserted u
    WHERE u.board = existing.board AND u.account_id = existing.account_id
);
