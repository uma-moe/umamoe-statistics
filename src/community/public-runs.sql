WITH public_runs AS (
    SELECT r.*,
           NOT COALESCE('veterans' = ANY(privacy.hidden_sections), FALSE) AS visible_veterans
    FROM training_runs r
    LEFT JOIN companion_sync_prefs prefs USING (account_id)
    LEFT JOIN user_privacy_settings privacy USING (account_id)
    WHERE r.status = 'completed' AND r.rank_score > 0 AND r.scenario_id > 0
      AND r.visibility = 'public' AND r.share_id IS NOT NULL AND r.share_id <> ''
      AND COALESCE(prefs.allow_anon_aggregates, TRUE)
      AND NOT COALESCE(privacy.profile_hidden, FALSE)
      AND NOT COALESCE('leaderboards' = ANY(privacy.hidden_sections), FALSE)
      AND NOT COALESCE('companion_summary' = ANY(privacy.hidden_sections), FALSE)
)
