-- Only discoverable full replays can draw on another record for their final skills.
SELECT r.share_id, v.skill_array
FROM public_runs r
JOIN veteran_characters v ON v.account_id = r.account_id AND v.trained_chara_id = r.trained_chara_id
    AND v.card_id = r.card_id AND v.scenario_id = r.scenario_id
    AND (v.rank_score IS NULL OR v.rank_score = r.rank_score)
WHERE r.share_scope = 'full_replay' AND NOT r.redact_trainer
  AND r.run_mode = 'manual' AND r.has_turn_log AND r.turn_count > 0
  AND r.visible_veterans AND r.trained_chara_id > 0 AND r.card_id > 0
  AND EXISTS (
      SELECT 1 FROM linked_accounts linked
      WHERE linked.account_id = r.account_id AND linked.verification_status = 'verified'
  )
  AND CASE WHEN jsonb_typeof(v.skill_array) = 'array'
           THEN jsonb_array_length(v.skill_array) BETWEEN 1 AND 128 ELSE FALSE END
