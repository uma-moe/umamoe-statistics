import pathlib
import sys
import unittest
from unittest.mock import MagicMock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import backfill_team_aliases
import pipeline
import team_ids


class _FakeCursor:
    def __init__(self, responses=None, rowcount=1):
        self.responses = list(responses or [])
        self.executed = []
        self.rowcount = rowcount

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql.strip(), params))

    def fetchone(self):
        return self.responses.pop(0) if self.responses else None

    def fetchall(self):
        return self.responses.pop(0) if self.responses else []


class _FakeDB:
    def __init__(self, cursor):
        self._cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return self._cursor


class TeamIdTests(unittest.TestCase):
    def test_stable_team_id_is_deterministic_owner_isolated_and_campaign_scoped(self):
        key_a = "1" * 64
        key_b = "2" * 64
        sig = "a" * 64

        tid_day1 = team_ids.stable_team_id("cm23", "123456789", sig, key_a)
        tid_day2 = team_ids.stable_team_id("cm23", "123456789", sig, key_a)
        self.assertEqual(tid_day1, tid_day2)
        self.assertTrue(team_ids.is_hex64(tid_day1))

        # Different owners with the exact same team signature never collide.
        other_owner = team_ids.stable_team_id("cm23", "987654321", sig, key_a)
        self.assertNotEqual(tid_day1, other_owner)

        # Different campaigns or keys produce distinct IDs.
        other_campaign = team_ids.stable_team_id("cm24", "123456789", sig, key_a)
        other_key = team_ids.stable_team_id("cm23", "123456789", sig, key_b)
        self.assertNotEqual(tid_day1, other_campaign)
        self.assertNotEqual(tid_day1, other_key)

        # Rejects malformed keys or empty components.
        with self.assertRaises(ValueError):
            team_ids.stable_team_id("cm23", "123456789", sig, "not-hex")
        with self.assertRaises(ValueError):
            team_ids.stable_team_id("cm23", "", sig, key_a)

    def test_ensure_campaign_team_id_key_inserts_or_reuses_persisted_key(self):
        persisted = "b" * 64
        cur = _FakeCursor(responses=[(persisted,)])
        db = _FakeDB(cur)

        result = team_ids.ensure_campaign_team_id_key(db, "cm23")
        self.assertEqual(result, persisted)
        self.assertEqual(len(cur.executed), 2)
        insert_sql, insert_params = cur.executed[0]
        self.assertIn("INSERT INTO cm_analytics.cm_campaign_keys", insert_sql)
        self.assertIn("ON CONFLICT (campaign_id) DO NOTHING", insert_sql)
        self.assertEqual(insert_params[0], "cm23")
        self.assertTrue(team_ids.is_hex64(insert_params[1]))
        select_sql, select_params = cur.executed[1]
        self.assertIn("SELECT team_id_key FROM cm_analytics.cm_campaign_keys", select_sql)
        self.assertEqual(select_params, ("cm23",))

    def test_sync_team_aliases_upserts_historical_priors_and_prunes_stale_rows(self):
        cur = _FakeCursor(rowcount=5)
        summary = team_ids.sync_team_aliases(cur, "cm23")
        self.assertEqual(summary, {"campaign": "cm23", "upserted": 5, "pruned": 5})
        self.assertEqual(len(cur.executed), 2)
        upsert_sql, upsert_params = cur.executed[0]
        self.assertIn("INSERT INTO cm_analytics.simulation_team_aliases", upsert_sql)
        self.assertIn("SELECT DISTINCT ON (p.campaign_id, ev_elem->>'teamId')", upsert_sql)
        self.assertIn("ON CONFLICT (campaign_id, alias_team_id) DO UPDATE", upsert_sql)
        self.assertEqual(upsert_params, ("cm23",))

        prune_sql, prune_params = cur.executed[1]
        self.assertIn("WITH stale_canonical AS MATERIALIZED", prune_sql)
        self.assertIn("EXCEPT", prune_sql)
        self.assertIn("DELETE FROM cm_analytics.simulation_team_aliases", prune_sql)
        self.assertNotIn("OR NOT EXISTS", prune_sql)
        self.assertEqual(prune_params, ("cm23", "cm23", "cm23", "cm23"))

    def test_persist_snapshot_owners_avoids_inner_join_nested_loop_over_known_teams(self):
        cur = _FakeCursor(rowcount=3)
        with unittest.mock.patch.object(pipeline, "execute_values") as mock_exec_values:
            pipeline.persist_snapshot_owners(cur, "cm24-2026-12-30", {0: "123456789", 1: "987654321"}, "cm24")
        mock_exec_values.assert_called_once()
        self.assertEqual(len(cur.executed), 1)
        sql, params = cur.executed[0]
        self.assertIn("WITH matched AS MATERIALIZED", sql)
        self.assertIn("LEFT JOIN simulation_teams t", sql)
        self.assertIn("INSERT INTO cm_snapshot_owners(snapshot_id,viewer_id,owner_key)", sql)
        self.assertEqual(params, ("cm24-2026-12-30", "cm24", "cm24-2026-12-30"))

    def test_backfill_team_aliases_supports_dry_run_and_apply(self):
        cur_dry = _FakeCursor(responses=[[("cm22",), ("cm23",)], (12,)])
        db_dry = _FakeDB(cur_dry)
        dry_summary = backfill_team_aliases.backfill_aliases(db_dry, campaigns={"cm23"}, dry_run=True)
        self.assertTrue(dry_summary["dryRun"])
        self.assertEqual(dry_summary["campaignsProcessed"], 1)
        self.assertEqual(
            dry_summary["results"],
            [{"campaign": "cm23", "eligibleAliases": 12, "dryRun": True}],
        )

        cur_apply = _FakeCursor(responses=[[("cm23",)]], rowcount=7)
        db_apply = _FakeDB(cur_apply)
        apply_summary = backfill_team_aliases.backfill_aliases(db_apply, dry_run=False)
        self.assertFalse(apply_summary["dryRun"])
        self.assertEqual(apply_summary["campaignsProcessed"], 1)
        self.assertEqual(
            apply_summary["results"],
            [{"campaign": "cm23", "upserted": 7, "pruned": 7}],
        )

    def test_pipeline_public_team_id_supports_hmac_v2_and_legacy_frozen_runs(self):
        key = "c" * 64
        sig = "d" * 64
        with unittest.mock.patch.object(pipeline, "CAMPAIGN", "cm23"):
            hmac_id = pipeline._public_team_id(
                {"teamIdScheme": team_ids.TEAM_ID_SCHEME_HMAC_V2},
                "cm23-2026-12-21",
                14,
                "555000111",
                sig,
                hmac_key=key,
            )
            self.assertEqual(hmac_id, team_ids.stable_team_id("cm23", "555000111", sig, key))

            legacy_id = pipeline._public_team_id(
                {},
                "cm23-2026-12-20",
                14,
                "555000111",
                sig,
                hmac_key=None,
            )
            self.assertEqual(legacy_id, team_ids.legacy_team_id("cm23-2026-12-20", 14, sig))


if __name__ == "__main__":
    unittest.main()
