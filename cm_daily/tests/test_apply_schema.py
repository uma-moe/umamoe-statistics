import os
import pathlib
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import apply_schema


class ApplySchemaTests(unittest.TestCase):
    def test_schema_sql_declares_all_expected_tables_and_grants(self):
        sql = apply_schema.load_schema_sql()
        self.assertIn("information_schema.schemata", sql)
        self.assertIn("CREATE SCHEMA cm_analytics", sql)
        for table in sorted(apply_schema.EXPECTED_TABLES):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS cm_analytics.{table}", sql)
        self.assertIn("CREATE INDEX IF NOT EXISTS idx_cm_known_teams_campaign_team_id", sql)

        honsemoe_block = sql.split("rolname = 'honsemoe'", 1)[1].split("END IF;", 1)[0]
        self.assertIn("GRANT USAGE ON SCHEMA cm_analytics TO honsemoe", honsemoe_block)
        for table in apply_schema.BACKEND_READ_TABLES:
            self.assertIn(f"cm_analytics.{table}", honsemoe_block)
        self.assertNotIn("cm_analytics.cm_team_captures", honsemoe_block)
        self.assertNotIn("cm_analytics.cm_campaign_keys", honsemoe_block)

        simdata_block = sql.split("rolname = 'simdata_ro'", 1)[1].split("END IF;", 1)[0]
        self.assertIn("GRANT USAGE ON SCHEMA cm_analytics TO simdata_ro", simdata_block)
        for table in (
            "simulation_snapshots",
            "simulation_builds",
            "simulation_teams",
            "simulation_team_aliases",
            "simulation_aggregate_payloads",
        ):
            self.assertIn(f"cm_analytics.{table}", simdata_block)
        self.assertNotIn("cm_known_teams", simdata_block)
        self.assertNotIn("cm_daily_priors", simdata_block)
        self.assertNotIn("cm_snapshot_owners", simdata_block)
        self.assertNotIn("cm_campaign_keys", simdata_block)

    def test_apply_schema_verifies_all_tables_and_backend_grants(self):
        mock_cur = MagicMock()
        mock_cur.fetchall.return_value = [(t,) for t in sorted(apply_schema.EXPECTED_TABLES)]
        mock_cur.fetchone.return_value = (True, [])
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        result = apply_schema.apply_schema(mock_conn)
        self.assertEqual(
            result,
            {
                "schema": "cm_analytics",
                "tables": 14,
                "applied": True,
                "backend_read_grants": {
                    "role": "honsemoe",
                    "role_exists": True,
                    "schema_usage": True,
                    "missing_tables": [],
                },
            },
        )
        self.assertEqual(mock_cur.execute.call_count, 3)

    def test_apply_schema_handles_absent_backend_role(self):
        mock_cur = MagicMock()
        mock_cur.fetchall.return_value = [(t,) for t in sorted(apply_schema.EXPECTED_TABLES)]
        mock_cur.fetchone.return_value = None
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        result = apply_schema.apply_schema(mock_conn)
        self.assertEqual(
            result["backend_read_grants"],
            {"role": "honsemoe", "role_exists": False},
        )

    def test_apply_schema_warns_when_backend_grants_incomplete(self):
        mock_cur = MagicMock()
        mock_cur.fetchall.return_value = [(t,) for t in sorted(apply_schema.EXPECTED_TABLES)]
        mock_cur.fetchone.return_value = (False, ["cm_known_teams"])
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with patch("sys.stderr") as mock_stderr:
            result = apply_schema.apply_schema(mock_conn)
        self.assertEqual(
            result["backend_read_grants"],
            {
                "role": "honsemoe",
                "role_exists": True,
                "schema_usage": False,
                "missing_tables": ["cm_known_teams"],
            },
        )
        self.assertTrue(mock_stderr.write.called)

    def test_apply_schema_raises_when_table_missing(self):
        mock_cur = MagicMock()
        subset = sorted(apply_schema.EXPECTED_TABLES)[:-1]
        mock_cur.fetchall.return_value = [(t,) for t in subset]
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with self.assertRaisesRegex(RuntimeError, "missing tables"):
            apply_schema.apply_schema(mock_conn)
        self.assertEqual(mock_cur.execute.call_count, 2)

    def test_main_requires_database_url(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "CM_DATABASE_URL"):
                apply_schema.main()


if __name__ == "__main__":
    unittest.main()
