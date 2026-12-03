import os
import pathlib
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import apply_schema


class ApplySchemaTests(unittest.TestCase):
    def test_schema_sql_declares_all_expected_tables(self):
        sql = apply_schema.load_schema_sql()
        self.assertIn("information_schema.schemata", sql)
        self.assertIn("CREATE SCHEMA cm_analytics", sql)
        for table in sorted(apply_schema.EXPECTED_TABLES):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS cm_analytics.{table}", sql)

    def test_apply_schema_verifies_all_tables(self):
        mock_cur = MagicMock()
        mock_cur.fetchall.return_value = [(t,) for t in sorted(apply_schema.EXPECTED_TABLES)]
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        result = apply_schema.apply_schema(mock_conn)
        self.assertEqual(result, {"schema": "cm_analytics", "tables": 11, "applied": True})
        self.assertEqual(mock_cur.execute.call_count, 2)

    def test_apply_schema_raises_when_table_missing(self):
        mock_cur = MagicMock()
        subset = sorted(apply_schema.EXPECTED_TABLES)[:-1]
        mock_cur.fetchall.return_value = [(t,) for t in subset]
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        with self.assertRaisesRegex(RuntimeError, "missing tables"):
            apply_schema.apply_schema(mock_conn)

    def test_main_requires_database_url(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "CM_DATABASE_URL"):
                apply_schema.main()


if __name__ == "__main__":
    unittest.main()
