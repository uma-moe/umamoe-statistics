import os
import pathlib
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import catalogue_retention as cr


class _FakeRetentionCursor:
    def __init__(self, headers, fetchone_queue):
        self._headers = headers
        self._fetchone_queue = list(fetchone_queue)
        self.executed = []
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql.strip(), params))
        if sql.strip().startswith("DELETE FROM cm_analytics.cm_snapshot_owners"):
            self.rowcount = 500
        elif sql.strip().startswith("DELETE FROM cm_analytics.simulation_teams"):
            self.rowcount = 1200
        elif sql.strip().startswith("DELETE FROM cm_analytics.simulation_builds"):
            self.rowcount = 3600
        elif sql.strip().startswith("DELETE FROM cm_analytics.simulation_aggregate_payloads"):
            self.rowcount = 40
        else:
            self.rowcount = 1

    def fetchall(self):
        return [
            (h["snapshot_id"], h["enabled"], h["public_metadata"]) for h in self._headers
        ]

    def fetchone(self):
        return self._fetchone_queue.pop(0)


class _FakeRetentionDb:
    def __init__(self, cursor):
        self._cursor = cursor
        self.autocommit = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return self._cursor


class CatalogueRetentionTests(unittest.TestCase):
    def test_retirement_plan_keeps_active_plus_one_rollback_and_targets_older_days(self):
        headers = [
            {"snapshot_id": "cm16-post-20260918-10m", "enabled": True, "public_metadata": {}},
            {"snapshot_id": "cm22-2026-11-26", "enabled": True, "public_metadata": {}},
            {"snapshot_id": "cm23-2026-12-04", "enabled": False, "public_metadata": {"catalogueRetired": True}},
            {"snapshot_id": "cm23-2026-12-05", "enabled": False, "public_metadata": {}},
            {"snapshot_id": "cm23-2026-12-06", "enabled": False, "public_metadata": {}},
            {"snapshot_id": "cm23-2026-12-07", "enabled": False, "public_metadata": {}},
            {"snapshot_id": "cm23-2026-12-08", "enabled": True, "public_metadata": {}},
        ]

        plan = cr.retirement_plan(headers)
        self.assertEqual(
            plan["keep"],
            [
                "cm16-post-20260918-10m",
                "cm22-2026-11-26",
                "cm23-2026-12-07",
                "cm23-2026-12-08",
            ],
        )
        self.assertEqual(plan["retire"], ["cm23-2026-12-05", "cm23-2026-12-06"])

    def test_retire_catalogues_prunes_directly_without_r2_archive_bucket_and_vacuums(self):
        headers = [
            {"snapshot_id": "cm23-2026-12-06", "enabled": False, "public_metadata": {}},
            {"snapshot_id": "cm23-2026-12-07", "enabled": False, "public_metadata": {}},
            {"snapshot_id": "cm23-2026-12-08", "enabled": True, "public_metadata": {}},
        ]
        cur = _FakeRetentionCursor(
            headers,
            fetchone_queue=[
                (True,),  # advisory xact lock
                (False, {}, '{"snapshot_id":"cm23-2026-12-06"}'),  # locked header row
                ("cm23-2026-12-08",),  # live active snapshot
                ("cm23-2026-12-07",),  # live newest rollback snapshot
            ],
        )
        db = _FakeRetentionDb(cur)

        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(os.environ, {}, clear=True):
                report = cr.retire_catalogues(db, apply=True, audit_root=tmp)

        self.assertEqual(len(report["retired"]), 1)
        retired = report["retired"][0]
        self.assertEqual(retired["snapshotId"], "cm23-2026-12-06")
        self.assertEqual(retired["owners"], 500)
        self.assertEqual(retired["teams"], 1200)
        self.assertEqual(retired["builds"], 3600)
        self.assertEqual(retired["aggregates"], 40)
        self.assertIsNone(retired["privateArchive"])

        delete_order = [sql.split()[2] for sql, _ in cur.executed if sql.startswith("DELETE FROM")]
        self.assertEqual(
            delete_order,
            [
                "cm_analytics.cm_snapshot_owners",
                "cm_analytics.simulation_teams",
                "cm_analytics.simulation_builds",
                "cm_analytics.simulation_aggregate_payloads",
            ],
        )
        self.assertEqual(report["vacuumedTables"], list(cr.VACUUM_TABLES))
        self.assertFalse(db.autocommit)

    def test_retire_in_tx_refuses_to_delete_newest_rollback_or_enabled_snapshot(self):
        for label, fetchone_queue, expected_skip in (
            (
                "enabled",
                [(True,), (True, {}, "{}")],
                "enabled",
            ),
            (
                "rollback",
                [(True,), (False, {}, "{}"), ("cm23-2026-12-08",), ("cm23-2026-12-07",)],
                "newest_rollback",
            ),
        ):
            with self.subTest(label=label):
                cur = _FakeRetentionCursor([], fetchone_queue=fetchone_queue)
                db = _FakeRetentionDb(cur)
                with tempfile.TemporaryDirectory() as tmp:
                    result = cr._retire_snapshot_in_tx(
                        db, cur, "cm23-2026-12-07", audit_root=pathlib.Path(tmp)
                    )
                self.assertEqual(result["skipped"], expected_skip)
                self.assertFalse(any(sql.startswith("DELETE FROM") for sql, _ in cur.executed))


if __name__ == "__main__":
    unittest.main()
