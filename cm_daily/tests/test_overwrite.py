import datetime as dt
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import pipeline


class _FakeCursor:
    def __init__(self, responses=None):
        self.responses = list(responses or [])
        self.executed = []
        self.rowcount = 1

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql.strip(), params))

    def fetchone(self):
        return self.responses.pop(0)

    def fetchall(self):
        return self.responses.pop(0)


class _FakeDB:
    def __init__(self, cursor):
        self._cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return self._cursor


class OverwriteTests(unittest.TestCase):
    def test_delete_snapshot_for_overwrite_respects_fk_order(self):
        cursor = _FakeCursor()
        pipeline._delete_snapshot_for_overwrite(cursor, "cm23-2026-12-03")
        tables = [sql.split()[2] for sql, _ in cursor.executed]
        self.assertEqual(
            tables,
            [
                "cm_daily_priors",
                "cm_snapshot_owners",
                "simulation_aggregate_payloads",
                "simulation_teams",
                "simulation_builds",
                "simulation_snapshots",
            ],
        )
        for _, params in cursor.executed:
            self.assertEqual(params, ("cm23-2026-12-03",))

    def test_reset_for_overwrite_refuses_when_newer_study_date_exists(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_root = pathlib.Path(tmp) / "cm23"
            run_dir = state_root / "runs" / "2026-12-02"
            run_dir.mkdir(parents=True)
            (run_dir / "priors.json").write_text("{}", encoding="utf-8")

            cursor = _FakeCursor(responses=[(dt.date(2026, 12, 3),)])
            db = _FakeDB(cursor)

            with mock.patch.object(pipeline, "CAMPAIGN", "cm23"), mock.patch.object(
                pipeline, "STATE_ROOT", state_root
            ):
                with self.assertRaises(AssertionError) as ctx:
                    pipeline.reset_for_overwrite(db, "2026-12-02")

            self.assertIn("newer study date 2026-12-03 exists", str(ctx.exception))
            self.assertTrue(run_dir.exists())

    def test_reset_for_overwrite_day_one_cleans_state_and_workspace_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_root = pathlib.Path(tmp) / "cm23"
            run_dir = state_root / "runs" / "2026-12-03"
            run_dir.mkdir(parents=True)
            (run_dir / "priors.json").write_text("{}", encoding="utf-8")

            cursor = _FakeCursor(responses=[(None,), []])
            db = _FakeDB(cursor)

            with mock.patch.object(pipeline, "CAMPAIGN", "cm23"), mock.patch.object(
                pipeline, "STATE_ROOT", state_root
            ):
                pipeline.reset_for_overwrite(db, "2026-12-03")

            self.assertFalse(run_dir.exists())
            sqls = [sql for sql, _ in cursor.executed]
            self.assertTrue(any("DELETE FROM cm_team_reviews" in s for s in sqls))
            self.assertTrue(any("DELETE FROM cm_benched_teams" in s for s in sqls))
            self.assertTrue(any("DELETE FROM cm_known_teams" in s for s in sqls))
            self.assertTrue(any("DELETE FROM cm_selection_state" in s for s in sqls))
            self.assertTrue(any("DELETE FROM cm_daily_runs" in s for s in sqls))
            self.assertFalse(any("DELETE FROM simulation_snapshots" in s for s in sqls))

    def test_restore_known_teams_before_date_restores_benched_and_active_day1_rows(self):
        day1 = dt.date(2026, 12, 2)
        prev_priors = {
            "owners": [
                {
                    "viewerId": "1001",
                    "publicationEvidence": [
                        {"signature": "sig_active", "teamId": "t_active_d1"},
                        {"signature": "sig_paused", "teamId": "t_paused_d1"},
                    ],
                    "benchedEvidence": [
                        {
                            "signature": "sig_paused",
                            "teamId": "t_paused_d1",
                            "reason": "retained-team cap",
                        }
                    ],
                }
            ]
        }
        team_active_row = (
            "t_active_d1",
            "Team A",
            ["b1", "b2", "b3"],
            [1, 2, 3],
            [10, 20, 30],
            [1, 2, 3],
            "doc a",
            1000,
            400,
            [200, 150, 50],
            "cm23-2026-12-02",
            False,
            None,
            None,
        )
        team_paused_row = (
            "t_paused_d1",
            "Team P",
            ["b4", "b5", "b6"],
            [4, 5, 6],
            [40, 50, 60],
            [1, 2, 3],
            "doc p",
            1000,
            250,
            [100, 100, 50],
            "cm23-2026-12-02",
            True,
            "retained-team cap",
            day1,
        )
        builds_a = [
            ("b1", {"fanCount": 1}, 25000, 1, 10, 1, "U1", {"card": 1}),
            ("b2", {"fanCount": 2}, 25000, 2, 20, 2, "U2", {"card": 2}),
            ("b3", {"fanCount": 3}, 25000, 3, 30, 3, "U3", {"card": 3}),
        ]
        builds_p = [
            ("b4", {"fanCount": 4}, 25000, 4, 40, 1, "U4", {"card": 4}),
            ("b5", {"fanCount": 5}, 25000, 5, 50, 2, "U5", {"card": 5}),
            ("b6", {"fanCount": 6}, 25000, 6, 60, 3, "U6", {"card": 6}),
        ]

        cursor = _FakeCursor(
            responses=[
                [("1001", "sig_active"), ("1001", "sig_paused")],
                [(day1, "cm23-2026-12-02", prev_priors)],
                ({"excludedTeams": []},),
                team_active_row,
                builds_a,
                team_paused_row,
                builds_p,
            ]
        )

        restored = pipeline._restore_known_teams_before_date(cursor, "cm23", "2026-12-03")
        self.assertEqual(restored, 2)

        updates = [params for sql, params in cursor.executed if sql.startswith("UPDATE cm_known_teams")]
        self.assertEqual(len(updates), 2)
        # First row restored as active (unbenched) with Day 1 last_evaluated_at
        self.assertEqual(updates[0][0], day1)
        self.assertFalse(updates[0][1])
        self.assertIsNone(updates[0][2])
        self.assertIsNone(updates[0][3])
        # Second row restored as cap-paused on Day 1
        self.assertEqual(updates[1][0], day1)
        self.assertTrue(updates[1][1])
        self.assertEqual(updates[1][2], day1)
        self.assertEqual(updates[1][3], "retained-team cap")

        re_benched = [params for sql, params in cursor.executed if sql.startswith("INSERT INTO cm_benched_teams")]
        self.assertEqual(len(re_benched), 1)
        self.assertEqual(re_benched[0][:5], ("cm23", "1001", "sig_paused", day1, "retained-team cap"))
        self.assertTrue(
            any("INSERT INTO cm_analytics.simulation_team_aliases" in sql for sql, _ in cursor.executed)
        )
        self.assertTrue(
            any("DELETE FROM cm_analytics.simulation_team_aliases" in sql for sql, _ in cursor.executed)
        )


if __name__ == "__main__":
    unittest.main()
