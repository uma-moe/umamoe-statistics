import pathlib
import sys
import unittest

import numpy as np

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import backfill_support_card_usage as bsc


class _FakeCursor:
    def __init__(self, *, rows_by_query=None):
        self._rows_by_query = rows_by_query or {}
        self._result = []
        self._idx = 0
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        for needle, rows in self._rows_by_query.items():
            if needle in sql:
                self._result = list(rows(params) if callable(rows) else rows)
                self._idx = 0
                return
        self._result = []
        self._idx = 0

    def fetchall(self):
        out = self._result[self._idx :]
        self._idx = len(self._result)
        return out


class _FakeDB:
    def __init__(self, rows_by_query):
        self._rows_by_query = rows_by_query
        self.cursors = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        cur = _FakeCursor(rows_by_query=self._rows_by_query)
        self.cursors.append(cur)
        return cur


class BackfillSupportCardUsageTests(unittest.TestCase):
    def test_wilson_interval_bounds_and_extremes(self):
        self.assertEqual(bsc.wilson_interval(np.array([0]), np.array([0])), [0.0, 1.0])

        zero_lo, zero_hi = bsc.wilson_interval(np.array([0]), np.array([100]))
        self.assertEqual(zero_lo, 0.0)
        self.assertGreater(zero_hi, 0.0)
        self.assertLess(zero_hi, 0.05)

        full_lo, full_hi = bsc.wilson_interval(np.array([100]), np.array([100]))
        self.assertGreater(full_lo, 0.95)
        self.assertEqual(full_hi, 1.0)

        mid_lo, mid_hi = bsc.wilson_interval(np.array([50]), np.array([100]))
        self.assertGreater(mid_lo, 0.39)
        self.assertLess(mid_lo, 0.5)
        self.assertGreater(mid_hi, 0.5)
        self.assertLess(mid_hi, 0.61)

    def test_parse_build_deck_handles_standard_legacy_and_malformed_entries(self):
        raw = [
            {"position": 1, "id": 30028, "lb": 4, "exp": 118185},
            {"position": 2, "support_card_id": 20044, "limit_break_count": None},
            {"position": 3, "id": 30101, "lb": 9},
            {"position": 4, "id": 30102, "lb": -2},
            {"position": 5, "id": 0, "lb": 4},
            {"position": 6, "id": True, "lb": 4},
            "not-a-dict",
        ]
        self.assertEqual(
            bsc.parse_build_deck(raw),
            [(30028, 4), (20044, 0), (30101, 4), (30102, 0)],
        )
        self.assertEqual(bsc.parse_build_deck(None), [])
        self.assertEqual(bsc.parse_build_deck({}), [])

    def test_build_snapshot_support_card_usage_matches_frontend_contract(self):
        team_rows = [
            ("p0", ["b1", "b2", "b3"], [1, 2, 6], 100, 75, [40, 35, 0]),
            ("p0", ["b1", "b4", "b3"], [1, 3, 6], 100, 20, [10, 10, 0]),
            ("p1", ["b2", "b4", "b5"], [2, 3, 4], 100, 30, [15, 10, 5]),
        ]
        decks_by_build = {
            "b1": [(30134, 4), (30028, 4)],
            "b2": [(30134, 2)],
            "b3": [(20050, 4)],
            "b4": [(30028, 3)],
            "b5": [],
        }

        payload = bsc.build_snapshot_support_card_usage("cm23-2026-12-15", team_rows, decks_by_build)
        self.assertIsNotNone(payload)
        self.assertEqual(payload["snapshotId"], "cm23-2026-12-15")
        self.assertEqual(payload["schemaVersion"], bsc.SCHEMA_VERSION)
        self.assertEqual(payload["totals"]["owners"], 2)
        self.assertEqual(payload["totals"]["teams"], 3)
        self.assertEqual(payload["totals"]["runners"], 9)
        self.assertEqual(payload["totals"]["runnersWithDeck"], 8)
        self.assertEqual(payload["totals"]["topTeams"], 1)
        self.assertEqual(payload["totals"]["topOwners"], 1)
        self.assertEqual(sorted(payload["styleTotals"]), ["1", "2", "3", "4", "6"])

        cards = {c["id"]: c for c in payload["cards"]}
        self.assertEqual(sorted(cards), [20050, 30028, 30134])

        k_card = cards[30134]
        self.assertEqual(k_card["owners"], 2)
        self.assertEqual(k_card["teams"], 3)
        self.assertEqual(k_card["runners"], 4)
        self.assertEqual(k_card["limitBreaks"], [0, 0, 2, 0, 2])
        self.assertEqual(k_card["topOwners"], 1)
        self.assertEqual(k_card["teamExposures"], 300)
        self.assertEqual(k_card["teamWins"], 125)
        self.assertEqual(k_card["runnerExposures"], 400)
        self.assertEqual(k_card["individualWins"], 100)
        self.assertNotIn("runnerTop3", k_card)
        self.assertNotIn("runnerTop3CI", k_card)
        self.assertEqual(sorted(k_card["styles"]), ["1", "2"])
        self.assertNotIn("runnerTop3", k_card["styles"]["1"])
        self.assertTrue(0.0 <= k_card["teamCI"][0] <= k_card["teamCI"][1] <= 1.0)
        self.assertTrue(0.0 <= k_card["individualCI"][0] <= k_card["individualCI"][1] <= 1.0)

    def test_build_snapshot_returns_none_without_deck_data(self):
        team_rows = [("p0", ["b1", "b2", "b3"], [1, 2, 3], 50, 20, [10, 10, 0])]
        self.assertIsNone(bsc.build_snapshot_support_card_usage("cm16", team_rows, {}))
        self.assertIsNone(bsc.build_snapshot_support_card_usage("cm16", [], {}))

    def test_build_snapshot_rejects_out_of_range_style_or_bad_wins(self):
        bad_style = [("p0", ["b1", "b2", "b3"], [1, 7, 3], 50, 20, [10, 10, 0])]
        with self.assertRaises(ValueError):
            bsc.build_snapshot_support_card_usage("cm23", bad_style, {"b1": [(30001, 4)]})

        bad_wins = [("p0", ["b1", "b2", "b3"], [1, 2, 3], 50, 25, [10, 10, 0])]
        with self.assertRaises(ValueError):
            bsc.build_snapshot_support_card_usage("cm23", bad_wins, {"b1": [(30001, 4)]})

    def test_backfill_skips_existing_and_writes_missing_snapshots(self):
        teams_by_snap = {
            "cm23-2026-12-15": [
                ("p0", ["b1", "b2", "b3"], [1, 2, 3], 100, 40, [20, 10, 10]),
            ],
            "cm16-empty": [
                ("p0", ["b9", "b9", "b9"], [1, 2, 3], 100, 10, [10, 0, 0]),
            ],
        }
        decks_by_snap = {
            "cm23-2026-12-15": {
                "b1": [{"id": 30134, "lb": 4}],
                "b2": [{"id": 30028, "lb": 3}],
                "b3": [],
            },
            "cm16-empty": {"b9": []},
        }

        def query_builds(params):
            sid, chunk = params
            return [(bid, decks_by_snap.get(sid, {}).get(bid)) for bid in chunk if bid in decks_by_snap.get(sid, {})]

        db = _FakeDB(
            {
                "FROM cm_analytics.simulation_snapshots s": [
                    ("cm23-already", True, True),
                    ("cm23-2026-12-15", False, False),
                    ("cm16-empty", False, False),
                ],
                "FROM cm_analytics.simulation_teams": lambda params: teams_by_snap.get(params[0], []),
                "FROM cm_analytics.simulation_builds": query_builds,
            }
        )

        summary = bsc.backfill_support_card_usage(db, batch_size=2, dry_run=False)
        self.assertEqual(summary["candidates"], 3)
        self.assertEqual(summary["updated"], 1)
        self.assertEqual(summary["skipped"], 2)
        self.assertEqual(summary["perSnapshot"]["cm23-already"]["status"], "skipped_existing")
        self.assertEqual(summary["perSnapshot"]["cm16-empty"]["status"], "skipped_no_deck_data")
        self.assertEqual(summary["perSnapshot"]["cm23-2026-12-15"]["status"], "updated")
        self.assertEqual(summary["perSnapshot"]["cm23-2026-12-15"]["cards"], 2)

        executed_sql = [(sql, params) for cur in db.cursors for sql, params in cur.executed]
        inserts = [(sql, params) for sql, params in executed_sql if "INSERT INTO cm_analytics.simulation_aggregate_payloads" in sql]
        updates = [(sql, params) for sql, params in executed_sql if "UPDATE cm_analytics.simulation_snapshots" in sql]
        self.assertEqual(len(inserts), 1)
        self.assertEqual(inserts[0][1][0], "cm23-2026-12-15")
        self.assertEqual(inserts[0][1][1], "support-cards")
        self.assertEqual(inserts[0][1][2].adapted["snapshotId"], "cm23-2026-12-15")
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0][1][0].adapted, {"schemaVersion": 1})
        self.assertEqual(updates[0][1][1], "cm23-2026-12-15")

    def test_backfill_dry_run_writes_nothing_and_overwrite_recomputes_existing(self):
        db = _FakeDB(
            {
                "FROM cm_analytics.simulation_snapshots s": [
                    ("cm23-already", True, True),
                ],
                "FROM cm_analytics.simulation_teams": [
                    ("p0", ["b1", "b1", "b1"], [1, 2, 3], 100, 30, [10, 10, 10]),
                ],
                "FROM cm_analytics.simulation_builds": [
                    ("b1", [{"id": 30134, "lb": 4}]),
                ],
            }
        )

        summary = bsc.backfill_support_card_usage(db, overwrite=True, dry_run=True)
        self.assertEqual(summary["updated"], 1)
        self.assertEqual(summary["perSnapshot"]["cm23-already"]["status"], "would_update")
        executed_sql = [sql for cur in db.cursors for sql, _ in cur.executed]
        self.assertFalse(any("INSERT INTO" in sql or "UPDATE cm_analytics" in sql for sql in executed_sql))


if __name__ == "__main__":
    unittest.main()
