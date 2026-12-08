import gzip
import hashlib
import json
import pathlib
import sys
import tempfile
import unittest
from unittest.mock import MagicMock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import backfill_catalogue as bc
import backfill_snapshot_owners as bso


def _write_export(path: pathlib.Path, snapshot_id: str, records: list[dict]) -> None:
    lines = [
        json.dumps(
            {
                "type": "snapshot",
                "data": {
                    "snapshot_id": snapshot_id,
                    "created_at": "2026-11-26T08:00:00Z",
                    "base_input": {"courseId": 10611, "season": 4, "weather": 4, "groundCondition": "soft"},
                    "public_metadata": {"cmId": "cm22"},
                },
            }
        ),
        *(json.dumps(r) for r in records),
    ]
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


class BackfillSnapshotOwnersTests(unittest.TestCase):
    def test_matches_lexicographical_active_ordering_past_p10_and_historical_owners(self):
        sid = "cm22-2026-11-26"
        records = []
        # Create 12 active owners (p0..p11) so lexicographical ordering ("p10" < "p2")
        # diverges from numeric owner_sort_key ordering, plus 1 historical-only owner (p12).
        for idx in range(12):
            orig_owner = f"p{idx}"
            vid = f"880000000{idx:02d}"
            records.append(
                {
                    "type": "owner",
                    "data": {"snapshot_id": sid, "owner_key": orig_owner, "viewer_id": vid},
                }
            )
            records.append(
                {
                    "type": "team",
                    "data": {
                        "team_id": hashlib.sha256(f"orig-active:{idx}".encode()).hexdigest(),
                        "owner_key": orig_owner,
                        "is_historical": False,
                    },
                }
            )

        hist_tid = hashlib.sha256(b"orig-hist:12").hexdigest()
        records.append(
            {
                "type": "team",
                "data": {
                    "team_id": hist_tid,
                    "owner_key": "p12",
                    "viewer_id": 88000000012,
                    "is_historical": True,
                },
            }
        )

        with tempfile.TemporaryDirectory() as tmp:
            export_path = pathlib.Path(tmp) / f"{sid}-teams-and-builds.jsonl.gz"
            _write_export(export_path, sid, records)
            parsed = bso.parse_export_owner_data(export_path)

        # Simulate the exact live simulation_teams rows written by backfill_catalogue.py:
        # active team index follows SQLite `ORDER BY owner_key, team_id` (lexicographical),
        # while owner_key follows numeric `owner_sort_key`.
        active_sorted = sorted(parsed["active_teams"], key=lambda pair: (pair[0], pair[1]))
        active_owners_numeric = sorted({o for o, _ in active_sorted}, key=bc.owner_sort_key)
        owner_map = {orig: f"p{i}" for i, orig in enumerate(active_owners_numeric)}
        owner_map["p12"] = "p12"

        db_owner_by_team = {}
        for active_idx, (orig_owner, orig_tid) in enumerate(active_sorted):
            pub_tid = hashlib.sha256(f"{sid}:{active_idx}:{orig_tid}".encode()).hexdigest()
            db_owner_by_team[pub_tid] = owner_map[orig_owner]
        db_owner_by_team[hist_tid] = owner_map["p12"]

        rows, stats = bso.resolve_verified_owner_rows(parsed, db_owner_by_team)
        self.assertEqual(stats["verifiedOwners"], 13)
        self.assertEqual(stats["matchedActiveTeams"], 12)
        self.assertEqual(stats["matchedHistoricalTeams"], 1)
        self.assertEqual(stats["ownerKeyConflicts"], 0)
        self.assertEqual(stats["viewerIdConflicts"], 0)
        self.assertIn((sid, "88000000010", "p10"), rows)
        self.assertIn((sid, "88000000002", "p2"), rows)
        self.assertIn((sid, "88000000012", "p12"), rows)

    def test_skips_conflicting_owner_mappings_and_exports_without_viewer_ids(self):
        sid = "cm18-2026-08-28"
        t1 = hashlib.sha256(b"t1").hexdigest()
        t2 = hashlib.sha256(b"t2").hexdigest()
        export_data = {
            "snapshot_id": sid,
            "viewer_ids_by_owner": {"p0": {"1001"}, "p1": {"2001", "2002"}},
            "active_teams": [("p0", t1), ("p0", t2), ("p1", hashlib.sha256(b"t3").hexdigest())],
            "historical_teams": [],
        }
        # Give p0's two teams conflicting live owner_keys in DB -> must refuse p0.
        db_owner_by_team = {t1: "p0", t2: "p9"}
        rows, stats = bso.resolve_verified_owner_rows(export_data, db_owner_by_team)
        self.assertEqual(rows, [])
        self.assertEqual(stats["ownerKeyConflicts"], 1)
        self.assertEqual(stats["viewerIdConflicts"], 1)

    def test_backfill_from_postgres_tables_runs_known_and_priors_inserts(self):
        mock_cur = MagicMock()
        mock_cur.rowcount = 42
        mock_db = MagicMock()
        mock_db.__enter__.return_value = mock_db
        mock_db.cursor.return_value.__enter__.return_value = mock_cur

        summary = bso.backfill_from_postgres_tables(mock_db)
        self.assertEqual(summary, {"insertedFromKnownTeams": 42, "insertedFromDailyPriors": 42})
        self.assertEqual(mock_cur.execute.call_count, 2)
        self.assertIn("cm_analytics.cm_snapshot_owners", mock_cur.execute.call_args_list[0][0][0])
        self.assertIn("cm_analytics.cm_daily_priors", mock_cur.execute.call_args_list[1][0][0])


if __name__ == "__main__":
    unittest.main()
