import json
import pathlib
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import backfill_skill_points as bsp
import resources


def _sample_skills_map() -> dict[int, dict]:
    skills_ui = [
        {"skill_id": 100031, "name": "Sky-High Teio Step", "rarity": 5, "unique": True, "icon": "utx_ico_skill_20013.webp"},
        {"skill_id": 200151, "name": "Firm Conditions ◎", "rarity": 1, "base_cost": 110, "icon": "utx_ico_skill_10031.webp"},
        {"skill_id": 200152, "name": "Firm Conditions ○", "rarity": 1, "base_cost": 90, "icon": "utx_ico_skill_10031.webp"},
        {"skill_id": 200153, "name": "Firm Conditions ×", "rarity": 1, "base_cost": 50, "icon": "utx_ico_skill_10034.webp"},
        {"skill_id": 200154, "name": "Firm Course Menace", "rarity": 2, "base_cost": 130, "icon": "utx_ico_skill_10032.webp"},
        {"skill_id": 201331, "name": "Technician", "rarity": 2, "base_cost": 120, "icon": "utx_ico_skill_20042.webp"},
        {"skill_id": 201332, "name": "Shrewd Step", "rarity": 1, "base_cost": 120, "icon": "utx_ico_skill_20041.webp"},
        {"skill_id": 100301111, "name": "Talented Technique", "rarity": 6, "evolves_from": 201331, "icon": "utx_ico_skill_20046.webp"},
    ]
    with tempfile.TemporaryDirectory() as tmp:
        bundle = pathlib.Path(tmp)
        (bundle / "skills.json").write_text(json.dumps(skills_ui), encoding="utf-8")
        (bundle / "simulator_skills.json").write_text(json.dumps({"skills": []}), encoding="utf-8")
        return resources.load_skills(bundle)


class _FakeCursor:
    def __init__(self, *, rows_by_query=None):
        self._rows_by_query = rows_by_query or {}
        self._result = []
        self._idx = 0
        self.itersize = 500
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

    def fetchmany(self, size):
        out = self._result[self._idx : self._idx + size]
        self._idx += len(out)
        return out


class _FakeDB:
    def __init__(self, rows_by_query):
        self._rows_by_query = rows_by_query
        self.cursors = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self, name=None):
        cur = _FakeCursor(rows_by_query=self._rows_by_query)
        self.cursors.append((name, cur))
        return cur


class BackfillSkillPointsTests(unittest.TestCase):
    def test_rewrite_builds_data_updates_only_stale_entries(self):
        skills = _sample_skills_map()
        unchanged_builds = [
            {"buildId": "b1", "publicData": {"skills": [[200154, 1]], "skillPoints": 330}},
            {"buildId": "b2", "publicData": {"skills": [[100301111, 1]], "skillPoints": 240}},
        ]
        updated, delta = bsp.rewrite_builds_data(unchanged_builds, skills)
        self.assertIsNone(updated)
        self.assertEqual(delta, 0)

        stale_builds = [
            {"buildId": "b1", "publicData": {"skills": [[200154, 1], [100301111, 1]], "skillPoints": 180}},
            {"buildId": "b2", "publicData": {"skills": [[100031, 1]], "skillPoints": 0}},
            {"buildId": "b3", "publicData": {"skillPoints": 999}},
        ]
        updated, delta = bsp.rewrite_builds_data(stale_builds, skills)
        self.assertEqual(delta, 1)
        self.assertEqual(updated[0]["publicData"]["skillPoints"], 570)
        self.assertEqual(updated[1]["publicData"]["skillPoints"], 0)
        self.assertEqual(updated[2]["publicData"]["skillPoints"], 999)
        # Original input is not mutated in place.
        self.assertEqual(stale_builds[0]["publicData"]["skillPoints"], 180)

    def test_backfill_simulation_builds_updates_only_changed_rows_and_honors_dry_run(self):
        skills = _sample_skills_map()
        rows_by_query = {
            "SELECT DISTINCT snapshot_id": [("cm23-2026-12-09",)],
            "SELECT build_id, public_data->'skills'": [
                ("b_stale", [[200154, 1], [100301111, 1]], 180),
                ("b_same", [[200154, 1]], 330),
                ("b_missing_skills", None, 400),
            ],
        }

        flushed = []
        with patch.object(bsp, "_flush_simulation_build_updates", side_effect=lambda cur, batch: flushed.extend(batch) or len(batch)):
            dry_summary = bsp.backfill_simulation_builds(_FakeDB(rows_by_query), skills, dry_run=True)
            self.assertEqual(dry_summary["scanned"], 3)
            self.assertEqual(dry_summary["changed"], 1)
            self.assertEqual(dry_summary["skippedNoSkills"], 1)
            self.assertEqual(flushed, [])

            live_summary = bsp.backfill_simulation_builds(_FakeDB(rows_by_query), skills, dry_run=False)
            self.assertEqual(live_summary["changed"], 1)
            self.assertEqual(flushed, [("cm23-2026-12-09", "b_stale", 570)])

    def test_backfill_team_builds_table_validates_table_and_updates_stale_rows(self):
        skills = _sample_skills_map()
        with self.assertRaises(ValueError):
            bsp.backfill_team_builds_table(_FakeDB({}), "simulation_builds", skills)

        rows_by_query = {
            "FROM cm_analytics.cm_known_teams": [
                (
                    "cm23",
                    "viewer1",
                    "sig1",
                    [{"buildId": "b1", "publicData": {"skills": [[100301111, 1]], "skillPoints": 0}}],
                ),
                (
                    "cm23",
                    "viewer2",
                    "sig2",
                    [{"buildId": "b2", "publicData": {"skills": [[200154, 1]], "skillPoints": 330}}],
                ),
            ]
        }

        flushed = []
        with patch.object(
            bsp,
            "_flush_team_builds_updates",
            side_effect=lambda cur, tbl, batch: flushed.extend((tbl, r[0], r[1], r[2], r[3].adapted) for r in batch) or len(batch),
        ):
            summary = bsp.backfill_team_builds_table(_FakeDB(rows_by_query), "cm_known_teams", skills, dry_run=False)
            self.assertEqual(summary, {"scannedRows": 2, "changedRows": 1, "changedBuilds": 1})
            self.assertEqual(len(flushed), 1)
            self.assertEqual(flushed[0][0:4], ("cm_known_teams", "cm23", "viewer1", "sig1"))
            self.assertEqual(flushed[0][4][0]["publicData"]["skillPoints"], 240)


if __name__ == "__main__":
    unittest.main()
