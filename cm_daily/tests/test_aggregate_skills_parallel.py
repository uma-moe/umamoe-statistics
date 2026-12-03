import collections
import contextlib
import gzip
import hashlib
import json
import os
import pathlib
import random
import shutil
import sqlite3
import struct
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "skill_decoder"))

import aggregate_skills
import campaigns
from decode_bulk_skills import decodeActivations


def _encode_activations_blob(version: int, per_runner_events: list[list[tuple[int, int, int]]]) -> bytes:
    assert len(per_runner_events) == 9
    assert version in (1, 2)
    counts = [len(evs) for evs in per_runner_events]
    header = struct.pack("<B9H", version, *counts)
    flat = [ev for evs in per_runner_events for ev in evs]
    total = len(flat)
    packed = bytearray((total * 20 + 7) // 8)
    for i, (idx, dist, _forced) in enumerate(flat):
        assert 0 <= idx < 256 and 0 <= dist < 4096
        word = (idx & 0xFF) | ((dist & 0xFFF) << 8)
        byte_off, shift = divmod(i * 20, 8)
        shifted = word << shift
        for k in range(3):
            b = (shifted >> (8 * k)) & 0xFF
            if b:
                packed[byte_off + k] |= b
    if version == 1:
        return bytes(header + packed)
    flags = bytearray((total + 7) // 8)
    sources = bytearray()
    for i, (_idx, _dist, forced) in enumerate(flat):
        if forced:
            flags[i // 8] |= 1 << (i % 8)
            sources.extend(struct.pack("<I", forced))
    return bytes(header + packed + flags + sources)


def _write_test_resources(bundle_dir: pathlib.Path) -> str:
    bundle_dir.mkdir(parents=True, exist_ok=True)
    sim_skills = {
        "skills": [
            {"skill_id": 100011, "rarity": 4, "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1500}]}]},
            {"skill_id": 900011, "rarity": 4, "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1000}]}]},
            {"skill_id": 20013, "rarity": 1, "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1500}]}]},
            {"skill_id": 20014, "rarity": 2, "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1200}]}]},
            {"skill_id": 202051, "rarity": 2, "alternatives": [{"effects": [{"effect_type": 21, "modifier": 1000}]}]},
            {"skill_id": 110071, "rarity": 4, "alternatives": [{"effects": [{"effect_type": 21, "modifier": 1000}]}]},
        ]
    }
    skills_ui = [
        {"skill_id": s["skill_id"], "name": f"Skill {s['skill_id']}", "rarity": s["rarity"], "base_cost": 180, "icon": "x.webp"}
        for s in sim_skills["skills"]
    ]
    files = {
        "simulator_skills.json": sim_skills,
        "skills.json": skills_ui,
        "character.json": [],
        "character_names.json": {},
        "support-cards-db.json": [],
        "simulator_courses.json": {"courses": [{"course_id": 10611, "distance": 1600}]},
        "room_match_races.json": {
            "champions_meetings": [{"id": 22, "races": [{"race_instance_id": 800001, "course_set_id": 10611}]}]
        },
    }
    file_hashes = {}
    for name, payload in files.items():
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        (bundle_dir / name).write_bytes(raw)
        file_hashes[name] = hashlib.sha256(raw).hexdigest()
    meta = {"schemaVersion": 1, "version": "test-v1", "files": file_hashes}
    raw_manifest = (json.dumps(meta, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    (bundle_dir / "bundle-manifest.json").write_bytes(raw_manifest)
    return hashlib.sha256(raw_manifest).hexdigest()


def _runner(style: str, skill_ids: tuple[int, ...]) -> dict:
    return {
        "running_style": style,
        "skills": [{"skill_id": sid, "level": 1} for sid in skill_ids],
    }


def _reference_aggregate(result_sqlite: pathlib.Path, course_distance: int, grouped: bool) -> dict:
    """Straightforward single-threaded reference implementation using decodeActivations."""
    skill_data = {
        100011: {"rarity": 4},
        900011: {"rarity": 4},
        20013: {"rarity": 1},
        20014: {"rarity": 2},
        202051: {"rarity": 2},
        110071: {"rarity": 4},
    }
    rosters = {}
    owner_bits = {}
    group_owners = {}
    stats = {}
    bins = {}
    group_stats = {}
    group_bins = {}
    population = collections.defaultdict(lambda: [0, 0])
    variants = collections.defaultdict(set)

    with contextlib.closing(sqlite3.connect(f"file:{result_sqlite.resolve().as_posix()}?mode=ro", uri=True)) as db:
        owner_values = sorted({o for (o,) in db.execute("SELECT DISTINCT owner_index FROM teams")})
        owners = {o: idx for idx, o in enumerate(owner_values)}
        for tid, owner, raw in db.execute("SELECT id, owner_index, runners_json FROM teams"):
            roster = []
            bit = 1 << owners[owner]
            for r in json.loads(raw):
                style = r["running_style"]
                if style == "Nige" and any(s["skill_id"] == 202051 for s in r["skills"]):
                    style = "Oonige"
                ids = tuple(s["skill_id"] for s in r["skills"])
                included = aggregate_skills.include_runner_in_skill_aggregates(ids)
                roster.append((style, ids, included))
                if not included:
                    continue
                for skill in ids:
                    key = (skill, style)
                    owner_bits[key] = owner_bits.get(key, 0) | bit
                    stats.setdefault(key, [0] * 8)
                    bins.setdefault(key, {})
                    if grouped:
                        variants[aggregate_skills.family(skill)].add(skill)
                if grouped:
                    for grp in {aggregate_skills.family(skill) for skill in ids}:
                        gkey = (grp, style)
                        group_owners[gkey] = group_owners.get(gkey, 0) | bit
                        group_stats.setdefault(gkey, [0] * 8)
                        group_bins.setdefault(gkey, {})
            rosters[tid] = tuple(roster)

        races = activations = decoded_activations = obs = wins = 0
        for a, b, c, order, blob in db.execute(
            "SELECT team0, team1, team2, finishing_order, skill_activations FROM matchups ORDER BY id"
        ):
            decoded = decodeActivations(blob)
            for src, events in enumerate(decoded):
                style, skills, included = rosters[(a, b, c)[src // 3]][src % 3]
                by_skill = collections.defaultdict(list)
                for idx, dist, _ in events:
                    assert 0 <= idx < len(skills) and 0 <= dist <= course_distance
                    decoded_activations += 1
                    if included:
                        by_skill[idx].append(dist)
                        activations += 1
                if not included:
                    continue
                own_win = src == order[0]
                team_win = src // 3 == order[0] // 3
                obs += 1
                wins += own_win
                if grouped:
                    population[style][0] += 1
                    population[style][1] += own_win
                    pos_by_group = collections.defaultdict(list)
                    for idx, skill in enumerate(skills):
                        pos_by_group[aggregate_skills.family(skill)].extend(by_skill.get(idx, ()))
                    for grp, positions in pos_by_group.items():
                        key = (grp, style)
                        vals = group_stats[key]
                        active = bool(positions)
                        vals[0] += 1
                        vals[1] += active
                        vals[2] += len(positions)
                        vals[3] += len(positions) >= 2
                        vals[4 if active else 5] += own_win
                        vals[6 if active else 7] += team_win
                        hist = group_bins[key]
                        for dist in positions:
                            bucket = -1 if dist == 0 else min(99, dist * 100 // course_distance)
                            hist.setdefault(bucket, [0] * 4)[0] += 1
                        if active:
                            first = min(positions)
                            bucket = -1 if first == 0 else min(99, first * 100 // course_distance)
                            cell = hist.setdefault(bucket, [0] * 4)
                            cell[1] += 1
                            cell[2] += own_win
                            cell[3] += team_win
                for idx, skill in enumerate(skills):
                    key = (skill, style)
                    vals = stats[key]
                    positions = by_skill.get(idx, ())
                    active = bool(positions)
                    vals[0] += 1
                    vals[1] += active
                    vals[2] += len(positions)
                    vals[3] += len(positions) >= 2
                    vals[4 if active else 5] += own_win
                    vals[6 if active else 7] += team_win
                    hist = bins[key]
                    for dist in positions:
                        bucket = -1 if dist == 0 else min(99, dist * 100 // course_distance)
                        hist.setdefault(bucket, [0] * 4)[0] += 1
                    if active:
                        first = min(positions)
                        bucket = -1 if first == 0 else min(99, first * 100 // course_distance)
                        cell = hist.setdefault(bucket, [0] * 4)
                        cell[1] += 1
                        cell[2] += own_win
                        cell[3] += team_win
            races += 1

    exact_stats = stats
    exact_bins = bins
    if grouped:
        reps = {
            g: max(ids, key=lambda s: (not 900000 <= s < 1000000, skill_data.get(s, {}).get("rarity", 0), s))
            for g, ids in variants.items()
        }
        stats = {(reps[g], style): v for (g, style), v in group_stats.items()}
        bins = {(reps[g], style): v for (g, style), v in group_bins.items()}
        owner_bits = {(reps[g], style): v for (g, style), v in group_owners.items()}

    rows = []
    all_bits = collections.defaultdict(int)
    for (skill, style), values in sorted(stats.items()):
        rows.append([skill, style, owner_bits[(skill, style)].bit_count(), *values])
        all_bits[skill] |= owner_bits[(skill, style)]

    snapshot_id = "cm22-2026-11-08" if grouped else "cm22-private"
    details = {}
    for skill in sorted(all_bits):
        d = {
            "schemaVersion": 2 if grouped else 1,
            "snapshotId": snapshot_id,
            "skillId": skill,
            "bucketCount": 100,
            "courseDistance": course_distance,
            "columns": ["bucket", "procs", "firstEntries", "firstIndividualWins", "firstTeamWins"],
            "styles": {style: [[i, *v] for i, v in sorted(bins[(s, style)].items())] for s, style in stats if s == skill},
        }
        if grouped:
            ids = variants[aggregate_skills.family(skill)]
            d["variants"] = {
                str(v): {
                    "rows": [[v, style, 0, *counts] for (s, style), counts in exact_stats.items() if s == v],
                    "styles": {
                        style: [[i, *counts] for i, counts in sorted(exact_bins[(s, style)].items())]
                        for s, style in exact_stats
                        if s == v
                    },
                }
                for v in sorted(ids)
            }
        details[skill] = d

    overview = {
        "schemaVersion": 2 if grouped else 1,
        "snapshotId": snapshot_id,
        "cmId": "cm22",
        "races": races,
        "players": len(owners),
        "courseDistance": course_distance,
        "bucketCount": 100,
        "columns": [
            "skillId",
            "style",
            "players",
            "owned",
            "activated",
            "procs",
            "repeat",
            "ownWinsActive",
            "ownWinsInactive",
            "teamWinsActive",
            "teamWinsInactive",
        ],
        "rows": rows,
        "allPlayerCounts": {str(s): v.bit_count() for s, v in all_bits.items()},
    }
    if grouped:
        overview["populationByStyle"] = dict(population)
        overview["variants"] = {str(reps[g]): sorted(ids) for g, ids in variants.items()}

    return {
        "overview": overview,
        "details": details,
        "summary": {
            "races": races,
            "activations": activations,
            "decodedActivations": decoded_activations,
            "includedRunnerObservations": obs,
            "skills": len(all_bits),
        },
    }


class ParallelSkillAggregationTests(unittest.TestCase):
    def _build_fixture(self, root: pathlib.Path, num_races: int = 80) -> tuple[pathlib.Path, pathlib.Path, str]:
        bundle_dir = root / "resources"
        bundle_sha = _write_test_resources(bundle_dir)
        run_root = root / "state" / "cm22" / "runs" / "2026-11-08"
        full_dir = run_root / "full"
        full_dir.mkdir(parents=True)

        teams = [
            (
                0,
                10,
                [
                    _runner("Nige", (202051, 100011, 900011, 20013)),  # Oonige + same-family unique/inherited variants
                    _runner("Senko", (20013, 20014)),
                    _runner("Sashi", (20014, 110071)),  # excluded runner skill 110071
                ],
            ),
            (
                1,
                20,
                [
                    _runner("Nige", (20013, 20014)),
                    _runner("Senko", (100011, 20013)),
                    _runner("Oikomi", (900011, 20014)),
                ],
            ),
            (
                2,
                30,
                [
                    _runner("Senko", (20013,)),
                    _runner("Sashi", (20014, 900011)),
                    _runner("Oikomi", (100011, 20013, 20014)),
                ],
            ),
        ]

        result_db = full_dir / "result.sqlite"
        rng = random.Random(42)
        total_decoded = 0
        with contextlib.closing(sqlite3.connect(result_db)) as db:
            db.executescript(
                """
                CREATE TABLE teams(id INTEGER PRIMARY KEY, owner_index INTEGER NOT NULL, runners_json TEXT NOT NULL);
                CREATE TABLE matchups(
                    id INTEGER PRIMARY KEY,
                    team0 INTEGER NOT NULL,
                    team1 INTEGER NOT NULL,
                    team2 INTEGER NOT NULL,
                    finishing_order BLOB NOT NULL,
                    skill_activations BLOB NOT NULL
                );
                """
            )
            for tid, owner, runners in teams:
                db.execute("INSERT INTO teams VALUES(?,?,?)", (tid, owner, json.dumps(runners)))

            # Use non-contiguous IDs to test gap-safe ID-range sharding.
            for r in range(num_races):
                rid = 10 + r * 7 + (r % 3)
                perm = list(range(9))
                rng.shuffle(perm)
                order_blob = bytes(perm)
                t_ids = (0, 1, 2)
                per_runner = []
                for src in range(9):
                    r_def = teams[t_ids[src // 3]][2][src % 3]
                    n_skills = len(r_def["skills"])
                    evs = []
                    if src == 0 and r % 2 == 0:
                        # Trigger both family variants in one runner across boundary distances 0 and 1600.
                        evs.append((1, 0, 0))
                        evs.append((2, 1600, 20013))
                        evs.append((1, 1600, 0))
                    elif r % 5 == (src % 5):
                        idx = rng.randrange(n_skills)
                        dist = rng.choice([0, 1, 400, 1599, 1600])
                        evs.append((idx, dist, 20013 if r % 2 else 0))
                    per_runner.append(evs)
                    total_decoded += len(evs)
                version = 1 if r % 4 == 0 else 2
                if version == 1:
                    per_runner_v1 = [[(i, d, 0) for i, d, _ in evs] for evs in per_runner]
                    act_blob = _encode_activations_blob(1, per_runner_v1)
                    self.assertEqual(
                        decodeActivations(act_blob),
                        [[(i, d, None) for i, d, _ in evs] for evs in per_runner_v1],
                    )
                else:
                    act_blob = _encode_activations_blob(2, per_runner)
                    self.assertEqual(decodeActivations(act_blob), per_runner)
                db.execute(
                    "INSERT INTO matchups VALUES(?,?,?,?,?,?)",
                    (rid, 0, 1, 2, order_blob, act_blob),
                )
            db.commit()

        (full_dir / "manifest.json").write_text(
            json.dumps(
                {
                    "races": num_races,
                    "selectedTeams": len(teams),
                    "courseId": 10611,
                    "setup": {"race_instance_id": 800001},
                }
            ),
            encoding="utf-8",
        )
        (full_dir / "skill-validation.json").write_text(
            json.dumps({"activations": total_decoded}), encoding="utf-8"
        )
        (full_dir / "remote-status.json").write_text(
            json.dumps({"binary": "bin-1", "resources": "res-1"}), encoding="utf-8"
        )
        return root, full_dir, bundle_sha

    def _run_aggregator(
        self,
        script_path: pathlib.Path,
        root: pathlib.Path,
        full_dir: pathlib.Path,
        output_dir: pathlib.Path,
        bundle_sha: str,
        workers: int,
        grouped: bool,
        *,
        check: bool = True,
    ):
        pkg_root = pathlib.Path(__file__).resolve().parent.parent
        env = {
            **os.environ,
            **campaigns.campaign_environment("cm22"),
            "CM_STATE_ROOT": str(root / "state"),
            "BACKFILL_ROOT": str(root / "state" / "cm22" / "runs" / "2026-11-08"),
            "SIMDATA_DAILY_SKILLS": "1",
            "SIMDATA_SKILL_RESULT_ROOT": str(full_dir),
            "SIMDATA_SKILL_OUTPUT": str(output_dir),
            "SIMDATA_CM_ID": "cm22",
            "BACKFILL_SNAPSHOT_ID": "cm22-2026-11-08",
            "CM_RESOURCES_DIR": str(root / "resources"),
            "CM_RESOURCE_BUNDLE_SHA256": bundle_sha,
            "CM20_ALLOW_SMALL_TEST": "1",
            "CM16_SKILL_GROUPED": "1" if grouped else "0",
            "CM_SKILL_AGGREGATE_WORKERS": str(workers),
            "PYTHONPATH": str(pkg_root),
        }
        proc = subprocess.run(
            [sys.executable, "-u", str(script_path)],
            cwd=pkg_root,
            env=env,
            capture_output=not check,
            text=not check,
            check=check,
        )
        if not check:
            return proc
        overview = json.loads(gzip.decompress((output_dir / "overview.json.gz").read_bytes()))
        ready = json.loads((output_dir / "ready.private.json").read_text(encoding="utf-8"))
        details = {
            int(p.name.split(".")[0]): json.loads(gzip.decompress(p.read_bytes()))
            for p in (output_dir / "details").glob("*.json.gz")
        }
        return {"overview": overview, "details": details, "ready": ready}

    def test_parallel_and_single_worker_match_reference_for_grouped_and_exact(self):
        script_path = pathlib.Path(__file__).resolve().parent.parent / "aggregate_skills.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _, full_dir, bundle_sha = self._build_fixture(root, num_races=80)
            provenance_copy = root / "aggregate-snapshot-skills.py"
            shutil.copy2(script_path, provenance_copy)

            for grouped in (True, False):
                ref = _reference_aggregate(full_dir / "result.sqlite", 1600, grouped=grouped)
                one = self._run_aggregator(
                    script_path, root, full_dir, root / f"out-1-{grouped}", bundle_sha, workers=1, grouped=grouped
                )
                four = self._run_aggregator(
                    provenance_copy, root, full_dir, root / f"out-4-{grouped}", bundle_sha, workers=4, grouped=grouped
                )

                for actual in (one, four):
                    self.assertEqual(actual["overview"], ref["overview"])
                    self.assertEqual(set(actual["details"]), set(ref["details"]))
                    for skill_id, detail_payload in ref["details"].items():
                        self.assertEqual(actual["details"][skill_id], detail_payload)
                    for k, v in ref["summary"].items():
                        self.assertEqual(actual["ready"][k], v)

    def test_malformed_activation_blob_raises_in_worker(self):
        script_path = pathlib.Path(__file__).resolve().parent.parent / "aggregate_skills.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _, full_dir, bundle_sha = self._build_fixture(root, num_races=10)
            # Corrupt last row with nonzero padding in unused high nibble (1 event -> 4 padding bits).
            ev_blob = bytearray(_encode_activations_blob(1, [[(0, 100, 0)]] + [[] for _ in range(8)]))
            ev_blob[-1] |= 0xF0
            with contextlib.closing(sqlite3.connect(full_dir / "result.sqlite")) as db:
                max_id = db.execute("SELECT MAX(id) FROM matchups").fetchone()[0]
                db.execute("UPDATE matchups SET skill_activations=? WHERE id=?", (bytes(ev_blob), max_id))
                db.commit()

            proc = self._run_aggregator(
                script_path, root, full_dir, root / "out-bad", bundle_sha, workers=2, grouped=True, check=False
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("nonzero skill_activations padding", proc.stderr)

            # Corrupt with v2 forced flag pointing to a zero source skill ID.
            bad_v2 = bytearray(_encode_activations_blob(2, [[(0, 100, 20013)]] + [[] for _ in range(8)]))
            bad_v2[-4:] = b"\x00\x00\x00\x00"
            with contextlib.closing(sqlite3.connect(full_dir / "result.sqlite")) as db:
                max_id = db.execute("SELECT MAX(id) FROM matchups").fetchone()[0]
                db.execute("UPDATE matchups SET skill_activations=? WHERE id=?", (bytes(bad_v2), max_id))
                db.commit()

            proc2 = self._run_aggregator(
                script_path, root, full_dir, root / "out-bad2", bundle_sha, workers=2, grouped=True, check=False
            )
            self.assertNotEqual(proc2.returncode, 0)
            self.assertIn("forced activation requires a nonzero source skill ID", proc2.stderr)


if __name__ == "__main__":
    unittest.main()
