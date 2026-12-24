import contextlib
import gzip
import hashlib
import json
import os
import pathlib
import shutil
import sqlite3
import struct
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import campaigns


def _make_resource_bundle(bundle_dir: pathlib.Path, cfg: dict) -> tuple[str, str]:
    bundle_dir.mkdir(parents=True, exist_ok=True)
    sim_skills = {
        "skills": [
            {"skill_id": 20013, "rarity": 1, "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1500}]}]},
            {"skill_id": 20014, "rarity": 1, "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1200}]}]},
            {"skill_id": 201091, "rarity": 2, "alternatives": [{"effects": [{"effect_type": 21, "modifier": -1500}]}]},
        ]
    }
    skills_ui = [
        {"skill_id": 20013, "name": "Corner Recovery", "rarity": 1, "base_cost": 180, "icon": "utx_ico_skill_20013.webp"},
        {"skill_id": 20014, "name": "Straightaway Recovery", "rarity": 1, "base_cost": 180, "icon": "utx_ico_skill_20014.webp"},
        {"skill_id": 201091, "name": "Murmur", "rarity": 2, "base_cost": 180, "icon": "utx_ico_skill_20042.webp"},
    ]
    chars = [
        {"id": 100101 + i * 100, "name_en": f"Uma {i}", "title_en": "[Original]"}
        for i in range(1, 13)
    ]
    char_names = {
        str(1001 + i): {"name_en": f"Uma {i}", "skins": {"01": "Original"}}
        for i in range(1, 13)
    }
    supports = [{"id": 30001, "name": "Kitasan Black"}]
    courses = {
        "courses": [
            {"course_id": int(cfg["course_id"]), "distance": int(cfg.get("distance_m", 1600))},
            {"course_id": 10506, "distance": 2400},
            {"course_id": 10808, "distance": 2000},
        ]
    }
    room_match_races = {
        "champions_meetings": [
            {"id": 22, "races": [{"race_instance_id": int(cfg["event_id"]), "course_set_id": int(cfg["course_id"])}]}
        ]
    }
    artifacts = {
        "simulator_skills.json": sim_skills,
        "skills.json": skills_ui,
        "character.json": chars,
        "character_names.json": char_names,
        "support-cards-db.json": supports,
        "simulator_courses.json": courses,
        "room_match_races.json": room_match_races,
    }
    file_hashes = {}
    for name, payload in artifacts.items():
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        (bundle_dir / name).write_bytes(raw)
        file_hashes[name] = hashlib.sha256(raw).hexdigest()
    meta = {
        "schemaVersion": 1,
        "version": "2026.12.01-synth",
        "files": file_hashes,
    }
    manifest_path = bundle_dir / "bundle-manifest.json"
    manifest_bytes = (json.dumps(meta, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    return str(bundle_dir), hashlib.sha256(manifest_bytes).hexdigest()


def _make_capture(campaign: str, cfg: dict, owner_viewer_id: int, base_card_idx: int) -> dict:
    trained = []
    for slot in range(3):
        card_id = (1001 + base_card_idx * 3 + slot) * 100 + 1
        trained.append(
            {
                "viewer_id": owner_viewer_id,
                "trained_chara_id": owner_viewer_id * 10 + slot + 1,
                "card_id": card_id,
                "running_style": (slot % 4) + 1,
                "speed": 1400,
                "stamina": 1100,
                "power": 1200,
                "guts": 900,
                "wiz": 1000,
                "wins": 5,
                "fans": 250000,
                "rank_score": 28000,
                "proper_distance_short": 4,
                "proper_distance_mile": 7,
                "proper_distance_middle": 7,
                "proper_distance_long": 3,
                "proper_running_style_nige": 7,
                "proper_running_style_senko": 7,
                "proper_running_style_sashi": 7,
                "proper_running_style_oikomi": 7,
                "proper_ground_turf": 7,
                "proper_ground_dirt": 2,
                "skill_array": [{"skill_id": 20013, "level": 1}, {"skill_id": 20014, "level": 1}],
                "support_card_list": [{"position": 1, "support_card_id": 30001, "limit_break_count": 4, "exp": 0}] if slot == 0 else [],
                "succession_chara_array": [],
            }
        )
    return {
        "campaign_id": campaign,
        "collected_at": "2026-11-08T07:00:00Z",
        "room_info": {
            "race_instance_id": cfg["event_id"],
            "season": cfg["season"],
            "weather": cfg["weather"],
            "ground_condition": cfg["ground"],
            "entry_num": 9,
        },
        "owner": {"viewer_id": owner_viewer_id},
        "team_key": {
            "owner_viewer_id": owner_viewer_id,
            "owner_trained_chara_ids": [r["trained_chara_id"] for r in trained],
        },
        "room_user_detail": {
            "viewer_id": owner_viewer_id,
            "trained_chara_array": trained,
        },
    }


def _v2_single_activation_blob(skill_index: int = 0, distance_m: int = 400) -> bytes:
    """Build a valid v2 skill_activations blob with 1 natural activation on runner 0."""
    header = struct.pack("<B9H", 2, 1, 0, 0, 0, 0, 0, 0, 0, 0)
    packed_event = (skill_index & 0xFF) | ((distance_m & 0xFFF) << 8)
    event_bytes = packed_event.to_bytes(3, "little")
    flags_byte = b"\x00"
    return header + event_bytes + flags_byte


def _simulate_worker_result(stage_dir: pathlib.Path, with_skills: bool = False) -> None:
    sql_files = list(stage_dir.glob("-*.sqlite"))
    assert len(sql_files) == 1
    src = sql_files[0]
    gz_files = list(stage_dir.glob("-*.sqlite.gz"))
    assert len(gz_files) == 1
    input_sha = hashlib.sha256(gz_files[0].read_bytes()).hexdigest()

    (stage_dir / "submission.json").write_text(
        json.dumps({"localFilename": gz_files[0].name, "sha256": input_sha}),
        encoding="utf-8",
    )

    result = stage_dir / "result.sqlite"
    shutil.copy2(src, result)
    with contextlib.closing(sqlite3.connect(result)) as db:
        db.execute("ALTER TABLE matchups ADD COLUMN finishing_order BLOB")
        if with_skills:
            db.execute("ALTER TABLE matchups ADD COLUMN skill_activations BLOB")
        ids = [r[0] for r in db.execute("SELECT id FROM matchups ORDER BY id").fetchall()]
        blob_order = bytes(range(9))
        if with_skills:
            blob_act = _v2_single_activation_blob()
            db.executemany(
                "UPDATE matchups SET finishing_order = ?, skill_activations = ? WHERE id = ?",
                [(blob_order, blob_act, rid) for rid in ids],
            )
        else:
            db.executemany(
                "UPDATE matchups SET finishing_order = ? WHERE id = ?",
                [(blob_order, rid) for rid in ids],
            )
        db.commit()

    (stage_dir / "remote-status.json").write_text(
        json.dumps(
            {
                "state": "done",
                "races_completed": len(ids),
                "input_sha256": input_sha,
                "result_sha256": hashlib.sha256(result.read_bytes()).hexdigest(),
                "binary": "synth-bin-v1",
                "resources": "synth-res-v1",
            }
        ),
        encoding="utf-8",
    )


class SyntheticPipelineE2ETests(unittest.TestCase):
    def test_end_to_end_synthetic_pipeline_without_umdb(self):
        pkg_root = pathlib.Path(__file__).resolve().parent.parent
        tools_root = pkg_root / "tools"
        node = os.environ.get("CM20_NODE") or shutil.which("node") or "node"
        cfg = campaigns.CAMPAIGNS["cm22"]
        date = "2026-11-08"
        sid = f"cm22-{date}"

        with tempfile.TemporaryDirectory() as tmp:
            state_root = pathlib.Path(tmp) / "state"
            run_root = state_root / "cm22" / "runs" / date
            captures_dir = run_root / "captures"
            screen_dir = run_root / "screen"
            full_dir = run_root / "full"
            output_dir = run_root / "snapshot"
            skills_dir = output_dir / "skills.private"
            captures_dir.mkdir(parents=True)

            bundle_dir, bundle_sha = _make_resource_bundle(state_root / "resources" / "synth", cfg)
            for idx in range(3):
                cap = _make_capture("cm22", cfg, owner_viewer_id=9000 + idx, base_card_idx=idx)
                (captures_dir / f"cap_{idx}.json").write_text(
                    json.dumps(cap), encoding="utf-8"
                )

            env = {
                **os.environ,
                **campaigns.campaign_environment("cm22"),
                "CM_STATE_ROOT": str(state_root),
                "CM_RESOURCES_DIR": bundle_dir,
                "CM_RESOURCE_BUNDLE_SHA256": bundle_sha,
                "CM20_PRIORS": "",
                "CM20_FORCE_SCREEN": "1",
                "CM20_SCREEN_BUDGET": "30",
                "CM_FULL_BUDGET": "30",
                "CM20_FULL_BUDGET": "30",
                "CM20_FULL_RUN_FIRST": "1",
                "CM20_GENERATOR_SEED": "12345",
                "CM20_JOB_BASENAME": "-umamoe-cm22-screen",
                "BACKFILL_ROOT": str(run_root),
                "SIMDATA_DAILY_SKILLS": "1",
                "SIMDATA_CM_ID": "cm22",
                "BACKFILL_SNAPSHOT_ID": sid,
                "SIMDATA_SKILL_RESULT_ROOT": str(full_dir),
                "SIMDATA_SKILL_OUTPUT": str(skills_dir),
                "SIMDATA_PREVIEW_ROOT": str(output_dir),
                "SIMDATA_SKILL_ROOT": str(skills_dir),
                "SIMDATA_SKILL_DECODER_DIR": str(pkg_root / "skill_decoder"),
                "PYTHONPATH": f"{pkg_root}{os.pathsep}{pkg_root / 'skill_decoder'}",
            }

            subprocess.run(
                [node, str(tools_root / "build-cm20-screening.mjs"), str(captures_dir), str(screen_dir)],
                cwd=pkg_root,
                env=env,
                check=True,
            )
            _simulate_worker_result(screen_dir, with_skills=False)

            subprocess.run(
                [node, str(tools_root / "build-cm20-publication.mjs"), str(full_dir)],
                cwd=pkg_root,
                env={**env, "CM20_SCREEN_ROOT": str(screen_dir), "CM20_JOB_BASENAME": "-umamoe-cm22-full"},
                check=True,
            )
            _simulate_worker_result(full_dir, with_skills=True)

            preview_env = {
                **env,
                "CM20_RESULT_ROOT": str(full_dir),
                "CM20_OUTPUT_ROOT": str(output_dir),
                "CM20_SNAPSHOT_ID": sid,
                "CM20_STUDY_DATE": date,
                "CM20_SNAPSHOT_LABEL": f"CM22 · {date} · Synthetic",
            }
            subprocess.run(
                [sys.executable, "-u", str(tools_root / "build-cm20-local-preview.py")],
                cwd=pkg_root,
                env=preview_env,
                check=True,
            )
            subprocess.run(
                [node, str(tools_root / "finalize-cm20-local-preview.mjs")],
                cwd=pkg_root,
                env=preview_env,
                check=True,
            )
            subprocess.run(
                [sys.executable, "-u", str(pkg_root / "aggregate_skills.py")],
                cwd=pkg_root,
                env=preview_env,
                check=True,
            )
            subprocess.run(
                [node, str(tools_root / "finalize-simdata-skill-assets.mjs")],
                cwd=pkg_root,
                env=preview_env,
                check=True,
            )

            validation = json.loads((output_dir / "validation.json").read_text(encoding="utf-8"))
            self.assertEqual(validation["races"], 30)
            self.assertEqual(validation["teams"], 3)
            self.assertEqual(validation["wins"], 30)
            self.assertEqual(validation["teamExposures"], 90)
            self.assertEqual(validation["runnerExposures"], 270)

            full_manifest = json.loads((full_dir / "manifest.json").read_text(encoding="utf-8"))
            self.assertIn("All 30 publication races", full_manifest["publication"]["notes"])

            summary = json.loads((output_dir / "data" / sid / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(sum(s["individualWins"] for s in summary["styles"]), 30)
            self.assertEqual(sum(s["runnerExposures"] for s in summary["styles"]), 270)
            style_by_id = {s["style"]: s for s in summary["styles"]}
            for subject_key, subject_buckets in summary["fieldSaturation"].items():
                expected_style = style_by_id[int(subject_key)]
                for other_buckets in subject_buckets.values():
                    self.assertEqual(sum(b["entries"] for b in other_buckets), expected_style["runnerExposures"])
                    self.assertEqual(sum(b["wins"] for b in other_buckets), expected_style["individualWins"])

            manifest = json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))
            snap = manifest["snapshots"][0]
            self.assertEqual(snap["snapshotId"], sid)
            self.assertEqual(snap["skillAnalysis"]["schemaVersion"], 2)
            self.assertEqual(snap["supportCardUsage"], {"schemaVersion": 1})

            support_cards = json.loads((output_dir / "data" / sid / "support-cards.json").read_text(encoding="utf-8"))
            self.assertEqual(support_cards["snapshotId"], sid)
            self.assertEqual(support_cards["totals"]["teams"], 3)
            self.assertEqual(support_cards["totals"]["runners"], 9)
            self.assertEqual(support_cards["totals"]["topTeams"], 1)
            self.assertEqual(support_cards["totals"]["runnersWithDeck"], 3)
            self.assertEqual([c["id"] for c in support_cards["cards"]], [30001])
            self.assertEqual(support_cards["cards"][0]["owners"], 3)
            self.assertEqual(support_cards["cards"][0]["limitBreaks"], [0, 0, 0, 0, 3])
            for card in support_cards["cards"]:
                self.assertEqual(sum(card["limitBreaks"]), card["runners"])
                self.assertLessEqual(card["individualWins"], 30)
                self.assertLessEqual(card["individualWins"], card["runnerTop3"])
                self.assertLessEqual(card["runnerTop3"], card["runnerExposures"])

            overview = json.loads(
                gzip.decompress((output_dir / "data" / sid / "skills" / "overview.json.gz").read_bytes())
            )
            ready = json.loads((skills_dir / "ready.private.json").read_text(encoding="utf-8"))
            self.assertEqual(overview["races"], 30)
            self.assertEqual(overview["courseDistance"], 1600)
            self.assertGreater(len(overview["rows"]), 0)
            self.assertEqual(ready["activations"], 30)
            self.assertTrue((output_dir / "data" / sid / "performers.json.gz").is_file())

            team_shard = json.loads(
                gzip.decompress((output_dir / "data" / sid / "teams" / "0.json.gz").read_bytes())
            )
            self.assertEqual(len(team_shard["teams"]), 3)
            for team in team_shard["teams"].values():
                self.assertEqual(len(team["members"]), 3)
                for member in team["members"]:
                    self.assertEqual(member["fans"], 250000)
                    self.assertEqual(member["wins"], 5)

    def test_hmac_team_ids_stay_identical_across_days_and_shifted_catalogue_indices(self):
        pkg_root = pathlib.Path(__file__).resolve().parent.parent
        tools_root = pkg_root / "tools"
        node = os.environ.get("CM20_NODE") or shutil.which("node") or "node"
        cfg = campaigns.CAMPAIGNS["cm22"]
        hmac_key = "ab" * 32

        with tempfile.TemporaryDirectory() as tmp:
            state_root = pathlib.Path(tmp) / "state"
            bundle_dir, bundle_sha = _make_resource_bundle(state_root / "resources" / "synth", cfg)

            def run_day(date: str, owners: list[tuple[int, int]]) -> dict[tuple[int, int, int], str]:
                sid = f"cm22-{date}"
                run_root = state_root / "cm22" / "runs" / date
                captures_dir = run_root / "captures"
                screen_dir = run_root / "screen"
                full_dir = run_root / "full"
                output_dir = run_root / "snapshot"
                captures_dir.mkdir(parents=True)
                for i, (viewer_id, base_card_idx) in enumerate(owners):
                    cap = _make_capture("cm22", cfg, owner_viewer_id=viewer_id, base_card_idx=base_card_idx)
                    (captures_dir / f"cap_{i}.json").write_text(json.dumps(cap), encoding="utf-8")

                env = {
                    **os.environ,
                    **campaigns.campaign_environment("cm22"),
                    "CM_STATE_ROOT": str(state_root),
                    "CM_RESOURCES_DIR": bundle_dir,
                    "CM_RESOURCE_BUNDLE_SHA256": bundle_sha,
                    "CM_TEAM_ID_HMAC_KEY": hmac_key,
                    "CM20_PRIORS": "",
                    "CM20_FORCE_SCREEN": "1",
                    "CM20_SCREEN_BUDGET": "36",
                    "CM_FULL_BUDGET": "36",
                    "CM20_FULL_BUDGET": "36",
                    "CM20_FULL_RUN_FIRST": "1",
                    "CM20_GENERATOR_SEED": "54321",
                    "CM20_JOB_BASENAME": f"-umamoe-cm22-{date}-screen",
                    "SIMDATA_CM_ID": "cm22",
                    "PYTHONPATH": f"{pkg_root}{os.pathsep}{pkg_root / 'skill_decoder'}",
                }
                subprocess.run(
                    [node, str(tools_root / "build-cm20-screening.mjs"), str(captures_dir), str(screen_dir)],
                    cwd=pkg_root,
                    env=env,
                    check=True,
                )
                _simulate_worker_result(screen_dir, with_skills=False)
                subprocess.run(
                    [node, str(tools_root / "build-cm20-publication.mjs"), str(full_dir)],
                    cwd=pkg_root,
                    env={**env, "CM20_SCREEN_ROOT": str(screen_dir), "CM20_JOB_BASENAME": f"-umamoe-cm22-{date}-full"},
                    check=True,
                )
                _simulate_worker_result(full_dir, with_skills=False)
                preview_env = {
                    **env,
                    "CM20_RESULT_ROOT": str(full_dir),
                    "CM20_OUTPUT_ROOT": str(output_dir),
                    "CM20_SNAPSHOT_ID": sid,
                    "CM20_STUDY_DATE": date,
                    "CM20_SNAPSHOT_LABEL": f"CM22 · {date} · Synthetic",
                }
                subprocess.run(
                    [sys.executable, "-u", str(tools_root / "build-cm20-local-preview.py")],
                    cwd=pkg_root,
                    env=preview_env,
                    check=True,
                )
                shard_bytes = gzip.decompress((output_dir / "data" / sid / "teams" / "0.json.gz").read_bytes())
                self.assertNotIn(hmac_key.encode(), shard_bytes)
                for viewer_id, _ in owners:
                    self.assertNotIn(str(viewer_id).encode(), shard_bytes)
                shard = json.loads(shard_bytes)
                return {
                    tuple(m["card"] for m in team["members"]): tid
                    for tid, team in shard["teams"].items()
                }

            day1 = run_day("2026-11-08", [(911000001, 0), (911000002, 1), (911000003, 2)])
            # Prepend a new owner with a lower viewer_id (811000000) on Day 2 so every returning
            # owner's owner_index and row team_id shifts by +1 in the screening catalogue.
            day2 = run_day("2026-11-09", [(811000000, 3), (911000001, 0), (911000002, 1), (911000003, 2)])

            self.assertEqual(len(day1), 3)
            self.assertEqual(len(day2), 4)
            for cards_key, tid in day1.items():
                self.assertEqual(day2[cards_key], tid)


if __name__ == "__main__":
    unittest.main()
