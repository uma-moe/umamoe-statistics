import contextlib
import gzip
import hashlib
import json
import os
import pathlib
import shutil
import sqlite3
import struct
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import backfill_catalogue as bc
import campaigns
import r2_publish
from tests.test_pipeline_e2e_synthetic import _make_resource_bundle, _simulate_worker_result
from tests.test_r2_publish import FakeR2Client


def _write_synthetic_export(
    dest: pathlib.Path,
    *,
    snapshot_id: str,
    cm_id: str,
    created_at: str,
    cfg: dict,
    include_historical: bool = True,
) -> None:
    lines = []
    snapshot_rec = {
        "type": "snapshot",
        "data": {
            "snapshot_id": snapshot_id,
            "description": f"{cm_id.upper()} · 10 million races",
            "created_at": created_at,
            "enabled": True,
            "source_manifest_sha256": "a" * 64,
            "base_input": {
                "schemaVersion": 2,
                "courseId": cfg["course_id"],
                "season": cfg["season"],
                "weather": cfg["weather"],
                "groundCondition": cfg["ground_name"],
                "raceType": 8,
                "time": 2,
                "isDirtGrade": 1 if cfg.get("surface_index", 0) == 1 else 0,
            },
            "public_metadata": {
                "schemaVersion": 1,
                "snapshotId": snapshot_id,
                "cmId": cm_id,
                "raceInstanceId": cfg["event_id"],
                "startTimeType": 1,
                "label": f"{cm_id.upper()} · 10 million races",
                "meta": {
                    "window": created_at[:10],
                    "capturedThrough": created_at[:10],
                    "course": cfg["course"],
                    "courseSurface": cfg["surface"],
                    "courseDistance": cfg["distance"],
                    "conditions": cfg["conditions"],
                },
            },
        },
    }
    lines.append(json.dumps(snapshot_rec))

    # Include private owner records with viewer_ids that must NEVER leak into outputs.
    for owner_idx in range(4):
        lines.append(
            json.dumps(
                {
                    "type": "owner",
                    "data": {
                        "snapshot_id": snapshot_id,
                        "owner_key": f"p{owner_idx}",
                        "viewer_id": f"99900000000{owner_idx}",
                    },
                }
            )
        )

    builds = []
    style_names = ["nige", "senkou", "sashi", "oikomi"]
    for owner_idx in range(3):
        team_build_ids = []
        card_ids = []
        chara_ids = []
        styles = []
        for slot in range(3):
            card_id = (1001 + owner_idx * 3 + slot) * 100 + 1
            chara_id = card_id // 100
            style_idx = (slot % 4) + 1
            bid = hashlib.sha256(f"{snapshot_id}:b:{owner_idx}:{slot}".encode()).hexdigest()
            team_build_ids.append(bid)
            card_ids.append(card_id)
            chara_ids.append(chara_id)
            styles.append(style_idx)
            builds.append(
                {
                    "type": "build",
                    "data": {
                        "snapshot_id": snapshot_id,
                        "build_id": bid,
                        "card_id": card_id,
                        "chara_id": chara_id,
                        "running_style": style_idx,
                        "popularity_score": 25000.0,
                        "display_name": f"Uma {owner_idx}-{slot}",
                        "input": {
                            "horseIndex": 0,
                            "frameOrder": 0,
                            "gateNumber": 1,
                            "popularity": 1,
                            "teamId": 1,
                            "teamMemberId": slot + 1,
                            "singleModeTeamRank": 0,
                            "singleModeWinCount": 12 + slot,
                            "fanCount": 310000 + owner_idx * 1000 + slot,
                            "identity": {"charaId": chara_id, "cardId": card_id, "viewerId": 1, "mobId": 0, "isUser": True},
                            "runningStyle": style_names[style_idx - 1],
                            "rawStats": {"speed": 1400, "stamina": 1100, "power": 1200, "guts": 900, "wisdom": 1000},
                            "motivation": 5,
                            "distanceAptitude": "s",
                            "surfaceAptitude": "a",
                            "strategyAptitude": "a",
                            "uniqueSkillLevel": 4,
                            "skills": [
                                {"skillId": 20013, "level": 1},
                                {"skillId": 20014, "level": 1},
                            ],
                        },
                        "public_data": {
                            "card": card_id,
                            "chara": chara_id,
                            "style": style_idx,
                            "racingStyle": style_idx,
                            "score": 25000,
                            "stats": [1400, 1100, 1200, 900, 1000],
                            "aptitudes": ["S", "A", "A"],
                            "skills": [[20013, 1], [20014, 1]],
                            "trainedIds": [],
                            "deck": [{"position": 1, "id": 30001, "lb": 4, "exp": 20000}],
                            "parents": [
                                {
                                    "positionId": 10,
                                    "cardId": 100101,
                                    "rank": 10,
                                    "factors": [{"id": 101, "level": 3}],
                                }
                            ],
                        },
                    },
                }
            )
        tid = hashlib.sha256(f"{snapshot_id}:t:{owner_idx}".encode()).hexdigest()
        lines.append(
            json.dumps(
                {
                    "type": "team",
                    "data": {
                        "snapshot_id": snapshot_id,
                        "team_id": tid,
                        "owner_key": f"p{owner_idx}",
                        "viewer_id": f"99900000000{owner_idx}",
                        "display_name": f"Team {owner_idx}",
                        "member_build_ids": team_build_ids,
                        "member_card_ids": card_ids,
                        "member_chara_ids": chara_ids,
                        "member_styles": styles,
                        "search_document": f"team {owner_idx}",
                        "evaluation_races": 1000,
                        "team_wins": 300 + owner_idx * 25,
                        "member_wins": [150, 100, 50 + owner_idx * 25],
                        "is_benched": False,
                        "bench_reason": None,
                        "bench_date": None,
                        "evaluation_snapshot_id": None,
                        "is_new_today": False,
                        "is_historical": False,
                    },
                }
            )
        )

    if include_historical:
        hist_bid = hashlib.sha256(f"{snapshot_id}:hist:b".encode()).hexdigest()
        builds.append(
            {
                "type": "build",
                "data": {
                    "snapshot_id": snapshot_id,
                    "build_id": hist_bid,
                    "card_id": 101001,
                    "chara_id": 1010,
                    "running_style": 1,
                    "popularity_score": 21000.0,
                    "display_name": "Hist Uma",
                    "input": {
                        "fanCount": 150000,
                        "singleModeWinCount": 7,
                        "runningStyle": "nige",
                        "rawStats": {"speed": 1200, "stamina": 1000, "power": 1000, "guts": 800, "wisdom": 900},
                        "distanceAptitude": "a",
                        "surfaceAptitude": "a",
                        "strategyAptitude": "a",
                        "skills": [{"skillId": 20013, "level": 1}],
                    },
                    "public_data": {
                        "card": 101001,
                        "chara": 1010,
                        "style": 1,
                        "racingStyle": 1,
                        "score": 21000,
                        "stats": [1200, 1000, 1000, 800, 900],
                        "aptitudes": ["A", "A", "A"],
                        "skills": [[20013, 1]],
                        "deck": [],
                        "parents": [],
                    },
                },
            }
        )
        lines.append(
            json.dumps(
                {
                    "type": "team",
                    "data": {
                        "snapshot_id": snapshot_id,
                        "team_id": hashlib.sha256(f"{snapshot_id}:hist:t".encode()).hexdigest(),
                        "owner_key": "p3",
                        "viewer_id": "999000000003",
                        "display_name": "Historical Team",
                        "member_build_ids": [hist_bid, hist_bid, hist_bid],
                        "member_card_ids": [101001, 101001, 101001],
                        "member_chara_ids": [1010, 1010, 1010],
                        "member_styles": [1, 1, 1],
                        "search_document": "hist",
                        "evaluation_races": 500,
                        "team_wins": 10,
                        "member_wins": [5, 3, 2],
                        "is_benched": True,
                        "bench_reason": "95% interval separated",
                        "bench_date": "2026-09-18",
                        "evaluation_snapshot_id": snapshot_id,
                        "is_new_today": False,
                        "is_historical": True,
                    },
                }
            )
        )

    for b in builds:
        lines.append(json.dumps(b))

    with gzip.open(dest, "wt", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


class BackfillCatalogueTests(unittest.TestCase):
    def test_discover_export_files_skips_reconstructed_and_sorts_chronologically(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _write_synthetic_export(
                root / "cm22-2026-11-26-teams-and-builds.jsonl.gz",
                snapshot_id="cm22-2026-11-26",
                cm_id="cm22",
                created_at="2026-11-26T16:13:53+00:00",
                cfg=campaigns.CAMPAIGNS["cm22"],
            )
            _write_synthetic_export(
                root / "cm16-post-20260918-10m-teams-and-builds.jsonl.gz",
                snapshot_id="cm16-post-20260918-10m",
                cm_id="cm16-post",
                created_at="2026-07-17T00:00:00+00:00",
                cfg=campaigns.CAMPAIGNS["cm16-post"],
            )
            with gzip.open(root / "cm10-reconstructed-captures-teams-and-builds.jsonl.gz", "wt", encoding="utf-8") as f:
                f.write(json.dumps({"type": "snapshot", "data": {"snapshot_id": "cm10-reconstructed-captures", "base_input": None, "created_at": "2026-01-01T00:00:00Z"}}) + "\n")

            found = bc.discover_export_files(root)
            self.assertEqual([sid for _, sid, _ in found], ["cm16-post-20260918-10m", "cm22-2026-11-26"])

            filtered = bc.discover_export_files(root, {"cm16-post-20260918-10m"})
            self.assertEqual([sid for _, sid, _ in filtered], ["cm16-post-20260918-10m"])

    def test_r2_manifest_preserves_historical_published_at_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_root = pathlib.Path(tmp)
            fake = FakeR2Client()
            fake.put_object(
                Bucket="umamoe-data",
                Key="cm/manifest.json",
                Body=json.dumps(
                    {
                        "schemaVersion": 1,
                        "snapshots": [
                            {"snapshotId": "cm23-2026-12-03", "publishedAt": "2026-12-03T18:02:11+00:00"},
                        ],
                    }
                ).encode("utf-8"),
            )
            manifest = r2_publish.publish_usage_and_activate_manifest(
                out_root,
                {"snapshotId": "cm16-post-20260918-10m", "cmId": "cm16-post"},
                {"totalPlayers": 3},
                published_at="2026-07-17T00:00:00+00:00",
                client=fake,
                bucket="umamoe-data",
                prefix="cm",
            )
            self.assertEqual(
                [s["snapshotId"] for s in manifest["snapshots"]],
                ["cm23-2026-12-03", "cm16-post-20260918-10m"],
            )

    def test_end_to_end_synthetic_backfill_pipeline_emits_fans_wins_skills_and_zero_pii(self):
        cfg = campaigns.CAMPAIGNS["cm16-post"]
        sid = "cm16-post-20260918-10m"

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            state_root = tmp_path / "state"
            export_path = tmp_path / f"{sid}-teams-and-builds.jsonl.gz"
            _write_synthetic_export(
                export_path,
                snapshot_id=sid,
                cm_id="cm16-post",
                created_at="2026-07-17T00:00:00+00:00",
                cfg=cfg,
                include_historical=True,
            )

            bundle_dir, bundle_sha = _make_resource_bundle(state_root / "resources" / "synth", cfg)
            # Ensure cm16-post course_id (10501) is present in simulator_courses.json
            courses_path = pathlib.Path(bundle_dir) / "simulator_courses.json"
            courses_doc = json.loads(courses_path.read_text(encoding="utf-8"))
            courses_doc["courses"].append({"course_id": int(cfg["course_id"]), "distance": 1200})
            raw_courses = json.dumps(courses_doc, separators=(",", ":")).encode("utf-8")
            courses_path.write_bytes(raw_courses)
            bm_path = pathlib.Path(bundle_dir) / "bundle-manifest.json"
            bm = json.loads(bm_path.read_text(encoding="utf-8"))
            bm["files"]["simulator_courses.json"] = hashlib.sha256(raw_courses).hexdigest()
            bm_bytes = (json.dumps(bm, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
            bm_path.write_bytes(bm_bytes)
            bundle_sha = hashlib.sha256(bm_bytes).hexdigest()

            fake_r2 = FakeR2Client()
            with mock.patch.dict(
                os.environ,
                {
                    "CM_STATE_ROOT": str(state_root),
                    "CM_RESOURCES_DIR": bundle_dir,
                    "CM_RESOURCE_BUNDLE_SHA256": bundle_sha,
                    "R2_DATA_BUCKET": "umamoe-data",
                    "R2_CM_PREFIX": "cm",
                },
            ), mock.patch.object(
                bc,
                "fetch_and_freeze",
                return_value={"version": "2026.12.01-synth", "bundleDir": bundle_dir, "bundleSha256": bundle_sha},
            ):
                state = bc.process_export(
                    None,
                    export_path,
                    budget=30,
                    r2_client=fake_r2,
                    simulate_fn=lambda full_dir: _simulate_worker_result(full_dir, with_skills=True),
                )

            self.assertEqual(state["phase"], "complete")
            run_root = state_root / "cm16-post" / "runs" / f"backfill-{sid}"
            data_dir = run_root / "snapshot" / "data" / sid

            snapshot_doc = json.loads((data_dir / "snapshot.json").read_text(encoding="utf-8"))
            self.assertEqual(snapshot_doc["snapshotId"], sid)
            self.assertEqual(snapshot_doc["cmId"], "cm16-post")
            self.assertEqual(snapshot_doc["skillAnalysis"], {"schemaVersion": 2})
            self.assertEqual(snapshot_doc["playerUsage"], {"schemaVersion": 1})

            summary_doc = json.loads((data_dir / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary_doc["playerUsage"], {"schemaVersion": 1})

            team_shard = json.loads(gzip.decompress((data_dir / "teams" / "0.json.gz").read_bytes()))
            self.assertEqual(len(team_shard["teams"]), 3)
            expected_orig_ids = {
                hashlib.sha256(f"{sid}:t:{owner_idx}".encode()).hexdigest() for owner_idx in range(3)
            }
            self.assertEqual(set(team_shard["teams"].keys()), expected_orig_ids)
            for team in team_shard["teams"].values():
                for member in team["members"]:
                    self.assertGreaterEqual(member["fans"], 310000)
                    self.assertGreaterEqual(member["wins"], 12)
                    self.assertEqual(len(member["deck"]), 1)
                    self.assertEqual(len(member["parents"]), 1)

            # Verify no private viewer_id leaked into any R2 uploaded payload.
            self.assertIn(("umamoe-data", f"cm/{sid}/teams/0.json"), fake_r2.objects)
            for (_bucket, key), obj in fake_r2.objects.items():
                body = gzip.decompress(obj["body"]) if obj["extra"].get("ContentEncoding") == "gzip" else obj["body"]
                self.assertNotIn(b"99900000000", body, f"Leaked viewer_id in R2 object {key}")

            # When published to Postgres + R2, local snapshot/data/ is cleaned up while receipts stay.
            fake_db = mock.MagicMock()
            fake_cur = mock.MagicMock()
            fake_cur.fetchone.return_value = None
            fake_db.cursor.return_value.__enter__.return_value = fake_cur
            with mock.patch.dict(
                os.environ,
                {
                    "CM_STATE_ROOT": str(state_root),
                    "CM_RESOURCES_DIR": bundle_dir,
                    "CM_RESOURCE_BUNDLE_SHA256": bundle_sha,
                    "R2_DATA_BUCKET": "umamoe-data",
                    "R2_CM_PREFIX": "cm",
                },
            ), mock.patch.object(
                bc,
                "fetch_and_freeze",
                return_value={"version": "2026.12.01-synth", "bundleDir": bundle_dir, "bundleSha256": bundle_sha},
            ), mock.patch.object(
                bc,
                "_publish_backfill_to_postgres",
                return_value={"snapshotId": sid, "activeTeams": 3},
            ):
                published_state = bc.process_export(
                    fake_db,
                    export_path,
                    budget=30,
                    overwrite=True,
                    r2_client=fake_r2,
                    simulate_fn=lambda full_dir: _simulate_worker_result(full_dir, with_skills=True),
                )
            self.assertTrue(published_state["published"])
            self.assertFalse((run_root / "snapshot" / "data").exists())
            self.assertTrue((run_root / "snapshot" / "archive.json").is_file())
            self.assertTrue((run_root / "state.private.json").is_file())


if __name__ == "__main__":
    unittest.main()
