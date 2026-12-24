"""Resumable 10M-race re-simulation backfill for exported CM16-22 catalogues.

Reads `*-teams-and-builds.jsonl.gz` exports (ignoring private owner/viewer_id
records), schedules a strength- and archetype-balanced publication run per CM,
submits to the Storage Box bulk simulator, runs the standard preview + parallel
skill aggregation pipeline, publishes to R2 and PostgreSQL preserving historical
manifest ordering and CM20-22 historical teams, and cleans up intermediates
between snapshots.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import gzip
import hashlib
import json
import os
import pathlib
import re
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from psycopg2.extras import Json, execute_values

PKG_ROOT = pathlib.Path(__file__).resolve().parent
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

import pipeline as p
from campaigns import CAMPAIGNS, campaign_root
from player_usage import precompute_player_usage
from r2_publish import publish_snapshot_assets, publish_usage_and_activate_manifest
from resources import fetch_and_freeze, load_skills, recompute_public_data_skill_points, verify_resource_bundle
from storagebox import get_storagebox

TOOLS_DIR = PKG_ROOT / "tools"
NODE = os.environ.get("CM20_NODE") or shutil.which("node") or "node"
PYTHON = os.environ.get("CM20_PYTHON") or sys.executable
BACKFILL_LOCK_KEY = (800099, 810)

STYLE_TO_SIM = {
    "nige": "Nige",
    "senkou": "Senko",
    "senko": "Senko",
    "sashi": "Sashi",
    "oikomi": "Oikomi",
    "oonige": "Oonige",
}
NATIVE_STYLE_INDEX = {"Nige": 0, "Senko": 1, "Sashi": 2, "Oikomi": 3, "Oonige": 0}
GROUND_TO_INT = {"good": 1, "yielding": 2, "soft": 3, "heavy": 4}
DISTANCE_TO_INDEX = {"sprint": 0, "short": 0, "mile": 1, "medium": 2, "middle": 2, "long": 3}
SURFACE_TO_INDEX = {"turf": 0, "dirt": 1}


def grade_to_int(grade: str) -> int:
    value = str(grade).strip().lower()
    idx = "gfedcbas".find(value)
    if idx < 0 or len(value) != 1:
        raise ValueError(f"Unsupported aptitude grade: {grade!r}")
    return idx + 1


def owner_sort_key(owner_key: str) -> tuple[int, int, str]:
    m = re.fullmatch(r"p(\d+)", owner_key)
    if m:
        return (0, int(m.group(1)), owner_key)
    return (1, 0, owner_key)


def build_to_runner(inp: dict, slot_index: int, distance_index: int, surface_index: int) -> dict:
    sim_style = STYLE_TO_SIM[str(inp["runningStyle"]).lower()]
    dist_apts = [1, 1, 1, 1]
    dist_apts[distance_index] = grade_to_int(inp["distanceAptitude"])
    ground_apts = [1, 1]
    ground_apts[surface_index] = grade_to_int(inp["surfaceAptitude"])
    style_apts = [1, 1, 1, 1]
    style_apts[NATIVE_STYLE_INDEX[sim_style]] = grade_to_int(inp["strategyAptitude"])
    raw_stats = inp["rawStats"]
    skills = sorted(
        [{"skill_id": int(s["skillId"]), "level": int(s["level"])} for s in inp["skills"]],
        key=lambda s: s["skill_id"],
    )
    return {
        "source_input_index": slot_index,
        "team_member_id": slot_index + 1,
        "frame_order": slot_index + 1,
        "has_viewer_id": bool((inp.get("identity") or {}).get("viewerId", 1)),
        "team_id": 1,
        "stats": {
            "speed": int(raw_stats["speed"]),
            "stamina": int(raw_stats["stamina"]),
            "power": int(raw_stats["power"]),
            "guts": int(raw_stats["guts"]),
            "wisdom": int(raw_stats["wisdom"]),
        },
        "running_style": sim_style,
        "motivation": int(inp.get("motivation", 5)),
        "single_mode_team_rank": int(inp.get("singleModeTeamRank", 0)),
        "single_mode_win_count": int(inp["singleModeWinCount"]),
        "fan_count": int(inp["fanCount"]),
        "aptitudes": {
            "distance": dist_apts,
            "running_style": style_apts,
            "ground": ground_apts,
        },
        "skills": skills,
    }


def public_data_to_source_member(card_id: int, public_data: dict) -> dict:
    deck = [
        {
            "position": int(d.get("position") or 0),
            "support_card_id": int(d["id"]),
            "limit_break_count": int(d.get("lb") or 0),
            "exp": int(d.get("exp") or 0),
        }
        for d in (public_data.get("deck") or [])
    ]
    parents = [
        {
            "position_id": int(pr["positionId"]),
            "card_id": int(pr["cardId"]),
            "rank": int(pr.get("rank") or 0),
            "factor_info_array": [
                {"factor_id": int(f["id"]), "level": int(f.get("level") or 0)}
                for f in (pr.get("factors") or [])
            ],
        }
        for pr in (public_data.get("parents") or [])
    ]
    return {
        "card": int(card_id),
        "score": int(public_data.get("score") or 0),
        "deck": deck,
        "parents": parents,
    }


def enrich_public_data_fans_wins(
    public_data: dict,
    inp: dict,
    skills_map: dict[int, dict] | None = None,
) -> dict:
    out = dict(public_data)
    if out.get("fans") is None and type(inp.get("fanCount")) is int and inp["fanCount"] >= 0:
        out["fans"] = inp["fanCount"]
    if out.get("wins") is None and type(inp.get("singleModeWinCount")) is int and inp["singleModeWinCount"] >= 0:
        out["wins"] = inp["singleModeWinCount"]
    if skills_map is not None:
        sp = recompute_public_data_skill_points(out, skills_map)
        if sp is not None:
            out["skillPoints"] = sp
    return out


def read_snapshot_header(jsonl_gz_path: pathlib.Path) -> dict:
    with gzip.open(jsonl_gz_path, "rt", encoding="utf-8") as handle:
        first = json.loads(handle.readline())
    if first.get("type") != "snapshot":
        raise ValueError(f"{jsonl_gz_path} does not start with a snapshot record")
    return first["data"]


def extract_snapshot_config(snapshot_record: dict) -> dict:
    sid = snapshot_record["snapshot_id"]
    base_input = snapshot_record.get("base_input")
    if not isinstance(base_input, dict):
        raise ValueError(f"Snapshot {sid} has no base_input (reconstructed capture catalogues are unsupported)")
    pm = snapshot_record.get("public_metadata") or {}
    meta = pm.get("meta") or {}
    cm_id = pm.get("cmId") or sid.split("-", 1)[0]
    cfg = CAMPAIGNS.get(cm_id) or {}

    course_id = int(base_input.get("courseId") or cfg["course_id"])
    race_instance_id = int(pm.get("raceInstanceId") or cfg["event_id"])
    season = int(base_input.get("season") or cfg["season"])
    weather = int(base_input.get("weather") or cfg["weather"])
    ground_name = str(base_input.get("groundCondition") or cfg.get("ground_name", "good")).lower()
    ground_condition = GROUND_TO_INT[ground_name]
    race_type = int(base_input.get("raceType") or 8)
    start_time_type = int(pm.get("startTimeType") or 1)

    course_surface = str(meta.get("courseSurface") or cfg.get("surface") or "Turf")
    course_distance = str(meta.get("courseDistance") or cfg.get("distance") or "Medium")
    surface_index = SURFACE_TO_INDEX[course_surface.lower()]
    distance_index = DISTANCE_TO_INDEX[course_distance.lower()]
    captured_through = str(meta.get("capturedThrough") or str(snapshot_record["created_at"])[:10])[:10]

    return {
        "snapshotId": sid,
        "cmId": cm_id,
        "createdAt": str(snapshot_record["created_at"]),
        "description": str(snapshot_record.get("description") or pm.get("label") or sid),
        "label": str(pm.get("label") or snapshot_record.get("description") or sid),
        "window": str(meta.get("window") or captured_through),
        "capturedThrough": captured_through,
        "course": str(meta.get("course") or cfg.get("course") or sid),
        "courseSurface": course_surface,
        "courseDistance": course_distance,
        "conditions": str(meta.get("conditions") or cfg.get("conditions") or ""),
        "courseId": course_id,
        "distanceIndex": distance_index,
        "surfaceIndex": surface_index,
        "setup": {
            "race_instance_id": race_instance_id,
            "race_type": race_type,
            "season": season,
            "weather": weather,
            "ground_condition": ground_condition,
            "start_time_type": start_time_type,
        },
        "baseInput": base_input,
    }


def stage_catalogue(jsonl_gz_path: pathlib.Path, stage_path: pathlib.Path) -> dict:
    """Stream one CM export into a compact SQLite staging DB without reading viewer_id."""
    if stage_path.exists():
        stage_path.unlink()
    stage_path.parent.mkdir(parents=True, exist_ok=True)
    partial = stage_path.with_name(stage_path.name + ".partial")
    partial.unlink(missing_ok=True)

    source_sha = p.digest(jsonl_gz_path)
    snapshot_record = None
    cfg = None

    with contextlib.closing(sqlite3.connect(partial)) as db:
        db.executescript(
            """
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            PRAGMA temp_store=MEMORY;
            CREATE TABLE meta (key TEXT PRIMARY KEY, value_json TEXT NOT NULL);
            CREATE TABLE raw_builds (
                build_id TEXT PRIMARY KEY,
                card_id INTEGER NOT NULL,
                chara_id INTEGER NOT NULL,
                running_style INTEGER NOT NULL,
                popularity_score REAL NOT NULL,
                display_name TEXT NOT NULL,
                input_json TEXT NOT NULL,
                public_data_json TEXT NOT NULL
            );
            CREATE TABLE raw_teams (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                team_id TEXT NOT NULL UNIQUE,
                owner_key TEXT NOT NULL,
                display_name TEXT NOT NULL,
                member_build_ids_json TEXT NOT NULL,
                member_card_ids_json TEXT NOT NULL,
                member_chara_ids_json TEXT NOT NULL,
                member_styles_json TEXT NOT NULL,
                search_document TEXT NOT NULL,
                evaluation_races INTEGER NOT NULL,
                team_wins INTEGER NOT NULL,
                member_wins_json TEXT NOT NULL,
                is_benched INTEGER NOT NULL,
                bench_reason TEXT,
                bench_date TEXT,
                evaluation_snapshot_id TEXT,
                is_new_today INTEGER NOT NULL,
                is_historical INTEGER NOT NULL
            );
            CREATE TABLE players (
                owner_index INTEGER PRIMARY KEY,
                owner_key TEXT NOT NULL UNIQUE
            );
            CREATE TABLE owner_map (
                orig_owner_key TEXT PRIMARY KEY,
                mapped_owner_key TEXT NOT NULL
            );
            CREATE TABLE active_teams (
                id INTEGER PRIMARY KEY,
                owner_index INTEGER NOT NULL REFERENCES players(owner_index),
                signature TEXT NOT NULL,
                runners_json TEXT NOT NULL,
                cards_json TEXT NOT NULL,
                roles_json TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                prior_wins INTEGER NOT NULL,
                prior_n INTEGER NOT NULL,
                UNIQUE(owner_index, signature)
            );
            """
        )

        team_batch = []
        build_batch = []
        insert_team_sql = """
            INSERT INTO raw_teams(
                team_id, owner_key, display_name, member_build_ids_json, member_card_ids_json,
                member_chara_ids_json, member_styles_json, search_document, evaluation_races,
                team_wins, member_wins_json, is_benched, bench_reason, bench_date,
                evaluation_snapshot_id, is_new_today, is_historical
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """
        insert_build_sql = """
            INSERT INTO raw_builds(
                build_id, card_id, chara_id, running_style, popularity_score,
                display_name, input_json, public_data_json
            ) VALUES (?,?,?,?,?,?,?,?)
        """

        with gzip.open(jsonl_gz_path, "rt", encoding="utf-8") as handle:
            for line in handle:
                rec = json.loads(line)
                kind = rec.get("type")
                data = rec.get("data")
                if kind == "snapshot":
                    snapshot_record = data
                    cfg = extract_snapshot_config(snapshot_record)
                elif kind == "owner":
                    continue
                elif kind == "team":
                    team_batch.append(
                        (
                            data["team_id"],
                            data["owner_key"],
                            data.get("display_name") or "",
                            json.dumps(data["member_build_ids"], separators=(",", ":")),
                            json.dumps(data["member_card_ids"], separators=(",", ":")),
                            json.dumps(data["member_chara_ids"], separators=(",", ":")),
                            json.dumps(data["member_styles"], separators=(",", ":")),
                            data.get("search_document") or "",
                            int(data.get("evaluation_races") or 0),
                            int(data.get("team_wins") or 0),
                            json.dumps(data.get("member_wins") or [0, 0, 0], separators=(",", ":")),
                            int(bool(data.get("is_benched"))),
                            data.get("bench_reason"),
                            data.get("bench_date"),
                            data.get("evaluation_snapshot_id"),
                            int(bool(data.get("is_new_today"))),
                            int(bool(data.get("is_historical"))),
                        )
                    )
                    if len(team_batch) >= 2000:
                        db.executemany(insert_team_sql, team_batch)
                        team_batch.clear()
                elif kind == "build":
                    build_batch.append(
                        (
                            data["build_id"],
                            int(data["card_id"]),
                            int(data["chara_id"]),
                            int(data["running_style"]),
                            float(data.get("popularity_score") or 0.0),
                            data.get("display_name") or "",
                            json.dumps(data["input"], separators=(",", ":")),
                            json.dumps(data["public_data"], separators=(",", ":")),
                        )
                    )
                    if len(build_batch) >= 2000:
                        db.executemany(insert_build_sql, build_batch)
                        build_batch.clear()

        if team_batch:
            db.executemany(insert_team_sql, team_batch)
        if build_batch:
            db.executemany(insert_build_sql, build_batch)
        db.commit()

        assert snapshot_record is not None and cfg is not None, f"Missing snapshot record in {jsonl_gz_path}"
        active_owner_keys = sorted(
            {row[0] for row in db.execute("SELECT DISTINCT owner_key FROM raw_teams WHERE is_historical=0")},
            key=owner_sort_key,
        )
        all_owner_keys = sorted(
            {row[0] for row in db.execute("SELECT DISTINCT owner_key FROM raw_teams")},
            key=owner_sort_key,
        )
        assert len(active_owner_keys) >= 3, f"Snapshot {cfg['snapshotId']} has fewer than 3 active owners"

        owner_index_by_key = {k: idx for idx, k in enumerate(active_owner_keys)}
        db.executemany(
            "INSERT INTO players(owner_index, owner_key) VALUES (?,?)",
            [(idx, f"p{idx}") for idx in range(len(active_owner_keys))],
        )

        next_owner = len(active_owner_keys)
        owner_map_rows = []
        for orig_key in all_owner_keys:
            if orig_key in owner_index_by_key:
                owner_map_rows.append((orig_key, f"p{owner_index_by_key[orig_key]}"))
            else:
                owner_map_rows.append((orig_key, f"p{next_owner}"))
                next_owner += 1
        db.executemany("INSERT INTO owner_map(orig_owner_key, mapped_owner_key) VALUES (?,?)", owner_map_rows)

        dist_idx = cfg["distanceIndex"]
        surf_idx = cfg["surfaceIndex"]
        collected_at = f"{cfg['capturedThrough']}T00:00:00Z"

        active_count = 0
        active_batch = []
        insert_active_sql = """
            INSERT INTO active_teams(
                id, owner_index, signature, runners_json, cards_json, roles_json,
                metadata_json, prior_wins, prior_n
            ) VALUES (?,?,?,?,?,?,?,?,?)
        """
        fetch_build = db.cursor()
        for row in db.execute(
            """
            SELECT team_id, owner_key, member_build_ids_json, member_card_ids_json,
                   member_styles_json, team_wins, evaluation_races
            FROM raw_teams
            WHERE is_historical=0
            ORDER BY owner_key, team_id
            """
        ):
            orig_team_id, orig_owner_key, mb_json, mc_json, ms_json, wins, races = row
            member_build_ids = json.loads(mb_json)
            member_card_ids = json.loads(mc_json)
            member_styles = json.loads(ms_json)
            assert len(member_build_ids) == 3

            runners = []
            cards = []
            roles = []
            source_members = []
            for slot_idx, (bid, card_id, team_style) in enumerate(
                zip(member_build_ids, member_card_ids, member_styles, strict=True)
            ):
                brow = fetch_build.execute(
                    "SELECT input_json, public_data_json FROM raw_builds WHERE build_id=?",
                    (bid,),
                ).fetchone()
                assert brow is not None, f"Missing build {bid} for team {orig_team_id}"
                inp = json.loads(brow[0])
                pub = json.loads(brow[1])
                runners.append(build_to_runner(inp, slot_idx, dist_idx, surf_idx))
                cards.append(int(card_id))
                roles.append("debuffer" if int(team_style) == 6 or int(pub.get("style") or 0) == 6 else "carry")
                source_members.append(public_data_to_source_member(card_id, pub))

            metadata = {"collectedAt": collected_at, "members": source_members}
            active_batch.append(
                (
                    active_count,
                    owner_index_by_key[orig_owner_key],
                    orig_team_id,
                    json.dumps(runners, separators=(",", ":")),
                    json.dumps(cards, separators=(",", ":")),
                    json.dumps(roles, separators=(",", ":")),
                    json.dumps(metadata, separators=(",", ":")),
                    int(wins),
                    int(races),
                )
            )
            active_count += 1
            if len(active_batch) >= 1000:
                db.executemany(insert_active_sql, active_batch)
                active_batch.clear()

        if active_batch:
            db.executemany(insert_active_sql, active_batch)

        historical_count = db.execute("SELECT COUNT(*) FROM raw_teams WHERE is_historical=1").fetchone()[0]
        stage_meta = {
            **cfg,
            "sourceSha256": source_sha,
            "collectedAt": collected_at,
            "activeTeams": active_count,
            "activeOwners": len(active_owner_keys),
            "historicalTeams": historical_count,
        }
        db.execute(
            "INSERT INTO meta(key, value_json) VALUES (?,?)",
            ("snapshot_meta", json.dumps(stage_meta, separators=(",", ":"))),
        )
        db.commit()

    partial.replace(stage_path)
    return stage_meta


def remote_job_name(snapshot_id: str, nonce: str) -> str:
    slug = re.sub(r"[^a-z0-9-]+", "-", snapshot_id.lower()).strip("-")
    name = f"-umamoe-backfill-{slug}-{nonce}.sqlite.gz"
    assert "/" not in name and ".." not in name
    return name


def save_state(state_path: pathlib.Path, state: dict) -> None:
    p.write(state_path, state)


def collect_backfill_job(state_path: pathlib.Path, state: dict, full_dir: pathlib.Path) -> dict:
    record = state.get("job")
    if record:
        status_path = full_dir / "remote-status.json"
        result_path = full_dir / "result.sqlite"
        verified_path = full_dir / "input-verification.json"
        if status_path.exists() and result_path.exists() and verified_path.exists():
            status = p.read(status_path)
            verified = p.read(verified_path)
            if (
                status.get("state") == "done"
                and status.get("input_sha256") == record["sha256"]
                and status.get("races_completed") == record["races"]
                and verified.get("allInputRowsUnchanged")
                and verified.get("races") == record["races"]
            ):
                return status

    if record is None:
        gz_files = list(full_dir.glob("-*.sqlite.gz"))
        assert len(gz_files) == 1, f"Expected 1 schedule archive in {full_dir}, found {len(gz_files)}"
        local_gz = gz_files[0]
        record = {
            "remoteFilename": remote_job_name(state["snapshotId"], state["nonce"]),
            "localFilename": local_gz.name,
            "sha256": p.digest(local_gz),
            "bytes": local_gz.stat().st_size,
            "races": p.read(full_dir / "manifest.json")["races"],
        }
        state["job"] = record
        save_state(state_path, state)

    p.write(full_dir / "submission.json", record)
    box = get_storagebox()
    if box.read_status(record["remoteFilename"]) is None and not record.get("committed"):
        local_gz = full_dir / record["localFilename"]
        assert p.digest(local_gz) == record["sha256"]
        box.submit_file(local_gz, record["remoteFilename"], record["sha256"])
    record["committed"] = True
    state["phase"] = "submitted"
    save_state(state_path, state)
    print(json.dumps({"snapshotId": state["snapshotId"], "phase": "submitted", "remote": record["remoteFilename"]}), flush=True)

    started = time.monotonic()
    last = None
    compressed = full_dir / "result.sqlite.gz"
    while True:
        status = box.read_status(record["remoteFilename"])
        if status:
            assert status["name"] == record["remoteFilename"]
            if status.get("input_sha256"):
                assert status["input_sha256"] == record["sha256"]
            p.write(full_dir / "remote-status.json", status)
            key = (status["state"], status.get("races_completed", 0) // 1_000_000)
            if key != last:
                print(
                    json.dumps(
                        {
                            "snapshotId": state["snapshotId"],
                            "state": status["state"],
                            "races": status.get("races_completed", 0),
                        }
                    ),
                    flush=True,
                )
                last = key
            if status["state"] == "failed":
                raise RuntimeError(f"Remote backfill simulation failed for {state['snapshotId']}")
            if status["state"] == "done":
                assert status["input_sha256"] == record["sha256"] and status["races_completed"] == record["races"]
                if not compressed.exists() or p.digest(compressed) != status["result_sha256"]:
                    p.require_disk_space(full_dir, record["races"] * 800 + 512 * 1024**2, "Backfill download")
                    box.download_result(record["remoteFilename"], compressed, status["result_sha256"])
                break
        if time.monotonic() - started > 48 * 3600:
            raise RuntimeError(f"Remote backfill job exceeded 48h for {state['snapshotId']}")
        time.sleep(30)

    try:
        box.fetch_worker_log(record["remoteFilename"], full_dir / "worker.log")
    except Exception as error:
        print(json.dumps({"phase": "storagebox-worker-log-warning", "error": f"{type(error).__name__}: {error}"}), flush=True)

    result = full_dir / "result.sqlite"
    if not result.exists():
        p.extract_result(compressed, result, record["races"])
    p.verify(full_dir, record)
    # Free transport copies once input/result integrity is verified.
    for path in (compressed, full_dir / record["localFilename"], full_dir / record["localFilename"].removesuffix(".gz")):
        if path.exists():
            path.unlink()
    return status


def _publish_backfill_to_postgres(
    db,
    stage_path: pathlib.Path,
    output_dir: pathlib.Path,
    stage_meta: dict,
    *,
    overwrite: bool = False,
    skip_r2: bool = False,
    r2_client=None,
    resources_dir: str | pathlib.Path | None = None,
) -> dict:
    snapshot = p.read(output_dir / "manifest.json")["snapshots"][0]
    sid = snapshot["snapshotId"]
    cm_id = stage_meta["cmId"]
    folder = output_dir / "data" / sid
    report = p.read(output_dir / "validation.json")
    expected_races = int(report["races"])
    assert report["wins"] == expected_races and report["runnerExposures"] == expected_races * 9
    if not skip_r2:
        assert p.read(output_dir / "archive.json")["snapshotId"] == sid

    # Always enable playerUsage for backfilled CM16-22 snapshots.
    snapshot["playerUsage"] = {"schemaVersion": 1}
    summary = p.read(folder / "summary.json")
    summary["playerUsage"] = {"schemaVersion": 1}
    aggregates = [
        (sid, "summary", Json(summary)),
        (sid, "coverage", Json(p.read(folder / "coverage.json"))),
    ]
    aggregates.extend(
        (sid, "character:" + p.read(path)["pair"], Json(p.read(path)))
        for path in sorted((folder / "characters").glob("*.json"))
    )
    if snapshot.get("skillAnalysis"):
        skill_root = folder / "skills"
        overview = json.loads(gzip.decompress((skill_root / "overview.json.gz").read_bytes()))
        aggregates.append((sid, "skill-overview", Json(overview)))
        details = 0
        for path in sorted((skill_root / "details").glob("*.json.gz"), key=lambda x: int(x.name.split(".")[0])):
            skill_id = int(path.name.split(".")[0])
            payload = json.loads(gzip.decompress(path.read_bytes()))
            assert payload["skillId"] == skill_id and payload["snapshotId"] == sid
            aggregates.append((sid, f"skill-detail:{skill_id}", Json(payload)))
            details += 1
        assert details == len(overview["allPlayerCounts"]) and details > 0
    if snapshot.get("supportCardUsage"):
        support_cards = p.read(folder / "support-cards.json")
        assert support_cards["snapshotId"] == sid
        aggregates.append((sid, "support-cards", Json(support_cards)))

    card_names = summary["cards"]
    private_path = output_dir / "snapshot-inputs.private.sqlite"
    dist_idx = int(stage_meta["distanceIndex"])
    surf_idx = int(stage_meta["surfaceIndex"])
    build_ids: set[str] = set()
    active_teams = 0
    active_exposures = 0
    active_wins = 0
    historical_teams = 0
    historical_builds = 0

    with contextlib.closing(sqlite3.connect(f"file:{private_path}?mode=ro", uri=True)) as inputs, contextlib.closing(
        sqlite3.connect(f"file:{stage_path}?mode=ro", uri=True)
    ) as stage_db:
        with db:
            with db.cursor() as c:
                c.execute("SET LOCAL statement_timeout = '10min'")
                c.execute("SELECT enabled FROM simulation_snapshots WHERE snapshot_id=%s", (sid,))
                existing = c.fetchone()
                if existing:
                    if not overwrite:
                        print(json.dumps({"snapshotId": sid, "alreadyPublished": True, "skipped": True}), flush=True)
                        return {"snapshotId": sid, "skipped": True}
                    p._delete_snapshot_for_overwrite(c, sid)

                c.execute(
                    """
                    UPDATE simulation_snapshots
                    SET enabled = false
                    WHERE public_metadata->>'cmId' = %s AND snapshot_id <> %s AND enabled
                    """,
                    (cm_id, sid),
                )
                c.execute(
                    """
                    INSERT INTO simulation_snapshots(
                        snapshot_id, description, base_input, source_manifest_sha256,
                        public_metadata, created_at, enabled
                    ) VALUES (%s,%s,%s,%s,%s,%s,true)
                    """,
                    (
                        sid,
                        stage_meta["description"],
                        Json(stage_meta["baseInput"]),
                        snapshot["sourceSha256"],
                        Json(snapshot),
                        stage_meta["createdAt"],
                    ),
                )

                for path in sorted((folder / "teams").glob("*.gz")):
                    shard = json.loads(gzip.decompress(path.read_bytes()))["teams"]
                    build_rows = []
                    team_rows = []
                    for tid, t in shard.items():
                        inp_row = inputs.execute(
                            "SELECT runners_json, cards_json FROM lobby_inputs WHERE team_id=?",
                            (tid,),
                        ).fetchone()
                        assert inp_row is not None
                        runners = json.loads(inp_row[0])
                        cards = json.loads(inp_row[1])
                        ids = []
                        names = []
                        for b, r, card in zip(t["members"], runners, cards, strict=True):
                            h = p.horse(r, card, dist_idx, surf_idx)
                            bid = hashlib.sha256(
                                json.dumps([card, b["style"], h], sort_keys=True, separators=(",", ":")).encode()
                            ).hexdigest()
                            ids.append(bid)
                            summary_card = card_names[str(card)]
                            names.append(summary_card["name"] + " · " + summary_card["outfit"])
                            if bid not in build_ids:
                                build_ids.add(bid)
                                build_rows.append(
                                    (
                                        sid,
                                        bid,
                                        Json(h),
                                        b["score"],
                                        card,
                                        card // 100,
                                        b["racingStyle"],
                                        names[-1],
                                        Json({k: v for k, v in b.items() if k != "id"}),
                                    )
                                )
                        assert t["n"] > 0 and sum(t["memberWins"]) == t["wins"] <= t["n"]
                        team_rows.append(
                            (
                                sid,
                                tid,
                                t["owner"]["id"],
                                " / ".join(names),
                                ids,
                                [b["card"] for b in t["members"]],
                                [b["chara"] for b in t["members"]],
                                [b["style"] for b in t["members"]],
                                " ".join(names + [str(b["card"]) for b in t["members"]]).lower(),
                                t["n"],
                                t["wins"],
                                t["memberWins"],
                            )
                        )
                        active_teams += 1
                        active_exposures += t["n"]
                        active_wins += t["wins"]
                    if build_rows:
                        execute_values(
                            c,
                            """
                            INSERT INTO simulation_builds(
                                snapshot_id, build_id, input, popularity_score, card_id,
                                chara_id, running_style, display_name, public_data
                            ) VALUES %s ON CONFLICT DO NOTHING
                            """,
                            build_rows,
                            page_size=250,
                        )
                    if team_rows:
                        execute_values(
                            c,
                            """
                            INSERT INTO simulation_teams(
                                snapshot_id, team_id, owner_key, display_name, member_build_ids,
                                member_card_ids, member_chara_ids, member_styles, search_document,
                                evaluation_races, team_wins, member_wins
                            ) VALUES %s
                            """,
                            team_rows,
                            page_size=150,
                        )

                assert active_teams == report["teams"]
                assert active_exposures == expected_races * 3 and active_wins == expected_races

                # Carry forward CM20-22 historical/benched teams and their builds (with fans/wins/SP refreshed).
                hist_skills_map = (
                    load_skills(resources_dir)
                    if resources_dir or os.environ.get("CM_RESOURCES_DIR") or os.environ.get("SIMDATA_RESOURCES_DIR")
                    else None
                )
                hist_build_ids: set[str] = set()
                hist_team_batch = []
                hist_build_batch = []
                owner_lookup = dict(stage_db.execute("SELECT orig_owner_key, mapped_owner_key FROM owner_map").fetchall())
                b_cur = stage_db.cursor()
                for row in stage_db.execute(
                    """
                    SELECT team_id, owner_key, display_name, member_build_ids_json, member_card_ids_json,
                           member_chara_ids_json, member_styles_json, search_document, evaluation_races,
                           team_wins, member_wins_json, is_benched, bench_reason, bench_date,
                           evaluation_snapshot_id, is_new_today
                    FROM raw_teams
                    WHERE is_historical=1
                    ORDER BY seq
                    """
                ):
                    (
                        tid,
                        orig_owner,
                        dname,
                        mb_json,
                        mc_json,
                        mch_json,
                        ms_json,
                        sdoc,
                        eraces,
                        twins,
                        mw_json,
                        is_benched,
                        bench_reason,
                        bench_date,
                        eval_sid,
                        is_new_today,
                    ) = row
                    mbids = json.loads(mb_json)
                    for bid in mbids:
                        if bid in build_ids or bid in hist_build_ids:
                            continue
                        brow = b_cur.execute(
                            """
                            SELECT card_id, chara_id, running_style, popularity_score,
                                   display_name, input_json, public_data_json
                            FROM raw_builds WHERE build_id=?
                            """,
                            (bid,),
                        ).fetchone()
                        assert brow is not None, f"Missing historical build {bid}"
                        inp_obj = json.loads(brow[5])
                        pub_obj = enrich_public_data_fans_wins(json.loads(brow[6]), inp_obj, hist_skills_map)
                        hist_build_ids.add(bid)
                        hist_build_batch.append(
                            (
                                sid,
                                bid,
                                Json(inp_obj),
                                float(brow[3]),
                                int(brow[0]),
                                int(brow[1]),
                                int(brow[2]),
                                brow[4],
                                Json(pub_obj),
                            )
                        )
                        historical_builds += 1
                    hist_team_batch.append(
                        (
                            sid,
                            tid,
                            owner_lookup[orig_owner],
                            dname,
                            mbids,
                            json.loads(mc_json),
                            json.loads(mch_json),
                            json.loads(ms_json),
                            sdoc,
                            int(eraces),
                            int(twins),
                            json.loads(mw_json),
                            bool(is_benched),
                            bench_reason,
                            bench_date,
                            eval_sid,
                            bool(is_new_today),
                            True,
                        )
                    )
                    historical_teams += 1
                    if len(hist_build_batch) >= 250:
                        execute_values(
                            c,
                            """
                            INSERT INTO simulation_builds(
                                snapshot_id, build_id, input, popularity_score, card_id,
                                chara_id, running_style, display_name, public_data
                            ) VALUES %s ON CONFLICT DO NOTHING
                            """,
                            hist_build_batch,
                            page_size=250,
                        )
                        hist_build_batch.clear()
                    if len(hist_team_batch) >= 150:
                        execute_values(
                            c,
                            """
                            INSERT INTO simulation_teams(
                                snapshot_id, team_id, owner_key, display_name, member_build_ids,
                                member_card_ids, member_chara_ids, member_styles, search_document,
                                evaluation_races, team_wins, member_wins, is_benched, bench_reason,
                                bench_date, evaluation_snapshot_id, is_new_today, is_historical
                            ) VALUES %s ON CONFLICT DO NOTHING
                            """,
                            hist_team_batch,
                            page_size=150,
                        )
                        hist_team_batch.clear()

                if hist_build_batch:
                    execute_values(
                        c,
                        """
                        INSERT INTO simulation_builds(
                            snapshot_id, build_id, input, popularity_score, card_id,
                            chara_id, running_style, display_name, public_data
                        ) VALUES %s ON CONFLICT DO NOTHING
                        """,
                        hist_build_batch,
                        page_size=250,
                    )
                if hist_team_batch:
                    execute_values(
                        c,
                        """
                        INSERT INTO simulation_teams(
                            snapshot_id, team_id, owner_key, display_name, member_build_ids,
                            member_card_ids, member_chara_ids, member_styles, search_document,
                            evaluation_races, team_wins, member_wins, is_benched, bench_reason,
                            bench_date, evaluation_snapshot_id, is_new_today, is_historical
                        ) VALUES %s ON CONFLICT DO NOTHING
                        """,
                        hist_team_batch,
                        page_size=150,
                    )

                execute_values(
                    c,
                    "INSERT INTO simulation_aggregate_payloads(snapshot_id, aggregate_key, payload) VALUES %s",
                    aggregates,
                    page_size=20,
                )
                usage_payload = precompute_player_usage(c, sid)
                if not skip_r2:
                    publish_usage_and_activate_manifest(
                        output_dir,
                        snapshot,
                        usage_payload,
                        published_at=stage_meta["createdAt"],
                        client=r2_client,
                    )

    result = {
        "snapshotId": sid,
        "cmId": cm_id,
        "activeTeams": active_teams,
        "activeBuilds": len(build_ids),
        "historicalTeams": historical_teams,
        "historicalBuilds": historical_builds,
        "publishedAt": stage_meta["createdAt"],
    }
    print(json.dumps({"backfillPublished": result}), flush=True)
    return result


def process_export(
    db,
    jsonl_gz_path: pathlib.Path,
    *,
    budget: int | None = None,
    overwrite: bool = False,
    skip_r2: bool = False,
    r2_client=None,
    simulate_fn=None,
) -> dict:
    budget = p.configured_full_budget() if budget is None else int(budget)
    assert budget > 0, f"Invalid backfill race budget: {budget!r}"
    header = read_snapshot_header(jsonl_gz_path)
    cfg = extract_snapshot_config(header)
    sid = cfg["snapshotId"]
    cm_id = cfg["cmId"]

    if db is not None and not overwrite:
        with db.cursor() as c:
            c.execute("SELECT enabled FROM simulation_snapshots WHERE snapshot_id=%s", (sid,))
            if c.fetchone():
                print(json.dumps({"snapshotId": sid, "alreadyPublished": True, "skipped": True}), flush=True)
                return {"snapshotId": sid, "skipped": True}

    cm_root = campaign_root(cm_id)
    run_root = (cm_root / "runs" / f"backfill-{sid}").resolve()
    run_root.mkdir(parents=True, exist_ok=True)
    state_path = run_root / "state.private.json"
    state = p.read(state_path) if state_path.exists() else {}

    if state.get("phase") == "complete" and not overwrite:
        print(json.dumps({"snapshotId": sid, "phase": "complete", "skipped": True}), flush=True)
        return state

    if overwrite and state.get("phase") == "complete":
        shutil.rmtree(run_root)
        run_root.mkdir(parents=True, exist_ok=True)
        state = {}

    if not state:
        res = fetch_and_freeze(cache_root=cm_root / "resources")
        state = {
            "snapshotId": sid,
            "cmId": cm_id,
            "sourceFile": str(jsonl_gz_path),
            "nonce": secrets.token_hex(5),
            "phase": "init",
            "resourceVersion": res["version"],
            "resourceSha256": res["bundleSha256"],
            "resourceDir": res["bundleDir"],
        }
        save_state(state_path, state)

    assert verify_resource_bundle(state["resourceDir"], state["resourceSha256"]), f"Resource bundle invalid for {sid}"

    stage_path = run_root / "catalogue-stage.private.sqlite"
    stage_meta_path = run_root / "stage-meta.private.json"
    if not stage_path.exists() or not stage_meta_path.exists():
        stage_meta = stage_catalogue(jsonl_gz_path, stage_path)
        p.write(stage_meta_path, stage_meta)
        state["phase"] = "staged"
        save_state(state_path, state)
    else:
        stage_meta = p.read(stage_meta_path)

    base_env = {
        **os.environ,
        "CM_DAILY_CAMPAIGN": cm_id,
        "CM_RESOURCES_DIR": state["resourceDir"],
        "CM_RESOURCE_BUNDLE_SHA256": state["resourceSha256"],
        "CM_FULL_BUDGET": str(budget),
        "CM20_FULL_BUDGET": str(budget),
        "CM20_JOB_BASENAME": remote_job_name(sid, state["nonce"]).removesuffix(".sqlite.gz"),
        "SIMDATA_CM_ID": cm_id,
        "SIMDATA_COURSE": stage_meta["course"],
        "SIMDATA_COURSE_SURFACE": stage_meta["courseSurface"],
        "SIMDATA_COURSE_DISTANCE": stage_meta["courseDistance"],
        "SIMDATA_CONDITIONS": stage_meta["conditions"],
        "SIMDATA_DISTANCE_INDEX": str(stage_meta["distanceIndex"]),
        "SIMDATA_SURFACE_INDEX": str(stage_meta["surfaceIndex"]),
        "CM20_SNAPSHOT_ID": sid,
        "CM20_STUDY_DATE": stage_meta["window"],
        "CM20_SNAPSHOT_LABEL": stage_meta["label"],
        "PYTHONPATH": f"{PKG_ROOT}{os.pathsep}{PKG_ROOT / 'skill_decoder'}{os.pathsep}{os.environ.get('PYTHONPATH', '')}",
    }

    full_dir = run_root / "full"
    if not (full_dir / "manifest.json").exists():
        if full_dir.exists():
            shutil.rmtree(full_dir)
        full_dir.mkdir(parents=True, exist_ok=True)
        p._run_subprocess(
            [NODE, str(TOOLS_DIR / "build-catalogue-publication.mjs"), str(stage_path), str(full_dir)],
            cwd=PKG_ROOT,
            env=base_env,
        )
        state["phase"] = "scheduled"
        save_state(state_path, state)

    if simulate_fn is not None:
        simulate_fn(full_dir)
    else:
        collect_backfill_job(state_path, state, full_dir)
    state["phase"] = "collected"
    save_state(state_path, state)

    output_dir = run_root / "snapshot"
    p._clean_stale_partials(output_dir)
    preview_env = {
        **base_env,
        "CM20_RESULT_ROOT": str(full_dir),
        "CM20_OUTPUT_ROOT": str(output_dir),
        "CM_PRESERVE_SIGNATURE_AS_TEAM_ID": "1",
    }
    if not (output_dir / "validation.json").exists():
        p._run_subprocess(
            [PYTHON, "-u", str(TOOLS_DIR / "build-cm20-local-preview.py")],
            cwd=PKG_ROOT,
            env=preview_env,
        )
    p._run_subprocess([NODE, str(TOOLS_DIR / "finalize-cm20-local-preview.mjs")], cwd=PKG_ROOT, env=preview_env)
    state["phase"] = "aggregated"
    save_state(state_path, state)

    skills_dir = output_dir / "skills.private"
    skill_env = {
        **preview_env,
        "BACKFILL_ROOT": str(run_root),
        "SIMDATA_DAILY_SKILLS": "1",
        "SIMDATA_SKILL_RESULT_ROOT": str(full_dir),
        "SIMDATA_SKILL_OUTPUT": str(skills_dir),
        "BACKFILL_SNAPSHOT_ID": sid,
        "SIMDATA_SKILL_DECODER_DIR": str(PKG_ROOT / "skill_decoder"),
        "SIMDATA_PREVIEW_ROOT": str(output_dir),
        "SIMDATA_SKILL_ROOT": str(skills_dir),
    }
    if not (skills_dir / "ready.private.json").exists():
        p._run_subprocess([PYTHON, "-u", str(PKG_ROOT / "aggregate_skills.py")], cwd=PKG_ROOT, env=skill_env)
    snapshot_manifest = p.read(output_dir / "manifest.json")
    snapshot_meta = snapshot_manifest["snapshots"][0]
    attached_overview = output_dir / "data" / sid / "skills" / "overview.json.gz"
    if not (attached_overview.exists() and snapshot_meta.get("skillAnalysis")):
        p._run_subprocess([NODE, str(TOOLS_DIR / "finalize-simdata-skill-assets.mjs")], cwd=PKG_ROOT, env=skill_env)
        snapshot_manifest = p.read(output_dir / "manifest.json")
        snapshot_meta = snapshot_manifest["snapshots"][0]

    # Mark playerUsage before R2 upload so R2 snapshot.json and summary.json match Postgres.
    data_dir = output_dir / "data" / sid
    if not snapshot_meta.get("playerUsage"):
        snapshot_meta["playerUsage"] = {"schemaVersion": 1}
        p.write(output_dir / "manifest.json", snapshot_manifest)
        p.write(data_dir / "snapshot.json", snapshot_meta)
    summary_doc = p.read(data_dir / "summary.json")
    if not summary_doc.get("playerUsage"):
        summary_doc["playerUsage"] = {"schemaVersion": 1}
        p.write(data_dir / "summary.json", summary_doc)

    state["phase"] = "skills-ready"
    save_state(state_path, state)

    p._clean_stale_partials(output_dir)
    if not skip_r2 and not (output_dir / "archive.json").exists():
        publish_snapshot_assets(output_dir, sid, client=r2_client)
        state["phase"] = "archived"
        save_state(state_path, state)

    publish_summary = None
    if db is not None:
        publish_summary = _publish_backfill_to_postgres(
            db,
            stage_path,
            output_dir,
            stage_meta,
            overwrite=overwrite,
            skip_r2=skip_r2,
            r2_client=r2_client,
            resources_dir=state["resourceDir"],
        )
        state["published"] = True
        state["phase"] = "published"
        save_state(state_path, state)

    if state.get("job") and simulate_fn is None and state.get("published"):
        box = get_storagebox()
        box.cleanup_job(state["job"]["remoteFilename"], state["job"]["sha256"], "-umamoe-backfill-")

    # Clean large local SQLite, private intermediates, and uploaded R2 snapshot payloads
    # once R2 + PostgreSQL publication succeeds so completed runs stay small on disk.
    if state.get("published") or db is None:
        for stale in (
            full_dir / "result.sqlite",
            full_dir / "result.sqlite.gz",
            full_dir / "team-inputs.private.json",
            stage_path,
            output_dir / "snapshot-inputs.private.sqlite",
            output_dir / "lobby-inputs.private.json",
        ):
            if stale.exists():
                stale.unlink()
        if skills_dir.exists():
            shutil.rmtree(skills_dir)
        if state.get("published") and not skip_r2 and (output_dir / "data").exists():
            shutil.rmtree(output_dir / "data")

    state["phase"] = "complete"
    if publish_summary:
        state["publishSummary"] = publish_summary
    save_state(state_path, state)
    print(json.dumps({"snapshotId": sid, "phase": "complete", "intermediatesCleaned": True}), flush=True)
    return state


def discover_export_files(
    input_dir: pathlib.Path,
    only_snapshots: set[str] | None = None,
) -> list[tuple[str, str, pathlib.Path]]:
    found = []
    for path in sorted(input_dir.glob("*-teams-and-builds.jsonl.gz")):
        if "-reconstructed-captures-" in path.name:
            continue
        header = read_snapshot_header(path)
        sid = header["snapshot_id"]
        if only_snapshots and sid not in only_snapshots:
            continue
        if not isinstance(header.get("base_input"), dict):
            continue
        found.append((str(header["created_at"]), sid, path))
    found.sort(key=lambda item: (item[0], item[1]))
    return found


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    default_dir = (
        os.environ.get("CM_BACKFILL_DIR")
        or str(
            pathlib.Path(
                os.environ.get("STORAGEBOX_ANALYTICS_ROOT")
                or os.environ.get("CM_ANALYTICS_ROOT")
                or "/mnt/storagebox/analytics"
            )
            / "backfill"
        )
    )
    parser = argparse.ArgumentParser(description="Backfill CM16-22 snapshots via full-field re-simulation")
    parser.add_argument("--input-dir", default=default_dir, help="Directory containing CM16-22 *-teams-and-builds.jsonl.gz files")
    parser.add_argument("--snapshots", default=os.environ.get("CM_BACKFILL_SNAPSHOTS", ""), help="Optional comma-separated snapshot IDs")
    parser.add_argument("--budget", type=int, default=p.configured_full_budget())
    parser.add_argument("--overwrite", action="store_true", default=os.environ.get("CM_BACKFILL_OVERWRITE") == "1")
    return parser.parse_args(argv)


def main() -> None:
    p._install_signal_handlers()
    args = parse_args()
    input_dir = pathlib.Path(args.input_dir)
    if not input_dir.is_dir():
        raise FileNotFoundError(f"Backfill input directory does not exist: {input_dir}")

    only = {s.strip() for s in args.snapshots.split(",") if s.strip()} or None
    exports = discover_export_files(input_dir, only)
    if not exports:
        raise RuntimeError(f"No matching CM16-22 *-teams-and-builds.jsonl.gz exports found in {input_dir}")

    print(json.dumps({"backfillPlan": [sid for _, sid, _ in exports], "budget": args.budget, "overwrite": args.overwrite}), flush=True)

    with contextlib.closing(p.connect()) as db:
        db.autocommit = True
        with db.cursor() as c:
            c.execute("SELECT pg_try_advisory_lock(%s, %s)", BACKFILL_LOCK_KEY)
            if not c.fetchone()[0]:
                raise RuntimeError("Another CM backfill job is already running")
        db.autocommit = False

        try:
            for _, sid, export_path in exports:
                print(json.dumps({"backfillStart": sid, "file": export_path.name}), flush=True)
                process_export(db, export_path, budget=args.budget, overwrite=args.overwrite)
        except (p.GracefulShutdown, KeyboardInterrupt) as sig_err:
            db.rollback()
            sig = sig_err.args[0] if isinstance(sig_err, p.GracefulShutdown) and sig_err.args else getattr(signal, "SIGINT", 2)
            print(json.dumps({"backfillInterrupted": True, "resumable": True, "signal": sig}), flush=True)
            raise SystemExit(143 if sig == getattr(signal, "SIGTERM", 15) else 130)


if __name__ == "__main__":
    main()
