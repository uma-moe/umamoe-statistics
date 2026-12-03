"""Ingest Roombot lobby.sqlite captures from mounted Storage Box into cm_analytics.cm_team_captures."""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import os
import pathlib
import shutil
import sqlite3
import tempfile
from psycopg2.extras import Json, execute_values

try:
    from .campaigns import CAMPAIGNS
except ImportError:
    from campaigns import CAMPAIGNS

APTITUDE_FIELDS = (
    "distance_short",
    "distance_mile",
    "distance_middle",
    "distance_long",
    "running_style_nige",
    "running_style_senko",
    "running_style_sashi",
    "running_style_oikomi",
    "ground_turf",
    "ground_dirt",
)


def resolve_lobby_db_path(campaign: str, explicit_path: str | pathlib.Path | None = None) -> pathlib.Path:
    if explicit_path:
        return pathlib.Path(explicit_path)
    cfg = CAMPAIGNS[campaign]
    slug = cfg.get("cm_slug", campaign)
    root = pathlib.Path(
        os.environ.get("STORAGEBOX_ANALYTICS_ROOT")
        or os.environ.get("CM_ANALYTICS_ROOT")
        or "/mnt/storagebox/analytics"
    )
    return root / "roombots" / slug / "lobby.sqlite"


def _check_int(value, lo: int, hi: int, label: str) -> None:
    if type(value) is not int or not (lo <= value <= hi):
        raise ValueError(f"Invalid integer {label}={value!r} (expected {lo}..{hi})")


def validate_capture(capture: dict, campaign: str) -> tuple[str, dt.datetime]:
    cfg = CAMPAIGNS[campaign]
    room_info = capture["room_info"]
    expected = {
        "race_instance_id": cfg["event_id"],
        "season": cfg["season"],
        "weather": cfg["weather"],
        "ground_condition": cfg["ground"],
        "entry_num": 9,
    }
    for key, val in expected.items():
        if room_info.get(key) != val:
            raise ValueError(f"Wrong {campaign} room_info.{key}: {room_info.get(key)!r} != {val!r}")

    if capture.get("campaign_id", campaign) != campaign:
        raise ValueError("Campaign attribution mismatch")

    owner = str(capture["team_key"]["owner_viewer_id"])
    if str(capture["owner"]["viewer_id"]) != owner:
        raise ValueError("Owner viewer_id mismatch")

    runners = capture["room_user_detail"]["trained_chara_array"]
    if len(runners) != 3:
        raise ValueError(f"Expected 3 runners, got {len(runners)}")
    ids = [r["trained_chara_id"] for r in runners]
    if len(set(ids)) != 3 or sorted(ids) != sorted(capture["team_key"]["owner_trained_chara_ids"]):
        raise ValueError("Trained chara IDs must be 3 distinct IDs matching team_key")

    captured = dt.datetime.fromisoformat(capture["collected_at"].replace("Z", "+00:00"))
    if captured.tzinfo is None:
        raise ValueError("collected_at must be timezone-aware")

    for r in runners:
        if str(r.get("viewer_id", owner)) != owner:
            raise ValueError("Runner viewer_id mismatch")
        r.setdefault("viewer_id", int(owner) if owner.isdigit() else owner)
        _check_int(r.get("running_style"), 1, 5, "running_style")
        _check_int(r.get("card_id"), 1, 2_147_483_647, "card_id")
        for k in ("speed", "stamina", "power", "guts", "wiz"):
            _check_int(r.get(k), 0, 10_000, k)
        for k in ("fans", "rank_score"):
            _check_int(r.get(k), 0, 2_147_483_647, k)
        _check_int(r.get("wins"), 0, 10_000, "wins")
        for k in APTITUDE_FIELDS:
            _check_int(r.get("proper_" + k), 1, 8, "proper_" + k)
        skills = r.get("skill_array")
        if not isinstance(skills, list):
            raise ValueError("skill_array must be a list")
        for s in skills:
            _check_int(s.get("skill_id"), 1, 2_147_483_647, "skill_id")
            _check_int(s.get("level"), 1, 10, "skill_level")
        if not isinstance(r.get("support_card_list"), list) or not isinstance(r.get("succession_chara_array"), list):
            raise ValueError("support_card_list and succession_chara_array must be lists")

    return owner, captured


def _snapshot_lobby_sqlite(src: pathlib.Path, tmp_dir: pathlib.Path) -> pathlib.Path:
    """Copy lobby.sqlite locally so CIFS/Roombot locks never block or get blocked."""
    dst = tmp_dir / "lobby.sqlite"
    try:
        src_uri = f"{src.resolve().as_uri()}?mode=ro"
        with contextlib.closing(sqlite3.connect(src_uri, uri=True, timeout=10)) as src_db:
            with contextlib.closing(sqlite3.connect(dst)) as dst_db:
                src_db.backup(dst_db)
        return dst
    except sqlite3.Error:
        shutil.copy2(src, dst)
        return dst


def extract_captures_from_sqlite(
    lobby_db_path: pathlib.Path,
    campaign: str,
    cutoff_iso: str,
) -> tuple[list[tuple], int]:
    """Read complete 3-Uma captures from a Roombot lobby.sqlite up to cutoff_iso."""
    cfg = CAMPAIGNS[campaign]
    slug = cfg.get("cm_slug", campaign)
    cutoff_dt = dt.datetime.fromisoformat(cutoff_iso.replace("Z", "+00:00"))
    if cutoff_dt.tzinfo is None:
        cutoff_dt = cutoff_dt.replace(tzinfo=dt.UTC)
    cutoff_unix = int(cutoff_dt.timestamp())

    records: list[tuple] = []
    skipped_invalid = 0

    with tempfile.TemporaryDirectory(prefix="lobby-ingest-") as tmp:
        local_db = _snapshot_lobby_sqlite(lobby_db_path, pathlib.Path(tmp))
        local_uri = f"{local_db.resolve().as_uri()}?mode=ro"
        with contextlib.closing(sqlite3.connect(local_uri, uri=True)) as conn:
            rooms = conn.execute(
                """
                SELECT room_id, last_read_at, room_info
                FROM rooms
                WHERE race_instance_id = ?
                  AND season = ?
                  AND weather = ?
                  AND ground_condition = ?
                  AND entry_num = 9
                  AND last_read_at <= ?
                ORDER BY room_id
                """,
                (cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], cutoff_unix),
            ).fetchall()

            for room_id, room_read_at, room_info_raw in rooms:
                room_info = json.loads(room_info_raw)
                users = conn.execute(
                    """
                    SELECT viewer_id, last_read_at, user_info
                    FROM room_users
                    WHERE room_id = ? AND last_read_at <= ?
                    ORDER BY viewer_id
                    """,
                    (room_id, cutoff_unix),
                ).fetchall()

                for viewer_id, user_read_at, user_info_raw in users:
                    entries = conn.execute(
                        """
                        SELECT trained_chara_id, trained_chara
                        FROM room_entries
                        WHERE room_id = ? AND viewer_id = ? AND last_read_at = ?
                        ORDER BY trained_chara_id
                        """,
                        (room_id, viewer_id, user_read_at),
                    ).fetchall()
                    if len(entries) != 3:
                        continue

                    trained_ids = [int(row[0]) for row in entries]
                    charas = [json.loads(row[1]) for row in entries]
                    read_ts = int(user_read_at or room_read_at)
                    collected_dt = dt.datetime.fromtimestamp(read_ts, tz=dt.UTC)
                    user_info = json.loads(user_info_raw)
                    owner_obj = {**user_info, "viewer_id": int(viewer_id)}
                    capture = {
                        "campaign_id": campaign,
                        "collected_at": collected_dt.isoformat().replace("+00:00", "Z"),
                        "room_info": room_info,
                        "owner": owner_obj,
                        "team_key": {
                            "owner_viewer_id": int(viewer_id),
                            "owner_trained_chara_ids": trained_ids,
                        },
                        "room_user_detail": {
                            "viewer_id": int(viewer_id),
                            "trained_chara_array": charas,
                        },
                    }
                    try:
                        owner_key, captured_dt = validate_capture(capture, campaign)
                    except (ValueError, KeyError, TypeError):
                        skipped_invalid += 1
                        continue

                    canonical = json.dumps(capture, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
                    sha = hashlib.sha256(canonical).hexdigest()
                    source_name = f"roombots/{slug}/lobby.sqlite#room:{room_id}:viewer:{viewer_id}"
                    records.append(
                        (
                            int(cfg["event_id"]),
                            sha,
                            owner_key,
                            captured_dt,
                            source_name,
                            Json(capture),
                            captured_dt,
                        )
                    )

    return records, skipped_invalid


def ingest_campaign(
    db,
    campaign: str,
    cutoff_iso: str,
    lobby_db_path: str | pathlib.Path | None = None,
    require_lobby_file: bool = False,
) -> dict:
    """Read Roombot lobby.sqlite and upsert unique captures into cm_analytics.cm_team_captures."""
    path = resolve_lobby_db_path(campaign, lobby_db_path)
    if not path.is_file():
        if require_lobby_file:
            raise FileNotFoundError(f"Roombot lobby database not found: {path}")
        return {"campaign": campaign, "lobbyDb": str(path), "missing": True, "extracted": 0, "inserted": 0, "skippedInvalid": 0}

    records, skipped_invalid = extract_captures_from_sqlite(path, campaign, cutoff_iso)
    inserted = 0
    if records:
        with db:
            with db.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO cm_analytics.cm_team_captures
                        (event_id, capture_sha256, owner_key, captured_at, source_name, payload, archived_at)
                    VALUES %s
                    ON CONFLICT (event_id, capture_sha256) DO NOTHING
                    """,
                    records,
                    page_size=250,
                )
                inserted = cur.rowcount

    return {
        "campaign": campaign,
        "lobbyDb": str(path),
        "missing": False,
        "extracted": len(records),
        "inserted": inserted,
        "skippedInvalid": skipped_invalid,
    }


def main() -> None:
    import argparse
    import psycopg2

    parser = argparse.ArgumentParser(description="Ingest Roombot lobby.sqlite captures into PostgreSQL")
    parser.add_argument("--campaign", choices=sorted(CAMPAIGNS), required=True)
    parser.add_argument("--lobby-db", help="Explicit path to Roombot lobby.sqlite")
    parser.add_argument("--cutoff", help="ISO-8601 UTC cutoff (default: now)")
    parser.add_argument("--require-file", action="store_true")
    args = parser.parse_args()

    cutoff = args.cutoff or dt.datetime.now(dt.UTC).isoformat().replace("+00:00", "Z")
    dsn = os.environ.get("CM_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError("Set CM_DATABASE_URL or DATABASE_URL")

    with contextlib.closing(psycopg2.connect(dsn, application_name="umamoe-lobby-ingest")) as db:
        result = ingest_campaign(db, args.campaign, cutoff, args.lobby_db, require_lobby_file=args.require_file)
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
