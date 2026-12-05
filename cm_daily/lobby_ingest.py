"""Ingest Roombot lobby captures (from PostgreSQL or SQLite export) into cm_analytics.cm_team_captures."""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import itertools
import json
import os
import pathlib
import shutil
import sqlite3
import tempfile
import time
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


def _room_has_no_rating_restriction(room_info: dict) -> bool:
    """Reject Open League max-rank rooms, min-rank rooms, and character-restricted rooms."""
    if int(room_info.get("trained_chara_restriction") or 0) != 0:
        return False
    if int(room_info.get("restriction_type") or 0) != 0:
        return False
    restricted_charas = room_info.get("restrict_chara_info_array")
    if isinstance(restricted_charas, list) and len(restricted_charas) > 0:
        return False
    return True


def _parse_cutoff(cutoff_iso: str) -> dt.datetime:
    cutoff_dt = dt.datetime.fromisoformat(cutoff_iso.replace("Z", "+00:00"))
    if cutoff_dt.tzinfo is None:
        cutoff_dt = cutoff_dt.replace(tzinfo=dt.UTC)
    return cutoff_dt.astimezone(dt.UTC)


def _normalize_timestamp(value) -> dt.datetime:
    if isinstance(value, (int, float)):
        return dt.datetime.fromtimestamp(int(value), tz=dt.UTC)
    if isinstance(value, str):
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.replace(tzinfo=dt.UTC) if parsed.tzinfo is None else parsed.astimezone(dt.UTC)
    if isinstance(value, dt.datetime):
        return value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)
    raise ValueError(f"Unsupported timestamp value: {value!r}")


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
    if not _room_has_no_rating_restriction(room_info):
        raise ValueError(f"Restricted room_info rejected for {campaign}")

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


def _build_dedup_capture_payload(
    *,
    campaign: str,
    source_prefix: str,
    viewer_id: int,
    trained_ids: list[int],
    running_styles: list[int],
    race_instance_id: int,
    season: int,
    weather: int,
    ground_condition: int,
    entry_num: int,
    first_observed_at,
    first_room_id: int,
    raw_charas: tuple,
) -> tuple[str, str, dt.datetime, str, dict] | None:
    """Build a validated, immutable capture payload + SHA-256 from a deduplicated team record."""
    if len(trained_ids) != 3 or len(running_styles) != 3 or len(raw_charas) != 3:
        return None
    first_dt = _normalize_timestamp(first_observed_at)
    first_iso = first_dt.isoformat().replace("+00:00", "Z")
    charas = []
    for raw_chara, style in zip(raw_charas, running_styles, strict=True):
        runner = dict(raw_chara) if isinstance(raw_chara, dict) else json.loads(raw_chara)
        # Apply the exact running_style captured for this team configuration.
        runner["running_style"] = int(style)
        charas.append(runner)

    room_info = {
        "room_id": int(first_room_id),
        "race_instance_id": int(race_instance_id),
        "season": int(season),
        "weather": int(weather),
        "ground_condition": int(ground_condition),
        "entry_num": int(entry_num),
        "trained_chara_restriction": 0,
        "restriction_type": 0,
        "restrict_chara_info_array": [],
    }
    capture = {
        "campaign_id": campaign,
        "collected_at": first_iso,
        "first_observed_at": first_iso,
        "room_info": room_info,
        "owner": {"viewer_id": int(viewer_id)},
        "team_key": {
            "owner_viewer_id": int(viewer_id),
            "owner_trained_chara_ids": [int(x) for x in trained_ids],
        },
        "room_user_detail": {
            "viewer_id": int(viewer_id),
            "trained_chara_array": charas,
        },
    }
    owner_key, captured_dt = validate_capture(capture, campaign)
    canonical = json.dumps(capture, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    sha = hashlib.sha256(canonical).hexdigest()
    id_part = ",".join(str(int(x)) for x in trained_ids)
    style_part = ",".join(str(int(x)) for x in running_styles)
    source_name = f"{source_prefix}#team:{int(viewer_id)}:{id_part}:{style_part}"
    return sha, owner_key, captured_dt, source_name, capture


def _build_dedup_capture_record(
    *,
    campaign: str,
    cfg: dict,
    source_prefix: str,
    viewer_id: int,
    trained_ids: list[int],
    running_styles: list[int],
    race_instance_id: int,
    season: int,
    weather: int,
    ground_condition: int,
    entry_num: int,
    first_observed_at,
    first_room_id: int,
    raw_charas: tuple,
) -> tuple | None:
    """Build a deterministic cm_team_captures row from a deduplicated team record."""
    built = _build_dedup_capture_payload(
        campaign=campaign,
        source_prefix=source_prefix,
        viewer_id=viewer_id,
        trained_ids=trained_ids,
        running_styles=running_styles,
        race_instance_id=race_instance_id,
        season=season,
        weather=weather,
        ground_condition=ground_condition,
        entry_num=entry_num,
        first_observed_at=first_observed_at,
        first_room_id=first_room_id,
        raw_charas=raw_charas,
    )
    if built is None:
        return None
    sha, owner_key, captured_dt, source_name, capture = built
    return (
        int(cfg["event_id"]),
        sha,
        owner_key,
        captured_dt,
        source_name,
        Json(capture),
        captured_dt,
    )


def postgres_lobby_tables_available(db) -> bool:
    with db.cursor() as cur:
        cur.execute(
            """
            SELECT CASE
                WHEN to_regclass('public.roombot_lobby_teams') IS NOT NULL
                 AND to_regclass('public.roombot_lobby_trained_charas') IS NOT NULL
                THEN has_table_privilege(to_regclass('public.roombot_lobby_teams'), 'SELECT')
                 AND has_table_privilege(to_regclass('public.roombot_lobby_trained_charas'), 'SELECT')
                ELSE FALSE
            END
            """
        )
        row = cur.fetchone()
        return bool(row and row[0])


def postgres_lobby_has_rows(db, cm_slug: str) -> bool:
    with db.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM public.roombot_lobby_teams WHERE cm_slug = %s LIMIT 1",
            (cm_slug,),
        )
        return cur.fetchone() is not None


def _allowed_seasons(season: int) -> list[int]:
    """Match Roombot CM catalog semantics: cherry-blossom season 5 and spring season 1 are equivalent."""
    return [1, 5] if int(season) in (1, 5) else [int(season)]


_POSTGRES_LOBBY_SELECT_SQL = """
    SELECT t.viewer_id,
           t.trained_chara_ids,
           t.running_styles,
           t.race_instance_id,
           t.season,
           t.weather,
           t.ground_condition,
           t.entry_num,
           t.first_observed_at,
           t.first_room_id,
           c1.trained_chara,
           c2.trained_chara,
           c3.trained_chara
    FROM public.roombot_lobby_teams t
    JOIN public.roombot_lobby_trained_charas c1
      ON c1.viewer_id = t.viewer_id
     AND c1.trained_chara_id = t.trained_chara_ids[1]
    JOIN public.roombot_lobby_trained_charas c2
      ON c2.viewer_id = t.viewer_id
     AND c2.trained_chara_id = t.trained_chara_ids[2]
    JOIN public.roombot_lobby_trained_charas c3
      ON c3.viewer_id = t.viewer_id
     AND c3.trained_chara_id = t.trained_chara_ids[3]
    WHERE t.cm_slug = %s
      AND t.season = ANY(%s)
      AND t.weather = %s
      AND t.ground_condition = %s
      AND t.entry_num = 9
      AND t.first_observed_at <= %s
    ORDER BY t.viewer_id, t.trained_chara_ids, t.running_styles
"""


def stream_postgres_captures(db, campaign: str, cutoff_iso: str, *, cursor_name: str | None = "cm_freeze_roombot_lobby"):
    """Stream (capture_sha256, payload_dict) directly from public.roombot_lobby_* without copying into cm_team_captures."""
    cfg = CAMPAIGNS[campaign]
    slug = cfg.get("cm_slug", campaign)
    cutoff_dt = _parse_cutoff(cutoff_iso)
    allowed_seasons = _allowed_seasons(cfg["season"])
    seen_shas: set[str] = set()

    cursor_ctx = db.cursor(name=cursor_name) if cursor_name else db.cursor()
    with cursor_ctx as stream:
        if cursor_name:
            stream.itersize = 100
        stream.execute(
            _POSTGRES_LOBBY_SELECT_SQL,
            (slug, allowed_seasons, cfg["weather"], cfg["ground"], cutoff_dt),
        )
        for row in stream:
            (
                viewer_id,
                trained_ids,
                running_styles,
                _race_instance_id,
                _season,
                weather,
                ground_condition,
                entry_num,
                first_observed_at,
                first_room_id,
                c1,
                c2,
                c3,
            ) = row
            try:
                built = _build_dedup_capture_payload(
                    campaign=campaign,
                    source_prefix=f"postgres/roombot_lobby/{slug}",
                    viewer_id=viewer_id,
                    trained_ids=list(trained_ids),
                    running_styles=list(running_styles),
                    # Roombot already matched cm_slug on course + conditions (including Spring 1/5);
                    # stamp canonical campaign event_id/season so alternate course presets never shadow a team.
                    race_instance_id=int(cfg["event_id"]),
                    season=int(cfg["season"]),
                    weather=weather,
                    ground_condition=ground_condition,
                    entry_num=entry_num,
                    first_observed_at=first_observed_at,
                    first_room_id=first_room_id,
                    raw_charas=(c1, c2, c3),
                )
            except (ValueError, KeyError, TypeError):
                continue
            if built is None:
                continue
            sha, _owner_key, _captured_dt, _source_name, capture = built
            if sha in seen_shas:
                continue
            seen_shas.add(sha)
            yield sha, capture


def _snapshot_lobby_sqlite(src: pathlib.Path, tmp_dir: pathlib.Path, attempts: int = 5, retry_delay: float = 1.5) -> pathlib.Path:
    """Stream-copy lobby.sqlite locally with PRAGMA quick_check retries to handle concurrent writes."""
    dst = tmp_dir / "lobby.sqlite"
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            with src.open("rb") as src_f, dst.open("wb") as dst_f:
                shutil.copyfileobj(src_f, dst_f, 4 * 1024 * 1024)
            for suffix in ("-wal", "-shm"):
                sidecar = src.with_name(src.name + suffix)
                if sidecar.exists():
                    shutil.copy2(sidecar, dst.with_name(dst.name + suffix))
                else:
                    dst.with_name(dst.name + suffix).unlink(missing_ok=True)
            dst_uri = f"{dst.resolve().as_uri()}?mode=ro"
            with contextlib.closing(sqlite3.connect(dst_uri, uri=True)) as conn:
                check = conn.execute("PRAGMA quick_check").fetchone()
                if not check or check[0] != "ok":
                    raise sqlite3.DatabaseError(f"PRAGMA quick_check failed: {check!r}")
            return dst
        except (sqlite3.DatabaseError, OSError) as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(retry_delay)
    raise RuntimeError(f"Failed to snapshot readable lobby.sqlite from {src} after {attempts} attempts: {last_error}") from last_error


def _extract_from_exported_sqlite(
    conn: sqlite3.Connection,
    campaign: str,
    cfg: dict,
    slug: str,
    cutoff_unix: int,
) -> tuple[list[tuple], int]:
    """Read deduplicated captures from a PostgreSQL-exported lobby.sqlite (`teams` + `trained_charas`)."""
    records: list[tuple] = []
    seen_shas: set[str] = set()
    skipped_invalid = 0

    allowed_seasons = _allowed_seasons(cfg["season"])
    season_placeholders = ",".join("?" for _ in allowed_seasons)
    cursor = conn.execute(
        f"""
        SELECT t.viewer_id,
               t.trained_chara_id_1, t.trained_chara_id_2, t.trained_chara_id_3,
               t.running_style_1, t.running_style_2, t.running_style_3,
               t.race_instance_id, t.season, t.weather, t.ground_condition, t.entry_num,
               t.first_observed_at, t.first_room_id,
               c1.trained_chara, c2.trained_chara, c3.trained_chara
        FROM teams t
        JOIN trained_charas c1
          ON c1.viewer_id = t.viewer_id AND c1.trained_chara_id = t.trained_chara_id_1
        JOIN trained_charas c2
          ON c2.viewer_id = t.viewer_id AND c2.trained_chara_id = t.trained_chara_id_2
        JOIN trained_charas c3
          ON c3.viewer_id = t.viewer_id AND c3.trained_chara_id = t.trained_chara_id_3
        WHERE t.season IN ({season_placeholders})
          AND t.weather = ?
          AND t.ground_condition = ?
          AND t.entry_num = 9
          AND t.first_observed_at <= ?
        ORDER BY t.viewer_id,
                 t.trained_chara_id_1, t.trained_chara_id_2, t.trained_chara_id_3,
                 t.running_style_1, t.running_style_2, t.running_style_3
        """,
        (*allowed_seasons, cfg["weather"], cfg["ground"], cutoff_unix),
    )
    for row in cursor:
        (
            viewer_id,
            id1, id2, id3,
            s1, s2, s3,
            _race_instance_id, _season, weather, ground_condition, entry_num,
            first_observed_at, first_room_id,
            c1, c2, c3,
        ) = row
        try:
            record = _build_dedup_capture_record(
                campaign=campaign,
                cfg=cfg,
                source_prefix=f"roombots/{slug}/lobby.sqlite",
                viewer_id=viewer_id,
                trained_ids=[id1, id2, id3],
                running_styles=[s1, s2, s3],
                race_instance_id=int(cfg["event_id"]),
                season=int(cfg["season"]),
                weather=weather,
                ground_condition=ground_condition,
                entry_num=entry_num,
                first_observed_at=first_observed_at,
                first_room_id=first_room_id,
                raw_charas=(c1, c2, c3),
            )
        except (ValueError, KeyError, TypeError):
            skipped_invalid += 1
            continue
        if record is None:
            skipped_invalid += 1
            continue
        sha = record[1]
        if sha in seen_shas:
            continue
        seen_shas.add(sha)
        records.append(record)

    return records, skipped_invalid


def _extract_from_legacy_sqlite(
    conn: sqlite3.Connection,
    campaign: str,
    cfg: dict,
    slug: str,
    cutoff_unix: int,
) -> tuple[list[tuple], int]:
    """Read complete 3-Uma unrestricted captures from a legacy Roombot lobby.sqlite."""
    records: list[tuple] = []
    seen_shas: set[str] = set()
    skipped_invalid = 0

    cursor = conn.execute(
        """
        SELECT r.room_id, r.last_read_at, r.room_info,
               u.viewer_id, u.last_read_at, u.user_info,
               e.trained_chara_id, e.trained_chara
        FROM rooms r
        JOIN room_users u
          ON u.room_id = r.room_id AND u.last_read_at <= ?
        JOIN room_entries e
          ON e.room_id = u.room_id AND e.viewer_id = u.viewer_id AND e.last_read_at = u.last_read_at
        WHERE r.race_instance_id = ?
          AND r.season = ?
          AND r.weather = ?
          AND r.ground_condition = ?
          AND r.entry_num = 9
          AND r.last_read_at <= ?
        ORDER BY r.room_id, u.viewer_id, e.trained_chara_id
        """,
        (cutoff_unix, cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], cutoff_unix),
    )
    for (room_id, viewer_id), group_iter in itertools.groupby(cursor, key=lambda row: (row[0], row[3])):
        group = list(group_iter)
        if len(group) != 3:
            continue
        _, room_read_at, room_info_raw, _, user_read_at, user_info_raw, _, _ = group[0]
        room_info = json.loads(room_info_raw)
        if not _room_has_no_rating_restriction(room_info):
            continue
        trained_ids = [int(row[6]) for row in group]
        charas = [json.loads(row[7]) for row in group]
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
        if sha in seen_shas:
            continue
        seen_shas.add(sha)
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


def extract_captures_from_sqlite(
    lobby_db_path: pathlib.Path,
    campaign: str,
    cutoff_iso: str,
) -> tuple[list[tuple], int]:
    """Read complete 3-Uma captures from either a deduplicated export or legacy lobby.sqlite up to cutoff_iso."""
    cfg = CAMPAIGNS[campaign]
    slug = cfg.get("cm_slug", campaign)
    cutoff_unix = int(_parse_cutoff(cutoff_iso).timestamp())

    with tempfile.TemporaryDirectory(prefix="lobby-ingest-") as tmp:
        local_db = _snapshot_lobby_sqlite(lobby_db_path, pathlib.Path(tmp))
        local_uri = f"{local_db.resolve().as_uri()}?mode=ro"
        with contextlib.closing(sqlite3.connect(local_uri, uri=True)) as conn:
            tables = {
                row[0]
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
            if "teams" in tables and "trained_charas" in tables:
                return _extract_from_exported_sqlite(conn, campaign, cfg, slug, cutoff_unix)
            return _extract_from_legacy_sqlite(conn, campaign, cfg, slug, cutoff_unix)


def _upsert_captures(db, records: list[tuple], page_size: int = 250) -> int:
    if not records:
        return 0
    inserted = 0
    with db:
        with db.cursor() as cur:
            for start in range(0, len(records), page_size):
                batch = records[start : start + page_size]
                execute_values(
                    cur,
                    """
                    INSERT INTO cm_analytics.cm_team_captures
                        (event_id, capture_sha256, owner_key, captured_at, source_name, payload, archived_at)
                    VALUES %s
                    ON CONFLICT (event_id, capture_sha256) DO NOTHING
                    """,
                    batch,
                    page_size=page_size,
                )
                if cur.rowcount and cur.rowcount > 0:
                    inserted += cur.rowcount
    return inserted


def ingest_campaign(
    db,
    campaign: str,
    cutoff_iso: str,
    lobby_db_path: str | pathlib.Path | None = None,
    require_lobby_file: bool = False,
) -> dict:
    """Ingest legacy/explicit SQLite captures into cm_team_captures; no-op when PostgreSQL lobby tables are active."""
    cfg = CAMPAIGNS[campaign]
    slug = cfg.get("cm_slug", campaign)

    if lobby_db_path is None and not require_lobby_file and postgres_lobby_tables_available(db):
        if postgres_lobby_has_rows(db, slug) or not resolve_lobby_db_path(campaign).is_file():
            # Freeze streams directly from public.roombot_lobby_* so raw captures are never double-stored.
            return {
                "campaign": campaign,
                "source": "postgres",
                "cmSlug": slug,
                "directRead": True,
                "missing": False,
                "extracted": 0,
                "inserted": 0,
                "skippedInvalid": 0,
            }

    path = resolve_lobby_db_path(campaign, lobby_db_path)
    if not path.is_file():
        if require_lobby_file:
            raise FileNotFoundError(f"Roombot lobby database not found: {path}")
        return {
            "campaign": campaign,
            "source": "sqlite",
            "lobbyDb": str(path),
            "missing": True,
            "extracted": 0,
            "inserted": 0,
            "skippedInvalid": 0,
        }

    records, skipped_invalid = extract_captures_from_sqlite(path, campaign, cutoff_iso)
    inserted = _upsert_captures(db, records)

    return {
        "campaign": campaign,
        "source": "sqlite",
        "lobbyDb": str(path),
        "missing": False,
        "extracted": len(records),
        "inserted": inserted,
        "skippedInvalid": skipped_invalid,
    }


def main() -> None:
    import argparse
    import psycopg2

    parser = argparse.ArgumentParser(description="Ingest Roombot lobby captures into cm_analytics.cm_team_captures")
    parser.add_argument("--campaign", choices=sorted(CAMPAIGNS), required=True)
    parser.add_argument("--lobby-db", help="Explicit path to a Roombot lobby.sqlite file (bypasses PostgreSQL)")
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
