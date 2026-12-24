"""Config-driven campaign definitions shared by ingestion, orchestration, and publication."""
from __future__ import annotations

import datetime as dt
import gzip
import json
import os
import pathlib
import re
import sys
import urllib.request

DEFAULT_RESOURCES_URL = "http://192.168.100.2:3004"
# Finals viewing runs for the last 24h before end_at (round=3, round_detail=3).
# Teams lock before finals go up, so the daily pipeline swaps over once finals start.
CM_FINALS_VIEWING_HOURS = 24
_NUMERIC_CM_RE = re.compile(r"^cm(\d+)$")


def _validate_iso_date(value: str, label: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid {label}: {value!r}") from exc


def _load_campaigns() -> dict[str, dict]:
    config_path = pathlib.Path(
        os.environ.get("CM_CAMPAIGNS_FILE")
        or pathlib.Path(__file__).with_name("campaigns.json")
    )
    data = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not data:
        raise ValueError(f"Invalid campaigns configuration: {config_path}")
    for cid, cfg in data.items():
        cfg.setdefault("cm_slug", cid)
        cfg.setdefault("surface", "Turf")
        cfg.setdefault("surface_index", 0)
        cfg.setdefault("enabled", True)
        cfg["schema"] = "cm_analytics"
        start_val = cfg.get("start")
        end_val = cfg.get("end")
        start_date = _validate_iso_date(start_val, f"{cid}.start") if start_val is not None else None
        end_date = _validate_iso_date(end_val, f"{cid}.end") if end_val is not None else None
        if start_date and end_date and end_date < start_date:
            raise ValueError(f"Campaign {cid!r} end date {end_val!r} precedes start date {start_val!r}")
    return data


CAMPAIGNS = _load_campaigns()


def default_study_date(now: dt.datetime | None = None, *, freeze_utc_hour: int = 8) -> str:
    current = (now or dt.datetime.now(dt.UTC)).astimezone(dt.UTC)
    return (
        current.date() if current.hour >= freeze_utc_hour else current.date() - dt.timedelta(days=1)
    ).isoformat()


def _parse_utc_timestamp(value: str | dt.datetime) -> dt.datetime:
    if isinstance(value, dt.datetime):
        parsed = value
    else:
        parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.UTC)
    return parsed.astimezone(dt.UTC)


def cm_end_study_date(
    end_at: str | dt.datetime,
    *,
    freeze_utc_hour: int = 8,
) -> dt.date:
    """Return the last study date before finals go up (24h before end_at)."""
    active_until = _parse_utc_timestamp(end_at) - dt.timedelta(hours=CM_FINALS_VIEWING_HOURS)
    return dt.date.fromisoformat(default_study_date(active_until, freeze_utc_hour=freeze_utc_hour))


def cm_end_dates_from_room_match_races(
    room_match_races: dict,
    *,
    freeze_utc_hour: int = 8,
) -> dict[str, dt.date]:
    """Derive per-CM last active study dates from room_match_races.json champions_meetings."""
    result: dict[str, dt.date] = {}
    for meeting in room_match_races.get("champions_meetings") or ():
        champions_id = meeting.get("champions_id")
        end_at = meeting.get("end_at")
        if champions_id is None or not end_at:
            continue
        try:
            slug = f"cm{int(champions_id)}"
            result[slug] = cm_end_study_date(end_at, freeze_utc_hour=freeze_utc_hour)
        except (TypeError, ValueError):
            continue
    return result


def load_resource_cm_end_dates(
    *,
    base_url: str | None = None,
    bundle_dir: str | pathlib.Path | None = None,
    freeze_utc_hour: int = 8,
    timeout: int = 10,
) -> dict[str, dt.date]:
    """Load CM finals-day cutoffs from local CM_RESOURCES_DIR or umamoe-resources; {} on failure."""
    raw_dir = bundle_dir or os.environ.get("CM_RESOURCES_DIR") or os.environ.get("SIMDATA_RESOURCES_DIR")
    if raw_dir:
        local_path = pathlib.Path(raw_dir) / "room_match_races.json"
        if local_path.is_file():
            try:
                doc = json.loads(local_path.read_text(encoding="utf-8"))
                return cm_end_dates_from_room_match_races(doc, freeze_utc_hour=freeze_utc_hour)
            except Exception as exc:
                print(
                    json.dumps({"campaignScheduleResourceWarning": str(exc), "source": str(local_path)}),
                    file=sys.stderr,
                    flush=True,
                )

    origin = (
        base_url
        or os.environ.get("RESOURCE_SERVICE_URL")
        or os.environ.get("UMAMOE_RESOURCES_URL")
        or DEFAULT_RESOURCES_URL
    ).rstrip("/")
    try:
        manifest_req = urllib.request.Request(
            f"{origin}/resources/manifest.json",
            headers={"Accept-Encoding": "identity"},
        )
        with urllib.request.urlopen(manifest_req, timeout=timeout) as resp:
            if resp.status != 200:
                raise RuntimeError(f"Resource HTTP {resp.status} for manifest.json")
            manifest = json.loads(resp.read().decode("utf-8"))
        artifact = next(
            (item for item in manifest.get("artifacts", []) if item.get("name") == "room_match_races.json"),
            None,
        )
        if not artifact:
            return {}
        rel_path = artifact.get("current_path") or artifact["path"]
        races_req = urllib.request.Request(
            f"{origin}{rel_path}",
            headers={"Accept-Encoding": "identity"},
        )
        with urllib.request.urlopen(races_req, timeout=timeout) as resp:
            if resp.status != 200:
                raise RuntimeError(f"Resource HTTP {resp.status} for {rel_path}")
            raw_bytes = resp.read()
        if artifact.get("content_encoding") == "gzip" or str(rel_path).endswith(".gz"):
            raw_bytes = gzip.decompress(raw_bytes)
        doc = json.loads(raw_bytes.decode("utf-8"))
        return cm_end_dates_from_room_match_races(doc, freeze_utc_hour=freeze_utc_hour)
    except Exception as exc:
        print(
            json.dumps({"campaignScheduleResourceWarning": str(exc), "origin": origin}),
            file=sys.stderr,
            flush=True,
        )
        return {}


def _previous_cm_slug(slug: str) -> str | None:
    match = _NUMERIC_CM_RE.match(slug)
    if not match:
        return None
    cm_num = int(match.group(1))
    return f"cm{cm_num - 1}" if cm_num > 1 else None


def _parse_study_date(value: str | dt.date | None) -> dt.date:
    if value is None:
        return dt.date.fromisoformat(default_study_date())
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.UTC).date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value))


def is_campaign_active_on(
    campaign: str,
    study_date: str | dt.date | None = None,
    *,
    include_ended: bool = False,
    resource_end_dates: dict[str, dt.date] | None = None,
) -> bool:
    """Return whether a campaign is scheduled for study_date based on enabled + [start, end]."""
    cfg = CAMPAIGNS[campaign]
    if not cfg.get("enabled", True):
        return False
    target = _parse_study_date(study_date)
    slug = cfg.get("cm_slug", campaign)
    start = cfg.get("start")
    start_date = dt.date.fromisoformat(start) if start else None
    if start_date is None and resource_end_dates:
        prev_slug = _previous_cm_slug(slug)
        if prev_slug and prev_slug in resource_end_dates:
            start_date = resource_end_dates[prev_slug] + dt.timedelta(days=1)
    if start_date and target < start_date:
        return False
    end = cfg.get("end")
    end_date = dt.date.fromisoformat(end) if end else (resource_end_dates or {}).get(slug)
    if not include_ended and end_date and target > end_date:
        return False
    return True


def active_campaigns(
    only: str | None = None,
    *,
    study_date: str | dt.date | None = None,
    include_ended: bool = False,
    resource_end_dates: dict[str, dt.date] | None = None,
) -> list[str]:
    if only:
        requested = [item.strip() for item in only.split(",") if item.strip()]
        for item in requested:
            if item not in CAMPAIGNS:
                raise KeyError(f"Unknown campaign {item!r}")
        return requested
    env_active = os.environ.get("CM_ACTIVE_CAMPAIGNS", "").strip()
    if env_active:
        requested = [item.strip() for item in env_active.split(",") if item.strip()]
        for item in requested:
            if item not in CAMPAIGNS:
                raise KeyError(f"Unknown campaign {item!r}")
        return requested
    target = _parse_study_date(study_date)
    return [
        cid
        for cid in CAMPAIGNS
        if is_campaign_active_on(
            cid,
            target,
            include_ended=include_ended,
            resource_end_dates=resource_end_dates,
        )
    ]


def campaign_environment(campaign: str) -> dict[str, str]:
    config = CAMPAIGNS[campaign]
    return {
        "CM_DAILY_CAMPAIGN": campaign,
        "CM_DAILY_COURSE_ID": str(config["course_id"]),
        "CM_DAILY_SETUP": json.dumps(
            {
                "race_instance_id": config["event_id"],
                "race_type": 8,
                "season": config["season"],
                "weather": config["weather"],
                "ground_condition": config["ground"],
                "start_time_type": 1,
            },
            separators=(",", ":"),
        ),
        "SIMDATA_CM_ID": campaign,
        "SIMDATA_COURSE": config["course"],
        "SIMDATA_COURSE_SURFACE": config.get("surface", "Turf"),
        "SIMDATA_COURSE_DISTANCE": config["distance"],
        "SIMDATA_CONDITIONS": config["conditions"],
        "SIMDATA_DISTANCE_INDEX": str(config["distance_index"]),
        "SIMDATA_SURFACE_INDEX": str(config.get("surface_index", 0)),
    }


def campaign_root(campaign: str, root: str | pathlib.Path | None = None) -> pathlib.Path:
    base = pathlib.Path(
        root
        or os.environ.get("CM_STATE_ROOT")
        or os.environ.get("CM20_STATE_ROOT")
        or "/var/lib/umamoe-analytics/cm"
    ).resolve()
    return base / campaign


def snapshot_base(campaign: str) -> dict:
    c = CAMPAIGNS[campaign]
    return {
        "schemaVersion": 2,
        "gameBuild": "global-resource-service",
        "randomSeed": 0,
        "raceType": 8,
        "initialLaneType": "equidistant",
        "isHalfGate": False,
        "season": c["season"],
        "weather": c["weather"],
        "time": 2,
        "groundCondition": c["ground_name"],
        "grade": 100,
        "isDirtGrade": 1 if c.get("surface_index", 0) == 1 else 0,
        "provenance": {"normalizerId": "captured-team-daily-v1"},
        "courseId": c["course_id"],
        "horses": [],
    }
