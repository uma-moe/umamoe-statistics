"""Config-driven campaign definitions shared by ingestion, orchestration, and publication."""
from __future__ import annotations

import json
import os
import pathlib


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
    return data


CAMPAIGNS = _load_campaigns()


def active_campaigns(only: str | None = None) -> list[str]:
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
    return [cid for cid, cfg in CAMPAIGNS.items() if cfg.get("enabled", True)]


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
