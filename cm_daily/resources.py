"""Resource-service client & loader replacing static umdb.json completely."""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import os
import pathlib
import re
import urllib.request

DEFAULT_RESOURCES_URL = "http://192.168.100.2:3004"
DEBUFF_EFFECT_TYPES = frozenset((9, 13, 21, 29, 31))
REQUIRED_ARTIFACTS = (
    "simulator_skills.json",
    "skills.json",
    "character.json",
    "character_names.json",
    "support-cards-db.json",
    "simulator_courses.json",
    "room_match_races.json",
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: pathlib.Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _write_atomic(path: pathlib.Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.partial")
    tmp.write_bytes(data)
    tmp.replace(path)


def _http_get(url: str, timeout: int = 30) -> bytes:
    req = urllib.request.Request(url, headers={"Accept-Encoding": "identity"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Resource HTTP {resp.status} for {url}")
        return resp.read()


def fetch_and_freeze(
    base_url: str | None = None,
    cache_root: str | pathlib.Path | None = None,
) -> dict:
    """Fetch manifest + required artifacts from umamoe-resources and verify SHA-256s."""
    origin = (
        base_url
        or os.environ.get("RESOURCE_SERVICE_URL")
        or os.environ.get("UMAMOE_RESOURCES_URL")
        or DEFAULT_RESOURCES_URL
    ).rstrip("/")
    root = pathlib.Path(
        cache_root
        or os.environ.get("CM_RESOURCES_CACHE")
        or "/var/lib/umamoe-analytics/cm/resources"
    ).resolve()

    manifest = json.loads(_http_get(f"{origin}/resources/manifest.json").decode("utf-8"))
    version = manifest["version"]
    if not re.fullmatch(r"[A-Za-z0-9._:-]+", version):
        raise ValueError(f"Unsafe resource version string: {version!r}")
    safe_dir_name = version.replace(":", "_")
    bundle_dir = root / safe_dir_name
    bundle_manifest_path = bundle_dir / "bundle-manifest.json"

    if bundle_manifest_path.exists():
        meta = json.loads(bundle_manifest_path.read_text(encoding="utf-8"))
        if verify_resource_bundle(bundle_dir, meta.get("bundleSha256")):
            return {
                "version": version,
                "bundleDir": str(bundle_dir),
                "bundleSha256": _sha256_file(bundle_manifest_path),
            }

    by_name = {item["name"]: item for item in manifest.get("artifacts", [])}
    file_hashes: dict[str, str] = {}
    bundle_dir.mkdir(parents=True, exist_ok=True)

    for name in REQUIRED_ARTIFACTS:
        item = by_name.get(name)
        if not item:
            raise KeyError(f"Resource manifest missing required artifact {name!r}")
        raw_resp = _http_get(f"{origin}{item['path']}", timeout=60)
        if item.get("content_encoding") == "gzip" or item["path"].endswith(".gz"):
            raw_json = gzip.decompress(raw_resp)
        else:
            raw_json = raw_resp
        actual_sha = _sha256_bytes(raw_json)
        expected_sha = item.get("sha256")
        if expected_sha and actual_sha != expected_sha:
            raise ValueError(f"SHA-256 mismatch for {name}: expected {expected_sha}, got {actual_sha}")
        if item.get("json_bytes") is not None and len(raw_json) != int(item["json_bytes"]):
            raise ValueError(f"Byte length mismatch for {name}: expected {item['json_bytes']}, got {len(raw_json)}")
        _write_atomic(bundle_dir / name, raw_json)
        file_hashes[name] = actual_sha

    bundle_meta = {
        "schemaVersion": 1,
        "version": version,
        "basePath": manifest.get("base_path"),
        "master": manifest.get("master"),
        "fetchedAt": dt.datetime.now(dt.UTC).isoformat(),
        "files": file_hashes,
    }
    _write_atomic(
        bundle_manifest_path,
        (json.dumps(bundle_meta, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8"),
    )
    return {
        "version": version,
        "bundleDir": str(bundle_dir),
        "bundleSha256": _sha256_file(bundle_manifest_path),
    }


def verify_resource_bundle(bundle_dir: str | pathlib.Path, expected_sha256: str | None = None) -> bool:
    bundle = pathlib.Path(bundle_dir)
    manifest_path = bundle / "bundle-manifest.json"
    if not manifest_path.is_file():
        return False
    if expected_sha256 and _sha256_file(manifest_path) != expected_sha256:
        return False
    meta = json.loads(manifest_path.read_text(encoding="utf-8"))
    files = meta.get("files", {})
    for name in REQUIRED_ARTIFACTS:
        p = bundle / name
        if not p.is_file() or _sha256_file(p) != files.get(name):
            return False
    return True


def resolve_bundle_dir(bundle_dir: str | pathlib.Path | None = None) -> pathlib.Path:
    raw = bundle_dir or os.environ.get("CM_RESOURCES_DIR") or os.environ.get("SIMDATA_RESOURCES_DIR")
    if not raw:
        raise RuntimeError("CM_RESOURCES_DIR is required (or pass bundle_dir)")
    return pathlib.Path(raw).resolve()


def _parse_icon_id(icon_name: str | None) -> int:
    if not icon_name:
        return 0
    m = re.search(r"(\d+)", str(icon_name))
    return int(m.group(1)) if m else 0


def _is_debuff_simulator_skill(entry: dict) -> bool:
    for alt in entry.get("alternatives", ()):
        for eff in alt.get("effects", ()):
            et = eff.get("effect_type")
            mod = eff.get("modifier", 0)
            if et in DEBUFF_EFFECT_TYPES and (et == 13 or mod < 0):
                return True
    return False


def load_skills(bundle_dir: str | pathlib.Path | None = None) -> dict[int, dict]:
    """Return {skill_id: {id, name, rarity, base_cost, icon_id, is_debuff}}."""
    bundle = resolve_bundle_dir(bundle_dir)
    sim_raw = json.loads((bundle / "simulator_skills.json").read_text(encoding="utf-8"))
    ui_raw = json.loads((bundle / "skills.json").read_text(encoding="utf-8"))

    ui_by_id = {int(s["skill_id"]): s for s in ui_raw if s.get("skill_id") is not None}
    sim_by_id = {int(s["skill_id"]): s for s in sim_raw.get("skills", []) if s.get("skill_id") is not None}

    merged: dict[int, dict] = {}
    for sid in set(ui_by_id) | set(sim_by_id):
        ui = ui_by_id.get(sid, {})
        sim = sim_by_id.get(sid, {})
        rarity = sim.get("rarity") if sim.get("rarity") is not None else ui.get("rarity", 0)
        merged[sid] = {
            "id": sid,
            "name": ui.get("name") or str(sid),
            "rarity": int(rarity or 0),
            "base_cost": int(ui.get("base_cost") or 0),
            "icon_id": _parse_icon_id(ui.get("icon")),
            "is_debuff": _is_debuff_simulator_skill(sim) if sim else False,
        }
    return merged


def is_debuffer_runner(runner: dict, score: int, skills_map: dict[int, dict]) -> bool:
    ids = [int(s["skill_id"]) for s in runner.get("skills", ())]
    if not ids:
        return False
    debuff_count = sum(1 for sid in ids if skills_map.get(sid, {}).get("is_debuff", False))
    ratio = debuff_count / len(ids)
    gold = [sid for sid in ids if skills_map.get(sid, {}).get("rarity") == 2]
    return (
        ratio >= 1 / 3
        or (bool(score) and 0 < score <= 20444 and ratio >= 1 / 5)
        or (any(sid in (110071, 910071) for sid in ids) and bool(gold) and all(skills_map.get(sid, {}).get("is_debuff", False) for sid in gold))
    )


def skill_points_cost(skill_ids: list[int], skills_map: dict[int, dict]) -> int:
    total = 0
    for sid in skill_ids:
        skill = skills_map.get(sid, {})
        upgrade = 0
        last = sid % 10
        rarity = skill.get("rarity", 0)
        if rarity == 2:
            paired = sid + 1 if last == 1 else sid - 1
            upgrade = skills_map.get(paired, {}).get("base_cost", 0)
        elif rarity == 1 and last == 1 and skills_map.get(sid + 1, {}).get("rarity") == 1:
            upgrade = skills_map.get(sid + 1, {}).get("base_cost", 0)
        total += skill.get("base_cost", 0) + upgrade
    return total


def load_cards_and_charas(bundle_dir: str | pathlib.Path | None = None) -> tuple[dict[int, dict], list[int], list[int]]:
    """Return (cards_by_id, sorted_card_ids, sorted_support_card_ids)."""
    bundle = resolve_bundle_dir(bundle_dir)
    chars = json.loads((bundle / "character.json").read_text(encoding="utf-8"))
    names = json.loads((bundle / "character_names.json").read_text(encoding="utf-8"))
    supports = json.loads((bundle / "support-cards-db.json").read_text(encoding="utf-8"))

    cards_by_id: dict[int, dict] = {}
    card_ids: set[int] = set()
    for entry in chars:
        cid = int(entry["id"])
        chara_id = cid // 100
        skin = f"{cid % 100:02d}"
        name_rec = names.get(str(chara_id), {})
        chara_name = name_rec.get("name_en") or name_rec.get("name") or entry.get("name_en") or entry.get("name") or str(chara_id)
        outfit = (
            (entry.get("title_en") or "").strip("[] ")
            or name_rec.get("skins", {}).get(skin, "")
        )
        cards_by_id[cid] = {"chara": chara_id, "name": chara_name, "outfit": outfit}
        card_ids.add(cid)

    # Also include any skin combinations listed in character_names.json if absent from character.json
    for chara_key, rec in names.items():
        if not chara_key.isdigit():
            continue
        chara_id = int(chara_key)
        chara_name = rec.get("name_en") or rec.get("name") or chara_key
        for skin_code, skin_label in rec.get("skins", {}).items():
            if not str(skin_code).isdigit():
                continue
            cid = chara_id * 100 + int(skin_code)
            if cid not in cards_by_id:
                cards_by_id[cid] = {"chara": chara_id, "name": chara_name, "outfit": str(skin_label or "")}
            card_ids.add(cid)

    support_ids = sorted({int(item["id"]) for item in supports if str(item.get("id", "")).isdigit()})
    return cards_by_id, sorted(card_ids), support_ids


def resolve_course_distance(
    bundle_dir: str | pathlib.Path | None = None,
    course_id: int | None = None,
    race_instance_id: int | None = None,
) -> int:
    bundle = resolve_bundle_dir(bundle_dir)
    courses_doc = json.loads((bundle / "simulator_courses.json").read_text(encoding="utf-8"))
    by_course = {int(c["course_id"]): int(c["distance"]) for c in courses_doc.get("courses", [])}

    if course_id is not None and int(course_id) in by_course:
        return by_course[int(course_id)]

    if race_instance_id is not None:
        rm_doc = json.loads((bundle / "room_match_races.json").read_text(encoding="utf-8"))
        for cm in rm_doc.get("champions_meetings", []):
            for race in cm.get("races", []):
                if int(race.get("race_instance_id", -1)) == int(race_instance_id):
                    csid = int(race["course_set_id"])
                    if csid in by_course:
                        return by_course[csid]
        for race in rm_doc.get("races", []):
            if int(race.get("race_instance_id", -1)) == int(race_instance_id):
                csid = int(race["course_set_id"])
                if csid in by_course:
                    return by_course[csid]

    raise KeyError(f"Could not resolve course distance for course_id={course_id}, race_instance_id={race_instance_id}")
