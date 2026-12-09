"""Resource-service client & loader replacing static umdb.json completely."""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import math
import os
import pathlib
import re
import urllib.request

DEFAULT_RESOURCES_URL = "http://192.168.100.2:3004"
DEBUFF_EFFECT_TYPES = frozenset((9, 13, 21, 29, 31))
EVO_SKILL_RARITY = 6
CHARACTER_EVO_ID_FROM = 100_000_000
INHERITED_UNIQUE_FROM = 900_000
INHERITED_UNIQUE_TO = 1_000_000
INHERITED_UNIQUE_BASE_COST = 200
NEGATIVE_ICON_RE = re.compile(r"_\d{4}4\.(?:png|webp)$", re.IGNORECASE)
UNIQUE_RARITY_DESC_RE = re.compile(r"Rarity:\s*(?:Upgraded\s+)?Unique", re.IGNORECASE)
ANY_RARITY_DESC_RE = re.compile(r"Rarity:", re.IGNORECASE)
WHEN_INHERITED_RE = re.compile(r"when inherited", re.IGNORECASE)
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


def _parse_non_negative_int(value) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or num < 0 or not num.is_integer():
        return None
    return int(num)


def _parse_positive_int(value) -> int | None:
    parsed = _parse_non_negative_int(value)
    return parsed if parsed is not None and parsed > 0 else None


def _is_truthy_flag(value) -> bool:
    return value is True or (isinstance(value, str) and value.lower() == "true")


def _is_unique_metadata(ui: dict) -> bool:
    if _is_truthy_flag(ui.get("unique")):
        return True
    desc = ui.get("description")
    if not isinstance(desc, str):
        return False
    if UNIQUE_RARITY_DESC_RE.search(desc):
        return True
    if ANY_RARITY_DESC_RE.search(desc):
        other_versions = ui.get("other_versions")
        if isinstance(other_versions, list) and any(
            isinstance(v, str) and WHEN_INHERITED_RE.search(v) for v in other_versions
        ):
            return True
    return False


def _is_debuff_simulator_skill(entry: dict) -> bool:
    for alt in entry.get("alternatives", ()):
        for eff in alt.get("effects", ()):
            et = eff.get("effect_type")
            mod = eff.get("modifier", 0)
            if et in DEBUFF_EFFECT_TYPES and (et == 13 or mod < 0):
                return True
    return False


def load_skills(bundle_dir: str | pathlib.Path | None = None) -> dict[int, dict]:
    """Return {skill_id: {id, name, rarity, base_cost, evolves_from, icon, icon_id, unique, inherited, is_debuff}}."""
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
        icon = ui.get("icon") if isinstance(ui.get("icon"), str) else ""
        merged[sid] = {
            "id": sid,
            "name": ui.get("name") or str(sid),
            "rarity": int(rarity or 0),
            "base_cost": _parse_non_negative_int(ui.get("base_cost")),
            "evolves_from": _parse_positive_int(ui.get("evolves_from")),
            "icon": icon,
            "icon_id": _parse_icon_id(icon),
            "unique": _is_unique_metadata(ui),
            "inherited": _is_truthy_flag(ui.get("inherited")),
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


def _is_evo_skill(skill: dict | None, sid: int) -> bool:
    if not skill:
        return False
    return int(skill.get("rarity") or 0) == EVO_SKILL_RARITY or sid >= CHARACTER_EVO_ID_FROM


def _is_unique_skill(skill: dict | None, sid: int) -> bool:
    if not skill or _is_evo_skill(skill, sid):
        return False
    rarity = int(skill.get("rarity") or 0)
    return bool(skill.get("unique")) or rarity in (4, 5)


def _is_negative_skill(skill: dict) -> bool:
    icon = skill.get("icon")
    return isinstance(icon, str) and bool(NEGATIVE_ICON_RE.search(icon))


def _group_skills(group_id: int, skills_map: dict[int, dict]) -> list[tuple[int, dict]]:
    first = group_id * 10
    return [(first + digit, skills_map[first + digit]) for digit in range(10) if (first + digit) in skills_map]


def _group_rank(sid: int, skill: dict, group: list[tuple[int, dict]]) -> int | None:
    if (
        _is_evo_skill(skill, sid)
        or bool(skill.get("unique"))
        or bool(skill.get("inherited"))
        or (INHERITED_UNIQUE_FROM <= sid < INHERITED_UNIQUE_TO)
    ):
        return None
    rarity = int(skill.get("rarity") or 0)
    if rarity == 2:
        return 3
    if rarity != 1:
        return None
    if _is_negative_skill(skill):
        return -1

    name = str(skill.get("name") or "").rstrip()
    if name.endswith("◎"):
        return 2
    if name.endswith("○"):
        return 1
    if name.endswith("×"):
        return -1

    whites = [
        (other_id, other)
        for other_id, other in group
        if other_id != sid and int(other.get("rarity") or 0) == 1 and not _is_negative_skill(other)
    ]
    if any(str(other.get("name") or "").rstrip().endswith(("○", "◎")) for _, other in whites):
        return -1
    if skill.get("base_cost") is None and any(other.get("base_cost") is not None for _, other in whites):
        return -1
    if any(
        other_id < sid
        and not str(other.get("name") or "").rstrip().endswith(("○", "◎", "×"))
        and (other.get("base_cost") is not None or skill.get("base_cost") is None)
        for other_id, other in whites
    ):
        return -1
    return 1


def _upgraded_skill(sid: int, skill: dict, skills_map: dict[int, dict]) -> tuple[int, dict] | None:
    if _is_evo_skill(skill, sid):
        base_id = _parse_positive_int(skill.get("evolves_from"))
        if base_id is None:
            return None
        base = skills_map.get(base_id)
        return (base_id, base) if base is not None else None

    group = _group_skills(sid // 10, skills_map)
    rank = _group_rank(sid, skill, group)
    if rank is None:
        return None

    lower: tuple[int, dict] | None = None
    lower_rank = 0
    for other_id, other in group:
        other_rank = None if other_id == sid else _group_rank(other_id, other, group)
        if other_rank is None or other_rank <= 0 or other_rank >= rank:
            continue
        if other_rank > lower_rank:
            lower = (other_id, other)
            lower_rank = other_rank
    return lower


def _resolve_skill(sid: int, skills_map: dict[int, dict]) -> tuple[int, dict | None, bool]:
    direct = skills_map.get(sid)
    if direct is not None:
        inherited = bool(direct.get("inherited")) or (INHERITED_UNIQUE_FROM <= sid < INHERITED_UNIQUE_TO)
        return sid, direct, inherited

    if INHERITED_UNIQUE_FROM <= sid < INHERITED_UNIQUE_TO:
        rest = str(sid)[1:]
        for prefix in ("1", "2", "3"):
            candidate_id = int(prefix + rest)
            candidate = skills_map.get(candidate_id)
            if candidate is not None:
                return candidate_id, candidate, True
        return sid, None, True

    return sid, None, False


def skill_points_cost(skill_ids: list[int], skills_map: dict[int, dict]) -> int:
    """Base effective SP purchase cost across learned skills and prerequisite chains."""
    costs: dict[int, int] = {}
    for raw_sid in skill_ids:
        sid = int(raw_sid)
        resolved_id, skill, inherited = _resolve_skill(sid, skills_map)
        if inherited or _is_unique_skill(skill, resolved_id):
            if inherited:
                key = int("9" + str(resolved_id)[1:]) if resolved_id >= 100_000 else sid
                costs[key] = INHERITED_UNIQUE_BASE_COST
            continue
        if skill is None:
            continue

        current_id = resolved_id
        current: dict | None = skill
        if (
            _is_evo_skill(current, current_id)
            and current.get("base_cost") is None
            and current.get("evolves_from") is not None
        ):
            evo_base_id = _parse_positive_int(current.get("evolves_from"))
            if evo_base_id is None:
                continue
            current_id = evo_base_id
            current = skills_map.get(evo_base_id)

        visited: set[int] = set()
        while current is not None and current_id not in visited:
            visited.add(current_id)
            if current_id in costs:
                break
            base_cost = _parse_non_negative_int(current.get("base_cost"))
            if base_cost is not None:
                costs[current_id] = base_cost
            nxt = _upgraded_skill(current_id, current, skills_map)
            if nxt is None:
                break
            current_id, current = nxt

    return sum(costs.values())


def public_data_skill_ids(public_data: dict) -> list[int] | None:
    """Extract learned skill IDs from a build public_data dict, or None when skills are absent."""
    raw_skills = public_data.get("skills")
    if not isinstance(raw_skills, list):
        return None
    ids: list[int] = []
    for item in raw_skills:
        if isinstance(item, (list, tuple)) and item:
            sid = _parse_positive_int(item[0])
        elif isinstance(item, dict):
            sid = _parse_positive_int(item.get("skill_id") or item.get("skillId"))
        else:
            sid = _parse_positive_int(item)
        if sid is not None:
            ids.append(sid)
    return ids


def recompute_public_data_skill_points(public_data: dict, skills_map: dict[int, dict]) -> int | None:
    """Recompute Effective SP from public_data['skills'] when learned skills are present."""
    ids = public_data_skill_ids(public_data)
    if ids is None:
        return None
    return skill_points_cost(ids, skills_map)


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
