"""Private final-only skill/style export. No raw events or owner IDs exported."""
from __future__ import annotations

import collections
from concurrent.futures import ThreadPoolExecutor
import contextlib
import gzip
import json
import multiprocessing
import os
import pathlib
import queue
import signal
import sqlite3
import struct
import sys
import time
import traceback

PKG_DIR = pathlib.Path(__file__).resolve().parent
if str(PKG_DIR) not in sys.path:
    sys.path.insert(0, str(PKG_DIR))

import pipeline as p
from resources import load_skills, resolve_course_distance

EXCLUDED_RUNNER_SKILLS = frozenset((110071, 910071))
FORBIDDEN_REPEAT_SKILLS = frozenset((200361,))

_BIT_COUNT = tuple(i.bit_count() for i in range(256))
_UNPACK_COUNTS = struct.Struct("<9H").unpack_from
_UNPACK_U32 = struct.Struct("<I").unpack_from


def include_runner_in_skill_aggregates(skill_ids):
    return EXCLUDED_RUNNER_SKILLS.isdisjoint(skill_ids)


def family(skill):
    base = skill // 10
    return base - 80000 if 90000 <= base < 100000 else base


def _resolve_workers() -> tuple[int, bool]:
    override = os.environ.get("CM_SKILL_AGGREGATE_WORKERS", "").strip()
    if override:
        workers = int(override)
        if workers < 1:
            raise ValueError(f"CM_SKILL_AGGREGATE_WORKERS must be >= 1, got {override!r}")
        return workers, True
    if hasattr(os, "sched_getaffinity"):
        return max(1, len(os.sched_getaffinity(0))), False
    return max(1, os.cpu_count() or 1), False


def _export_gzip_json(path: pathlib.Path, payload: dict) -> None:
    data = json.dumps(payload, separators=(",", ":")).encode()
    target = path.with_name(f"{path.name}.partial")
    try:
        with gzip.open(target, "wb", compresslevel=9) as handle:
            handle.write(data)
        target.replace(path)
    except BaseException:
        target.unlink(missing_ok=True)
        raise


def _partition_ranges(min_id: int, max_id: int, workers: int) -> list[tuple[int, int]]:
    span = max_id - min_id + 1
    parts = min(workers, span)
    base, rem = divmod(span, parts)
    ranges: list[tuple[int, int]] = []
    cur = min_id
    for i in range(parts):
        size = base + (1 if i < rem else 0)
        hi = cur + size - 1
        ranges.append((cur, hi))
        cur = hi + 1
    return ranges


def _aggregate_range(
    db_uri: str,
    id_start: int,
    id_end: int,
    rosters_fast: dict[int, tuple],
    course_distance: int,
    bucket4_lut: tuple[int, ...],
    n_exact: int,
    n_group: int,
    n_styles: int,
    max_skills: int,
    grouped: bool,
    progress_queue=None,
):
    """Aggregate skill activation metrics for matchups in [id_start, id_end]."""
    exact_stats = [[0] * 8 for _ in range(n_exact)]
    exact_bins = [[0] * 404 for _ in range(n_exact)]
    if grouped:
        group_stats = [[0] * 8 for _ in range(n_group)]
        group_bins = [[0] * 404 for _ in range(n_group)]
        population = [[0, 0] for _ in range(n_styles)]
    else:
        group_stats = []
        group_bins = []
        population = []

    sentinel = course_distance + 1
    exact_cnt = [0] * max_skills
    exact_min = [sentinel] * max_skills
    grp_cnt = [0] * max_skills if grouped else []
    grp_min = [sentinel] * max_skills if grouped else []

    races = 0
    activations = 0
    decoded_activations = 0
    included_runner_observations = 0
    included_individual_wins = 0

    last_reported_races = 0
    last_reported_activations = 0
    started = time.monotonic()

    bit_count = _BIT_COUNT
    unpack_counts = _UNPACK_COUNTS
    unpack_u32 = _UNPACK_U32

    with contextlib.closing(sqlite3.connect(db_uri, uri=True)) as db:
        db.execute("PRAGMA cache_size=-8192")
        cursor = db.execute(
            "SELECT team0,team1,team2,finishing_order,skill_activations "
            "FROM matchups WHERE id>=? AND id<=? ORDER BY id",
            (id_start, id_end),
        )
        for a, b, c, order, blob in cursor:
            if (
                len(order) != 9
                or (
                    (1 << order[0])
                    | (1 << order[1])
                    | (1 << order[2])
                    | (1 << order[3])
                    | (1 << order[4])
                    | (1 << order[5])
                    | (1 << order[6])
                    | (1 << order[7])
                    | (1 << order[8])
                )
                != 0x1FF
            ):
                raise AssertionError("invalid finishing_order permutation")

            if not isinstance(blob, bytes) or len(blob) < 19:
                raise ValueError("expected a version-1 or version-2 skill_activations blob")
            ver = blob[0]
            if ver != 1 and ver != 2:
                raise ValueError("expected a version-1 or version-2 skill_activations blob")

            counts = unpack_counts(blob, 1)
            total = (
                counts[0]
                + counts[1]
                + counts[2]
                + counts[3]
                + counts[4]
                + counts[5]
                + counts[6]
                + counts[7]
                + counts[8]
            )
            flags_start = 19 + ((total * 20 + 7) >> 3)
            if ver == 2:
                sources_start = flags_start + ((total + 7) >> 3)
                forced_count = 0
                for byte in blob[flags_start:sources_start]:
                    forced_count += bit_count[byte]
            else:
                sources_start = flags_start
                forced_count = 0

            if len(blob) != sources_start + 4 * forced_count:
                raise ValueError("skill_activations length does not match its counts")
            if (total & 1) and (blob[flags_start - 1] & 0xF0):
                raise ValueError("nonzero skill_activations padding")
            if ver == 2 and (total & 7) and (blob[sources_start - 1] >> (total & 7)):
                raise ValueError("nonzero forced-activation padding")
            if forced_count:
                for pos in range(sources_start, len(blob), 4):
                    if unpack_u32(blob, pos)[0] == 0:
                        raise ValueError("forced activation requires a nonzero source skill ID")

            winner = order[0]
            winner_team = winner // 3
            team_tuple = rosters_fast[a] + rosters_fast[b] + rosters_fast[c]
            p = 19
            half = 0

            for source in range(9):
                count = counts[source]
                included, n_skills, style_id, skill_key_ids, group_key_ids, skill_to_local_group = team_tuple[source]

                if included:
                    for _ in range(count):
                        if half == 0:
                            idx = blob[p]
                            dist = blob[p + 1] | ((blob[p + 2] & 15) << 8)
                            p += 2
                            half = 1
                        else:
                            idx = (blob[p] >> 4) | ((blob[p + 1] & 15) << 4)
                            dist = (blob[p + 1] >> 4) | (blob[p + 2] << 4)
                            p += 3
                            half = 0

                        if idx >= n_skills or dist > course_distance:
                            raise AssertionError(
                                f"activation out of bounds: idx={idx}/{n_skills}, dist={dist}/{course_distance}"
                            )
                        decoded_activations += 1
                        activations += 1
                        b4 = bucket4_lut[dist]
                        exact_cnt[idx] += 1
                        if dist < exact_min[idx]:
                            exact_min[idx] = dist
                        exact_bins[skill_key_ids[idx]][b4] += 1
                        if grouped:
                            lg = skill_to_local_group[idx]
                            grp_cnt[lg] += 1
                            if dist < grp_min[lg]:
                                grp_min[lg] = dist
                            group_bins[group_key_ids[lg]][b4] += 1
                else:
                    for _ in range(count):
                        if half == 0:
                            idx = blob[p]
                            dist = blob[p + 1] | ((blob[p + 2] & 15) << 8)
                            p += 2
                            half = 1
                        else:
                            idx = (blob[p] >> 4) | ((blob[p + 1] & 15) << 4)
                            dist = (blob[p + 1] >> 4) | (blob[p + 2] << 4)
                            p += 3
                            half = 0

                        if idx >= n_skills or dist > course_distance:
                            raise AssertionError(
                                f"activation out of bounds: idx={idx}/{n_skills}, dist={dist}/{course_distance}"
                            )
                        decoded_activations += 1
                    continue

                own_win = 1 if source == winner else 0
                team_win = 1 if (source // 3) == winner_team else 0
                included_runner_observations += 1
                included_individual_wins += own_win

                if grouped:
                    pop = population[style_id]
                    pop[0] += 1
                    pop[1] += own_win
                    n_groups = len(group_key_ids)
                    for lg in range(n_groups):
                        gk = group_key_ids[lg]
                        gv = group_stats[gk]
                        gv[0] += 1
                        gcnt = grp_cnt[lg]
                        if gcnt:
                            gv[1] += 1
                            gv[2] += gcnt
                            if gcnt >= 2:
                                gv[3] += 1
                            gv[4] += own_win
                            gv[6] += team_win
                            b4 = bucket4_lut[grp_min[lg]]
                            gb = group_bins[gk]
                            gb[b4 + 1] += 1
                            gb[b4 + 2] += own_win
                            gb[b4 + 3] += team_win
                            grp_cnt[lg] = 0
                            grp_min[lg] = sentinel
                        else:
                            gv[5] += own_win
                            gv[7] += team_win

                for idx in range(n_skills):
                    ek = skill_key_ids[idx]
                    ev = exact_stats[ek]
                    ev[0] += 1
                    cnt = exact_cnt[idx]
                    if cnt:
                        ev[1] += 1
                        ev[2] += cnt
                        if cnt >= 2:
                            ev[3] += 1
                        ev[4] += own_win
                        ev[6] += team_win
                        b4 = bucket4_lut[exact_min[idx]]
                        eb = exact_bins[ek]
                        eb[b4 + 1] += 1
                        eb[b4 + 2] += own_win
                        eb[b4 + 3] += team_win
                        exact_cnt[idx] = 0
                        exact_min[idx] = sentinel
                    else:
                        ev[5] += own_win
                        ev[7] += team_win

            races += 1
            if progress_queue is not None:
                if (races & 16383) == 0:
                    dr = races - last_reported_races
                    da = activations - last_reported_activations
                    progress_queue.put(("progress", dr, da))
                    last_reported_races = races
                    last_reported_activations = activations
            elif races % 100000 == 0:
                print(
                    json.dumps(
                        {
                            "aggregated": races,
                            "activations": activations,
                            "elapsedSeconds": round(time.monotonic() - started),
                        }
                    ),
                    flush=True,
                )

    if progress_queue is not None:
        dr = races - last_reported_races
        da = activations - last_reported_activations
        if dr or da:
            progress_queue.put(("progress", dr, da))

    return (
        races,
        activations,
        decoded_activations,
        included_runner_observations,
        included_individual_wins,
        population,
        exact_stats,
        exact_bins,
        group_stats,
        group_bins,
    )


def _worker_main(args: tuple, result_queue) -> None:
    try:
        result = _aggregate_range(*args, progress_queue=result_queue)
        result_queue.put(("done", result))
    except BaseException:
        result_queue.put(("error", traceback.format_exc()))


def _bins_array_to_sparse(arr: list[int]) -> dict[int, list[int]]:
    sparse: dict[int, list[int]] = {}
    for b in range(101):
        off = b * 4
        v0 = arr[off]
        v1 = arr[off + 1]
        v2 = arr[off + 2]
        v3 = arr[off + 3]
        if v0 or v1 or v2 or v3:
            sparse[b - 1] = [v0, v1, v2, v3]
    return sparse


def _merge_worker_results(
    results: list[tuple],
    n_exact: int,
    n_group: int,
    n_styles: int,
    grouped: bool,
):
    races = 0
    activations = 0
    decoded_activations = 0
    included_runner_observations = 0
    included_individual_wins = 0

    exact_stats = [[0] * 8 for _ in range(n_exact)]
    exact_bins = [[0] * 404 for _ in range(n_exact)]
    group_stats = [[0] * 8 for _ in range(n_group)] if grouped else []
    group_bins = [[0] * 404 for _ in range(n_group)] if grouped else []
    population = [[0, 0] for _ in range(n_styles)] if grouped else []

    for (
        w_races,
        w_acts,
        w_decoded,
        w_obs,
        w_wins,
        w_pop,
        w_exact_stats,
        w_exact_bins,
        w_group_stats,
        w_group_bins,
    ) in results:
        races += w_races
        activations += w_acts
        decoded_activations += w_decoded
        included_runner_observations += w_obs
        included_individual_wins += w_wins

        for k in range(n_exact):
            dst_s = exact_stats[k]
            src_s = w_exact_stats[k]
            for j in range(8):
                dst_s[j] += src_s[j]
            dst_b = exact_bins[k]
            src_b = w_exact_bins[k]
            for j in range(404):
                if src_b[j]:
                    dst_b[j] += src_b[j]

        if grouped:
            for s in range(n_styles):
                population[s][0] += w_pop[s][0]
                population[s][1] += w_pop[s][1]
            for k in range(n_group):
                dst_s = group_stats[k]
                src_s = w_group_stats[k]
                for j in range(8):
                    dst_s[j] += src_s[j]
                dst_b = group_bins[k]
                src_b = w_group_bins[k]
                for j in range(404):
                    if src_b[j]:
                        dst_b[j] += src_b[j]

    return (
        races,
        activations,
        decoded_activations,
        included_runner_observations,
        included_individual_wins,
        population,
        exact_stats,
        exact_bins,
        group_stats,
        group_bins,
    )


def _run_parallel(
    db_uri: str,
    ranges: list[tuple[int, int]],
    rosters_fast: dict[int, tuple],
    course_distance: int,
    bucket4_lut: tuple[int, ...],
    n_exact: int,
    n_group: int,
    n_styles: int,
    max_skills: int,
    grouped: bool,
):
    mp_ctx = multiprocessing.get_context("fork" if hasattr(os, "fork") else "spawn")
    msg_queue = mp_ctx.Queue()
    procs = []
    for lo, hi in ranges:
        worker_args = (
            db_uri,
            lo,
            hi,
            rosters_fast,
            course_distance,
            bucket4_lut,
            n_exact,
            n_group,
            n_styles,
            max_skills,
            grouped,
        )
        proc = mp_ctx.Process(target=_worker_main, args=(worker_args, msg_queue))
        proc.start()
        procs.append(proc)

    started = time.monotonic()
    total_races = 0
    total_acts = 0
    next_log_at = 100000
    done_results = []

    try:
        while len(done_results) < len(procs):
            try:
                msg = msg_queue.get(timeout=5.0)
            except queue.Empty:
                dead = [p_item for p_item in procs if not p_item.is_alive() and p_item.exitcode not in (0, None)]
                if dead:
                    raise RuntimeError(f"Skill aggregation worker exited abnormally with code {dead[0].exitcode}")
                continue

            kind = msg[0]
            if kind == "progress":
                total_races += msg[1]
                total_acts += msg[2]
                while total_races >= next_log_at:
                    print(
                        json.dumps(
                            {
                                "aggregated": total_races,
                                "activations": total_acts,
                                "elapsedSeconds": round(time.monotonic() - started),
                            }
                        ),
                        flush=True,
                    )
                    next_log_at += 100000
            elif kind == "done":
                done_results.append(msg[1])
            elif kind == "error":
                raise RuntimeError(f"Skill aggregation worker failed:\n{msg[1]}")
    except BaseException:
        for proc in procs:
            if proc.is_alive():
                proc.terminate()
        raise
    finally:
        for proc in procs:
            proc.join()

    return _merge_worker_results(done_results, n_exact, n_group, n_styles, grouped)


def main() -> None:
    def _handle_term(signum, _frame):
        raise SystemExit(128 + signum)

    sigterm = getattr(signal, "SIGTERM", None)
    if sigterm is not None:
        signal.signal(sigterm, _handle_term)

    root = p.safe_workspace(
        pathlib.Path(os.environ.get("BACKFILL_ROOT", p.STATE_ROOT / "runs" / "backfill-cm16-post-20260918"))
    )
    daily = os.environ.get("SIMDATA_DAILY_SKILLS") == "1"
    state = p.read(root / "state.private.json") if (root / "state.private.json").exists() else {}
    if not daily:
        assert state["phase"] == "backfill-results-ready"

    result_root = pathlib.Path(os.environ.get("SIMDATA_SKILL_RESULT_ROOT", root / "full"))
    result_manifest = p.read(result_root / "manifest.json")
    catalog_manifest = (
        p.read(root / "catalog-manifest.private.json") if (root / "catalog-manifest.private.json").exists() else {}
    )
    cm_id = os.environ.get("SIMDATA_CM_ID", catalog_manifest.get("cmId", "cm20"))
    setup = result_manifest.get("setup", catalog_manifest.get("setup"))
    assert setup
    course_distance = resolve_course_distance(
        course_id=result_manifest.get("courseId"), race_instance_id=setup["race_instance_id"]
    )
    limit = int(os.environ.get("CM16_SKILL_PREVIEW_LIMIT", "0"))
    assert limit in (0, 100000)
    grouped = os.environ.get("CM16_SKILL_GROUPED", "1") == "1"
    destination = pathlib.Path(
        os.environ.get(
            "SIMDATA_SKILL_OUTPUT",
            root
            / (
                ("skill-preview-grouped-sample" if limit else "skill-preview-grouped")
                if grouped
                else ("skill-preview-sample" if limit else "skill-preview")
            ),
        )
    )
    destination.mkdir(parents=True, exist_ok=True)
    race_tag = f"{result_manifest['races'] // 1_000_000}m" if result_manifest["races"] >= 1_000_000 and result_manifest["races"] % 1_000_000 == 0 else str(result_manifest["races"])
    snapshot = (
        os.environ.get(
            "BACKFILL_SNAPSHOT_ID",
            f"{cm_id}-{root.name.rsplit('-', 1)[-1]}-grouped-" + ("100k" if limit else race_tag),
        )
        if grouped
        else f"{cm_id}-private"
    )

    skill_data = load_skills() if grouped else {}
    db_uri = (result_root / "result.sqlite").as_uri() + "?mode=ro"

    owner_bits: dict[tuple[int, str], int] = {}
    group_owners: dict[tuple[int, str], int] = {}
    variants: dict[int, set[int]] = collections.defaultdict(set)

    exact_keys: list[tuple[int, str]] = []
    exact_key_to_id: dict[tuple[int, str], int] = {}
    group_keys: list[tuple[int, str]] = []
    group_key_to_id: dict[tuple[int, str], int] = {}
    style_to_id: dict[str, int] = {}
    id_to_style: list[str] = []

    rosters_fast: dict[int, tuple] = {}
    max_skills = 0

    with contextlib.closing(sqlite3.connect(db_uri, uri=True)) as db:
        db.execute("PRAGMA cache_size=-8192")
        owner_values = sorted({owner for (owner,) in db.execute("SELECT DISTINCT owner_index FROM teams")})
        owners = {owner: idx for idx, owner in enumerate(owner_values)}

        for team_id, owner, raw in db.execute("SELECT id,owner_index,runners_json FROM teams"):
            roster_entries = []
            bit = 1 << owners[owner]
            for runner in json.loads(raw):
                style = runner["running_style"]
                if style == "Nige" and any(s["skill_id"] == 202051 for s in runner["skills"]):
                    style = "Oonige"
                ids = tuple(s["skill_id"] for s in runner["skills"])
                assert len(ids) == len(set(ids))
                if len(ids) > max_skills:
                    max_skills = len(ids)
                included = include_runner_in_skill_aggregates(ids)
                if not included:
                    roster_entries.append((False, len(ids), -1, (), (), ()))
                    continue

                if style not in style_to_id:
                    style_to_id[style] = len(id_to_style)
                    id_to_style.append(style)
                style_id = style_to_id[style]

                skill_key_ids = []
                local_group_by_gid: dict[int, int] = {}
                runner_group_key_ids: list[int] = []
                skill_to_local_group: list[int] = []

                for skill in ids:
                    ek = (skill, style)
                    owner_bits[ek] = owner_bits.get(ek, 0) | bit
                    ek_id = exact_key_to_id.get(ek)
                    if ek_id is None:
                        ek_id = len(exact_keys)
                        exact_key_to_id[ek] = ek_id
                        exact_keys.append(ek)
                    skill_key_ids.append(ek_id)

                    if grouped:
                        variants[family(skill)].add(skill)
                        grp = family(skill)
                        gk = (grp, style)
                        group_owners[gk] = group_owners.get(gk, 0) | bit
                        gk_id = group_key_to_id.get(gk)
                        if gk_id is None:
                            gk_id = len(group_keys)
                            group_key_to_id[gk] = gk_id
                            group_keys.append(gk)
                        lg = local_group_by_gid.get(gk_id)
                        if lg is None:
                            lg = len(runner_group_key_ids)
                            local_group_by_gid[gk_id] = lg
                            runner_group_key_ids.append(gk_id)
                        skill_to_local_group.append(lg)

                roster_entries.append(
                    (
                        True,
                        len(ids),
                        style_id,
                        tuple(skill_key_ids),
                        tuple(runner_group_key_ids),
                        tuple(skill_to_local_group),
                    )
                )
            rosters_fast[team_id] = tuple(roster_entries)

        expected_teams = result_manifest.get("selectedTeams", result_manifest.get("teams", len(rosters_fast)))
        assert len(rosters_fast) == expected_teams

        if limit:
            min_id, max_id, row_count = db.execute(
                "SELECT MIN(id), MAX(id), COUNT(*) FROM (SELECT id FROM matchups ORDER BY id LIMIT ?)",
                (limit,),
            ).fetchone()
        else:
            min_id, max_id, row_count = db.execute("SELECT MIN(id), MAX(id), COUNT(*) FROM matchups").fetchone()

    bucket4_lut = tuple([0] + [(min(99, d * 100 // course_distance) + 1) * 4 for d in range(1, course_distance + 1)])
    n_exact = len(exact_keys)
    n_group = len(group_keys)
    n_styles = len(id_to_style)
    configured_workers, explicit_workers = _resolve_workers()

    if row_count == 0 or min_id is None or max_id is None:
        (
            races,
            activations,
            decoded_activations,
            included_runner_observations,
            included_individual_wins,
            pop_arr,
            exact_stats_arr,
            exact_bins_arr,
            group_stats_arr,
            group_bins_arr,
        ) = (
            0,
            0,
            0,
            0,
            0,
            [[0, 0] for _ in range(n_styles)] if grouped else [],
            [[0] * 8 for _ in range(n_exact)],
            [[0] * 404 for _ in range(n_exact)],
            [[0] * 8 for _ in range(n_group)] if grouped else [],
            [[0] * 404 for _ in range(n_group)] if grouped else [],
        )
    else:
        if explicit_workers:
            workers = min(configured_workers, max(1, row_count))
        elif configured_workers == 1 or row_count < 20000:
            workers = 1
        else:
            workers = min(configured_workers, max(1, row_count // 10000))
        if workers == 1:
            (
                races,
                activations,
                decoded_activations,
                included_runner_observations,
                included_individual_wins,
                pop_arr,
                exact_stats_arr,
                exact_bins_arr,
                group_stats_arr,
                group_bins_arr,
            ) = _aggregate_range(
                db_uri,
                min_id,
                max_id,
                rosters_fast,
                course_distance,
                bucket4_lut,
                n_exact,
                n_group,
                n_styles,
                max_skills,
                grouped,
                progress_queue=None,
            )
        else:
            ranges = _partition_ranges(min_id, max_id, workers)
            (
                races,
                activations,
                decoded_activations,
                included_runner_observations,
                included_individual_wins,
                pop_arr,
                exact_stats_arr,
                exact_bins_arr,
                group_stats_arr,
                group_bins_arr,
            ) = _run_parallel(
                db_uri,
                ranges,
                rosters_fast,
                course_distance,
                bucket4_lut,
                n_exact,
                n_group,
                n_styles,
                max_skills,
                grouped,
            )

    configured_budget = (os.environ.get("CM_FULL_BUDGET") or os.environ.get("CM20_FULL_BUDGET") or "").strip()
    if configured_budget:
        expected_races = int(configured_budget)
        assert expected_races > 0 and result_manifest["races"] == expected_races
    elif os.environ.get("CM20_ALLOW_SMALL_TEST") == "1":
        expected_races = result_manifest["races"]
    else:
        expected_races = result_manifest["races"]
        assert isinstance(expected_races, int) and expected_races >= 1_000_000
    assert races == (limit or expected_races)
    if not limit and (result_root / "skill-validation.json").exists():
        assert decoded_activations == p.read(result_root / "skill-validation.json")["activations"]

    exact_stats = {exact_keys[k]: exact_stats_arr[k] for k in range(n_exact)}
    exact_bins = {exact_keys[k]: _bins_array_to_sparse(exact_bins_arr[k]) for k in range(n_exact)}

    if grouped:
        population = {id_to_style[s]: pop_arr[s] for s in range(n_styles) if pop_arr[s][0] > 0}
        group_stats = {group_keys[k]: group_stats_arr[k] for k in range(n_group)}
        group_bins = {group_keys[k]: _bins_array_to_sparse(group_bins_arr[k]) for k in range(n_group)}

        assert sum(v[0] for v in population.values()) == included_runner_observations
        assert sum(v[1] for v in population.values()) == included_individual_wins
        assert sum(v[2] for v in group_stats.values()) == activations
        for (_group, style), v in group_stats.items():
            assert v[1] <= v[0] <= population[style][0]
            assert 0 <= v[4] <= v[1] and v[4] <= population[style][1]
    else:
        population = {}
        group_stats = {}
        group_bins = {}

    for (skill, style), values in exact_stats.items():
        if skill in FORBIDDEN_REPEAT_SKILLS:
            assert values[3] == 0, f"{skill} repeated for {style} after forced-proc runners were excluded"

    representatives = (
        {
            group: max(ids, key=lambda s: (not 900000 <= s < 1000000, skill_data.get(s, {}).get("rarity", 0), s))
            for group, ids in variants.items()
        }
        if grouped
        else {}
    )
    if grouped:
        stats = {(representatives[g], style): v for (g, style), v in group_stats.items()}
        bins = {(representatives[g], style): v for (g, style), v in group_bins.items()}
        owner_bits = {(representatives[g], style): v for (g, style), v in group_owners.items()}
    else:
        stats = exact_stats
        bins = exact_bins

    rows = []
    all_bits: dict[int, int] = collections.defaultdict(int)
    for (skill, style), values in sorted(stats.items()):
        assert values[1] <= values[0] and values[3] <= values[1]
        assert sum(v[0] for v in bins[(skill, style)].values()) == values[2]
        assert sum(v[1] for v in bins[(skill, style)].values()) == values[1]
        rows.append([skill, style, owner_bits[(skill, style)].bit_count(), *values])
        all_bits[skill] |= owner_bits[(skill, style)]

    _export_gzip_json(
        destination / "overview.json.gz",
        {
            "schemaVersion": 2 if grouped else 1,
            "snapshotId": snapshot,
            "cmId": cm_id,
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
            **(
                {
                    "populationByStyle": dict(population),
                    "variants": {str(representatives[g]): sorted(ids) for g, ids in variants.items()},
                }
                if grouped
                else {}
            ),
        },
    )

    stats_by_skill: dict[int, list[str]] = collections.defaultdict(list)
    for s, style in stats:
        stats_by_skill[s].append(style)

    exact_by_skill: dict[int, list[str]] = collections.defaultdict(list)
    for s, style in exact_stats:
        exact_by_skill[s].append(style)

    details = destination / "details"
    details.mkdir(exist_ok=True)
    detail_tasks = []
    for skill in sorted(all_bits):
        payload = {
            "schemaVersion": 2 if grouped else 1,
            "snapshotId": snapshot,
            "skillId": skill,
            "bucketCount": 100,
            "courseDistance": course_distance,
            "columns": ["bucket", "procs", "firstEntries", "firstIndividualWins", "firstTeamWins"],
            "styles": {
                style: [[i, *v] for i, v in sorted(bins[(skill, style)].items())] for style in stats_by_skill[skill]
            },
        }
        if grouped:
            ids = variants[family(skill)]
            payload["variants"] = {
                str(v): {
                    "rows": [[v, style, 0, *exact_stats[(v, style)]] for style in exact_by_skill[v]],
                    "styles": {
                        style: [[i, *counts] for i, counts in sorted(exact_bins[(v, style)].items())]
                        for style in exact_by_skill[v]
                    },
                }
                for v in sorted(ids)
            }
        detail_tasks.append((details / f"{skill}.json.gz", payload))

    export_threads = min(configured_workers, 8)
    if export_threads > 1 and len(detail_tasks) > 1:
        with ThreadPoolExecutor(max_workers=export_threads) as pool:
            list(pool.map(lambda item: _export_gzip_json(*item), detail_tasks))
    else:
        for item in detail_tasks:
            _export_gzip_json(*item)

    status = p.read(result_root / "remote-status.json")
    p.write(
        destination / "ready.private.json",
        {
            "snapshotId": snapshot,
            "races": races,
            "sample": bool(limit),
            "grouped": grouped,
            "teams": len(rosters_fast),
            "activations": activations,
            "decodedActivations": decoded_activations,
            "includedRunnerObservations": included_runner_observations,
            "excludedRunnerObservations": 9 * races - included_runner_observations,
            "excludedRunnerSkills": sorted(EXCLUDED_RUNNER_SKILLS),
            "skills": len(all_bits),
            "overviewBytes": (destination / "overview.json.gz").stat().st_size,
            "detailBytes": sum(f.stat().st_size for f in details.glob("*.gz")),
            "engine": state.get("engine", p.identity(status)),
            "private": True,
        },
    )
    print(json.dumps(p.read(destination / "ready.private.json")), flush=True)


if __name__ == "__main__":
    main()
