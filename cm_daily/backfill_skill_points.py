"""Recompute and backfill Effective SP (`public_data.skillPoints`) in PostgreSQL without re-simulating.

Updates:
1. `cm_analytics.simulation_builds.public_data->>'skillPoints'` (queried by umamoe-simdata-api
   and returned by /teams and /api/v4/cm/teams).
2. `cm_analytics.cm_known_teams.builds_data` and `cm_analytics.cm_benched_teams.builds_data`
   so historical and benched teams carried into future daily snapshots start with accurate SP.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import pathlib
import secrets
import sys
from psycopg2.extras import Json, execute_values

PKG_ROOT = pathlib.Path(__file__).resolve().parent
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

import pipeline as p
from resources import fetch_and_freeze, load_skills, recompute_public_data_skill_points

ALLOWED_TEAM_BUILD_TABLES = frozenset(("cm_known_teams", "cm_benched_teams"))
BACKFILL_SP_LOCK_KEY = (800099, 811)


def _exact_int(value) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def rewrite_builds_data(builds_data, skills_map: dict[int, dict]) -> tuple[list | None, int]:
    """Return (updated_builds_data, changed_build_count) or (None, 0) when unchanged."""
    if not isinstance(builds_data, list):
        return None, 0

    changed = 0
    updated: list = []
    for entry in builds_data:
        if not isinstance(entry, dict) or not isinstance(entry.get("publicData"), dict):
            updated.append(entry)
            continue

        public_data = entry["publicData"]
        new_sp = recompute_public_data_skill_points(public_data, skills_map)
        if new_sp is None or _exact_int(public_data.get("skillPoints")) == new_sp:
            updated.append(entry)
            continue

        new_public = dict(public_data)
        new_public["skillPoints"] = new_sp
        new_entry = dict(entry)
        new_entry["publicData"] = new_public
        updated.append(new_entry)
        changed += 1

    if changed == 0:
        return None, 0
    return updated, changed


def _flush_simulation_build_updates(cursor, pending: list[tuple[str, str, int]]) -> int:
    if not pending:
        return 0
    execute_values(
        cursor,
        """
        UPDATE cm_analytics.simulation_builds AS b
        SET public_data = jsonb_set(b.public_data, '{skillPoints}', to_jsonb(v.skill_points::int), true)
        FROM (VALUES %s) AS v(snapshot_id, build_id, skill_points)
        WHERE b.snapshot_id = v.snapshot_id
          AND b.build_id = v.build_id
        """,
        pending,
        page_size=len(pending),
    )
    return len(pending)


def backfill_simulation_builds(
    db,
    skills_map: dict[int, dict],
    *,
    only_snapshots: set[str] | None = None,
    batch_size: int = 500,
    dry_run: bool = False,
) -> dict:
    """Recompute public_data.skillPoints across cm_analytics.simulation_builds one snapshot at a time."""
    with db:
        with db.cursor() as cur:
            if only_snapshots:
                cur.execute(
                    """
                    SELECT DISTINCT snapshot_id
                    FROM cm_analytics.simulation_builds
                    WHERE snapshot_id = ANY(%s)
                    ORDER BY snapshot_id
                    """,
                    (sorted(only_snapshots),),
                )
            else:
                cur.execute(
                    """
                    SELECT DISTINCT snapshot_id
                    FROM cm_analytics.simulation_builds
                    ORDER BY snapshot_id
                    """
                )
            snapshot_ids = [row[0] for row in cur.fetchall()]

    scanned = 0
    changed = 0
    skipped_no_skills = 0
    per_snapshot: dict[str, dict[str, int]] = {}

    for sid in snapshot_ids:
        snap_scanned = 0
        snap_changed = 0
        snap_skipped = 0
        pending: list[tuple[str, str, int]] = []

        with db:
            with db.cursor() as write_cur:
                write_cur.execute("SET LOCAL statement_timeout = '5min'")
                with db.cursor(name=f"cm_sp_builds_{secrets.token_hex(4)}") as stream:
                    stream.itersize = batch_size
                    stream.execute(
                        """
                        SELECT build_id, public_data->'skills', public_data->'skillPoints'
                        FROM cm_analytics.simulation_builds
                        WHERE snapshot_id = %s
                        """,
                        (sid,),
                    )
                    while rows := stream.fetchmany(batch_size):
                        for build_id, raw_skills, raw_old_sp in rows:
                            snap_scanned += 1
                            new_sp = recompute_public_data_skill_points({"skills": raw_skills}, skills_map)
                            if new_sp is None:
                                snap_skipped += 1
                                continue
                            if _exact_int(raw_old_sp) == new_sp:
                                continue
                            snap_changed += 1
                            if not dry_run:
                                pending.append((sid, build_id, new_sp))
                                if len(pending) >= batch_size:
                                    _flush_simulation_build_updates(write_cur, pending)
                                    pending.clear()
                if pending and not dry_run:
                    _flush_simulation_build_updates(write_cur, pending)
                    pending.clear()

        scanned += snap_scanned
        changed += snap_changed
        skipped_no_skills += snap_skipped
        per_snapshot[sid] = {
            "scanned": snap_scanned,
            "changed": snap_changed,
            "skippedNoSkills": snap_skipped,
        }

    return {
        "snapshots": len(snapshot_ids),
        "scanned": scanned,
        "changed": changed,
        "skippedNoSkills": skipped_no_skills,
        "perSnapshot": per_snapshot,
    }


def _flush_team_builds_updates(cursor, table_name: str, pending: list[tuple[str, str, str, Json]]) -> int:
    if not pending:
        return 0
    if table_name not in ALLOWED_TEAM_BUILD_TABLES:
        raise ValueError(f"Unsupported table name: {table_name!r}")
    execute_values(
        cursor,
        f"""
        UPDATE cm_analytics.{table_name} AS t
        SET builds_data = v.builds_data::jsonb, updated_at = now()
        FROM (VALUES %s) AS v(campaign_id, viewer_id, signature, builds_data)
        WHERE t.campaign_id = v.campaign_id
          AND t.viewer_id = v.viewer_id
          AND t.signature = v.signature
        """,
        pending,
        page_size=len(pending),
    )
    return len(pending)


def backfill_team_builds_table(
    db,
    table_name: str,
    skills_map: dict[int, dict],
    *,
    batch_size: int = 200,
    dry_run: bool = False,
) -> dict:
    """Recompute publicData.skillPoints inside builds_data JSONB arrays for known or benched teams."""
    if table_name not in ALLOWED_TEAM_BUILD_TABLES:
        raise ValueError(f"Unsupported table name: {table_name!r}")

    scanned_rows = 0
    changed_rows = 0
    changed_builds = 0
    pending: list[tuple[str, str, str, Json]] = []

    with db:
        with db.cursor() as write_cur:
            write_cur.execute("SET LOCAL statement_timeout = '5min'")
            with db.cursor(name=f"cm_sp_{table_name}_{secrets.token_hex(4)}") as stream:
                stream.itersize = batch_size
                stream.execute(
                    f"""
                    SELECT campaign_id, viewer_id, signature, builds_data
                    FROM cm_analytics.{table_name}
                    """
                )
                while rows := stream.fetchmany(batch_size):
                    for campaign_id, viewer_id, signature, builds_data in rows:
                        scanned_rows += 1
                        updated, delta = rewrite_builds_data(builds_data, skills_map)
                        if updated is None:
                            continue
                        changed_rows += 1
                        changed_builds += delta
                        if not dry_run:
                            pending.append((campaign_id, viewer_id, signature, Json(updated)))
                            if len(pending) >= batch_size:
                                _flush_team_builds_updates(write_cur, table_name, pending)
                                pending.clear()
            if pending and not dry_run:
                _flush_team_builds_updates(write_cur, table_name, pending)
                pending.clear()

    return {
        "scannedRows": scanned_rows,
        "changedRows": changed_rows,
        "changedBuilds": changed_builds,
    }


def load_skills_for_backfill(resources_dir: str | pathlib.Path | None = None) -> tuple[dict[int, dict], str]:
    explicit = resources_dir or os.environ.get("CM_RESOURCES_DIR") or os.environ.get("SIMDATA_RESOURCES_DIR")
    if explicit:
        resolved = str(pathlib.Path(explicit).resolve())
        return load_skills(resolved), resolved
    frozen = fetch_and_freeze()
    bundle_dir = frozen["bundleDir"]
    return load_skills(bundle_dir), bundle_dir


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Backfill Effective SP (skillPoints) across cm_analytics build tables"
    )
    parser.add_argument(
        "--resources-dir",
        default="",
        help="Optional local resource bundle directory (fetches latest from resource service when omitted)",
    )
    parser.add_argument(
        "--snapshots",
        default=os.environ.get("CM_BACKFILL_SNAPSHOTS", ""),
        help="Optional comma-separated snapshot IDs for simulation_builds",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Batch size for streaming and SQL updates",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute changed counts without writing to PostgreSQL",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    if args.batch_size <= 0:
        raise ValueError(f"batch-size must be positive, got {args.batch_size}")

    only_snapshots = {s.strip() for s in args.snapshots.split(",") if s.strip()} or None
    skills_map, bundle_dir = load_skills_for_backfill(args.resources_dir or None)

    with contextlib.closing(p.connect()) as db:
        db.autocommit = True
        with db.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s, %s)", BACKFILL_SP_LOCK_KEY)
            if not cur.fetchone()[0]:
                raise RuntimeError("Another skillPoints backfill job is already running")
        db.autocommit = False

        builds_summary = backfill_simulation_builds(
            db,
            skills_map,
            only_snapshots=only_snapshots,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )
        known_summary = backfill_team_builds_table(
            db,
            "cm_known_teams",
            skills_map,
            batch_size=min(args.batch_size, 200),
            dry_run=args.dry_run,
        )
        benched_summary = backfill_team_builds_table(
            db,
            "cm_benched_teams",
            skills_map,
            batch_size=min(args.batch_size, 200),
            dry_run=args.dry_run,
        )

    print(
        json.dumps(
            {
                "skillPointsBackfillComplete": True,
                "dryRun": args.dry_run,
                "resourcesDir": bundle_dir,
                "simulationBuilds": builds_summary,
                "cmKnownTeams": known_summary,
                "cmBenchedTeams": benched_summary,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
