"""Populate private cm_analytics.cm_snapshot_owners without re-simulating snapshots.

Populates (snapshot_id, viewer_id, owner_key) from two verified sources:
1. Existing Postgres daily state (`cm_known_teams` and `cm_daily_priors`) for live-run CMs.
2. Historical `*-teams-and-builds.jsonl.gz` exports (CM16-22), replaying backfill_catalogue's
   deterministic active-team ordering and cryptographically cross-checking every team_id
   against live `cm_analytics.simulation_teams` before writing any mapping.
"""
from __future__ import annotations

import argparse
import contextlib
import gzip
import hashlib
import json
import os
import pathlib
import sys
from psycopg2.extras import execute_values

PKG_ROOT = pathlib.Path(__file__).resolve().parent
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

import backfill_catalogue as bc
import pipeline as p


def _normalize_viewer_id(value) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return str(value) if value > 0 else None
    if isinstance(value, str):
        cleaned = value.strip()
        if cleaned.isdigit() and int(cleaned) > 0:
            return cleaned
    return None


def _extract_viewer_ids(record: dict) -> list[str]:
    found: list[str] = []
    for key in ("viewer_id", "viewerId"):
        vid = _normalize_viewer_id(record.get(key))
        if vid is not None:
            found.append(vid)
    for key in ("viewer_ids", "viewerIds"):
        values = record.get(key)
        if isinstance(values, list):
            for item in values:
                vid = _normalize_viewer_id(item)
                if vid is not None:
                    found.append(vid)
    return found


def _extract_owner_key(record: dict) -> str | None:
    for key in ("owner_key", "ownerKey", "id"):
        value = record.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def parse_export_owner_data(jsonl_gz_path: pathlib.Path) -> dict:
    """Stream one *-teams-and-builds.jsonl.gz export and collect owner/team identities."""
    snapshot_id: str | None = None
    viewer_ids_by_owner: dict[str, set[str]] = {}
    active_teams: list[tuple[str, str]] = []
    historical_teams: list[tuple[str, str]] = []

    with gzip.open(jsonl_gz_path, "rt", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            kind = rec.get("type")
            data = rec.get("data")
            if not isinstance(data, dict):
                continue

            if kind == "snapshot":
                sid = data.get("snapshot_id")
                if isinstance(sid, str) and sid.strip():
                    snapshot_id = sid.strip()
            elif kind == "owner":
                orig_owner = _extract_owner_key(data)
                if orig_owner:
                    for vid in _extract_viewer_ids(data):
                        viewer_ids_by_owner.setdefault(orig_owner, set()).add(vid)
            elif kind == "team":
                orig_owner = _extract_owner_key(data)
                orig_team_id = data.get("team_id")
                if orig_owner:
                    for vid in _extract_viewer_ids(data):
                        viewer_ids_by_owner.setdefault(orig_owner, set()).add(vid)
                if orig_owner and isinstance(orig_team_id, str) and orig_team_id:
                    if bool(data.get("is_historical")):
                        historical_teams.append((orig_owner, orig_team_id))
                    else:
                        active_teams.append((orig_owner, orig_team_id))

    if not snapshot_id:
        raise ValueError(f"Missing snapshot record in {jsonl_gz_path}")

    return {
        "snapshot_id": snapshot_id,
        "viewer_ids_by_owner": viewer_ids_by_owner,
        "active_teams": active_teams,
        "historical_teams": historical_teams,
    }


def resolve_verified_owner_rows(
    export_data: dict,
    db_owner_by_team: dict[str, str],
) -> tuple[list[tuple[str, str, str]], dict]:
    """Match export owners to live simulation_teams owner_keys via verified team_id hashes."""
    sid = export_data["snapshot_id"]
    viewer_ids_by_owner: dict[str, set[str]] = export_data["viewer_ids_by_owner"]
    # Match SQLite `ORDER BY owner_key, team_id` (lexicographical) used by backfill_catalogue.py.
    active_teams = sorted(export_data["active_teams"], key=lambda pair: (pair[0], pair[1]))
    historical_teams: list[tuple[str, str]] = export_data["historical_teams"]

    live_owners_by_orig: dict[str, set[str]] = {}
    matched_active = 0
    matched_historical = 0

    for active_idx, (orig_owner, orig_team_id) in enumerate(active_teams):
        resim_team_id = hashlib.sha256(f"{sid}:{active_idx}:{orig_team_id}".encode()).hexdigest()
        live_owner = db_owner_by_team.get(resim_team_id) or db_owner_by_team.get(orig_team_id)
        if live_owner is not None:
            live_owners_by_orig.setdefault(orig_owner, set()).add(live_owner)
            matched_active += 1

    for orig_owner, orig_team_id in historical_teams:
        live_owner = db_owner_by_team.get(orig_team_id)
        if live_owner is not None:
            live_owners_by_orig.setdefault(orig_owner, set()).add(live_owner)
            matched_historical += 1

    rows: list[tuple[str, str, str]] = []
    owner_key_conflicts = 0
    viewer_id_conflicts = 0
    unmatched_owners = 0

    for orig_owner in sorted(viewer_ids_by_owner, key=bc.owner_sort_key):
        vids = viewer_ids_by_owner[orig_owner]
        if len(vids) != 1:
            viewer_id_conflicts += 1
            continue
        live_owners = live_owners_by_orig.get(orig_owner)
        if not live_owners:
            unmatched_owners += 1
            continue
        if len(live_owners) != 1:
            owner_key_conflicts += 1
            continue
        viewer_id = next(iter(vids))
        live_owner = next(iter(live_owners))
        rows.append((sid, viewer_id, live_owner))

    stats = {
        "snapshotId": sid,
        "ownersWithViewerId": len(viewer_ids_by_owner),
        "activeTeamsInExport": len(active_teams),
        "matchedActiveTeams": matched_active,
        "historicalTeamsInExport": len(historical_teams),
        "matchedHistoricalTeams": matched_historical,
        "verifiedOwners": len(rows),
        "unmatchedOwners": unmatched_owners,
        "ownerKeyConflicts": owner_key_conflicts,
        "viewerIdConflicts": viewer_id_conflicts,
    }
    return rows, stats


def backfill_from_postgres_tables(db) -> dict:
    """Seed cm_snapshot_owners from existing cm_known_teams and cm_daily_priors rows."""
    with db:
        with db.cursor() as cur:
            cur.execute(
                """
                INSERT INTO cm_analytics.cm_snapshot_owners (snapshot_id, viewer_id, owner_key)
                SELECT DISTINCT t.snapshot_id, k.viewer_id, t.owner_key
                FROM cm_analytics.cm_known_teams k
                JOIN cm_analytics.simulation_snapshots s
                  ON COALESCE(NULLIF(s.public_metadata->>'cmId', ''), split_part(s.snapshot_id, '-', 1)) = k.campaign_id
                JOIN cm_analytics.simulation_teams t
                  ON t.snapshot_id = s.snapshot_id
                 AND t.team_id = k.team_data->>'teamId'
                WHERE (k.team_data->>'teamId') IS NOT NULL
                  AND NULLIF(k.viewer_id, '') IS NOT NULL
                ON CONFLICT DO NOTHING
                """
            )
            from_known = max(cur.rowcount, 0)
            cur.execute(
                """
                INSERT INTO cm_analytics.cm_snapshot_owners (snapshot_id, viewer_id, owner_key)
                SELECT DISTINCT p.snapshot_id, owner_elem->>'viewerId', t.owner_key
                FROM cm_analytics.cm_daily_priors p
                CROSS JOIN LATERAL jsonb_array_elements(COALESCE(p.priors->'owners', '[]'::jsonb)) AS owner_elem
                CROSS JOIN LATERAL jsonb_array_elements(COALESCE(owner_elem->'publicationEvidence', '[]'::jsonb)) AS ev_elem
                JOIN cm_analytics.simulation_teams t
                  ON t.snapshot_id = p.snapshot_id
                 AND t.team_id = ev_elem->>'teamId'
                WHERE ev_elem ? 'teamId'
                  AND NULLIF(owner_elem->>'viewerId', '') IS NOT NULL
                ON CONFLICT DO NOTHING
                """
            )
            from_priors = max(cur.rowcount, 0)
    return {"insertedFromKnownTeams": from_known, "insertedFromDailyPriors": from_priors}


def backfill_export_file(db, jsonl_gz_path: pathlib.Path, *, dry_run: bool = False) -> dict:
    export_data = parse_export_owner_data(jsonl_gz_path)
    sid = export_data["snapshot_id"]

    with db.cursor() as cur:
        cur.execute(
            "SELECT team_id, owner_key FROM cm_analytics.simulation_teams WHERE snapshot_id = %s",
            (sid,),
        )
        db_owner_by_team = {row[0]: row[1] for row in cur.fetchall()}

    if not db_owner_by_team:
        return {"snapshotId": sid, "skipped": "snapshot_not_in_db", "inserted": 0}

    rows, stats = resolve_verified_owner_rows(export_data, db_owner_by_team)
    inserted = 0
    if rows and not dry_run:
        with db:
            with db.cursor() as cur:
                for start in range(0, len(rows), 1000):
                    batch = rows[start : start + 1000]
                    execute_values(
                        cur,
                        """
                        INSERT INTO cm_analytics.cm_snapshot_owners (snapshot_id, viewer_id, owner_key)
                        VALUES %s
                        ON CONFLICT DO NOTHING
                        """,
                        batch,
                        page_size=1000,
                    )
                    inserted += max(cur.rowcount, 0)
    stats["inserted"] = inserted
    stats["dryRun"] = dry_run
    return stats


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
    parser = argparse.ArgumentParser(
        description="Backfill cm_analytics.cm_snapshot_owners from Postgres priors and CM16-22 exports"
    )
    parser.add_argument("--input-dir", default=default_dir, help="Directory containing *-teams-and-builds.jsonl.gz files")
    parser.add_argument("--snapshots", default=os.environ.get("CM_BACKFILL_SNAPSHOTS", ""), help="Optional comma-separated snapshot IDs")
    parser.add_argument("--dry-run", action="store_true", help="Verify mappings without writing to Postgres")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    only = {s.strip() for s in args.snapshots.split(",") if s.strip()} or None
    input_dir = pathlib.Path(args.input_dir)

    with contextlib.closing(p.connect()) as db:
        pg_summary = {"skipped": "dry_run"} if args.dry_run else backfill_from_postgres_tables(db)
        export_summaries: list[dict] = []

        if input_dir.is_dir():
            exports = bc.discover_export_files(input_dir, only)
            for _, _, export_path in exports:
                summary = backfill_export_file(db, export_path, dry_run=args.dry_run)
                export_summaries.append(summary)
                print(json.dumps({"snapshotOwnerBackfill": summary}), flush=True)
        else:
            print(
                json.dumps({"snapshotOwnerBackfillWarning": f"Export directory not found: {input_dir}"}),
                flush=True,
            )

    print(
        json.dumps(
            {
                "snapshotOwnersBackfillComplete": True,
                "postgresSeed": pg_summary,
                "exportsProcessed": len(export_summaries),
                "totalVerifiedFromExports": sum(s.get("verifiedOwners", 0) for s in export_summaries),
                "totalInsertedFromExports": sum(s.get("inserted", 0) for s in export_summaries),
                "totalConflicts": sum(
                    s.get("ownerKeyConflicts", 0) + s.get("viewerIdConflicts", 0)
                    for s in export_summaries
                ),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
