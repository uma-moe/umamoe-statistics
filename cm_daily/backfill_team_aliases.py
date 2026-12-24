"""Backfill cm_analytics.simulation_team_aliases from cm_daily_priors and cm_known_teams.

Maps every historical per-day team_id recorded in cm_daily_priors to the team's current
canonical team_id in cm_known_teams so previously shared CM links resolve immediately.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import pathlib
import sys

PKG_ROOT = pathlib.Path(__file__).resolve().parent
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

import pipeline as p
from team_ids import sync_team_aliases


def discover_campaigns_with_priors(db, only: set[str] | None = None) -> list[str]:
    with db.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT campaign_id
            FROM cm_analytics.cm_daily_priors
            ORDER BY campaign_id
            """
        )
        found = [row[0] for row in cur.fetchall()]
    if only:
        return [cid for cid in found if cid in only]
    return found


def preview_campaign_aliases(cursor, campaign_id: str) -> dict:
    cursor.execute(
        """
        SELECT count(DISTINCT ev_elem->>'teamId')::int
        FROM cm_analytics.cm_daily_priors p
        CROSS JOIN LATERAL jsonb_array_elements(COALESCE(p.priors->'owners', '[]'::jsonb)) AS owner_elem
        CROSS JOIN LATERAL jsonb_array_elements(COALESCE(owner_elem->'publicationEvidence', '[]'::jsonb)) AS ev_elem
        JOIN cm_analytics.cm_known_teams k
          ON k.campaign_id = p.campaign_id
         AND k.viewer_id = owner_elem->>'viewerId'
         AND k.signature = ev_elem->>'signature'
        WHERE p.campaign_id = %s
          AND ev_elem->>'teamId' ~ '^[a-f0-9]{64}$'
          AND k.team_data->>'teamId' ~ '^[a-f0-9]{64}$'
          AND ev_elem->>'teamId' <> k.team_data->>'teamId'
        """,
        (campaign_id,),
    )
    row = cursor.fetchone()
    return {"campaign": campaign_id, "eligibleAliases": int(row[0] if row else 0), "dryRun": True}


def backfill_aliases(db, *, campaigns: set[str] | None = None, dry_run: bool = False) -> dict:
    target_campaigns = discover_campaigns_with_priors(db, campaigns)
    results: list[dict] = []
    for campaign_id in target_campaigns:
        if dry_run:
            with db.cursor() as cur:
                summary = preview_campaign_aliases(cur, campaign_id)
        else:
            with db:
                with db.cursor() as cur:
                    summary = sync_team_aliases(cur, campaign_id)
        results.append(summary)
        print(json.dumps({"teamAliasBackfill": summary}), flush=True)

    return {
        "teamAliasesBackfillComplete": True,
        "dryRun": dry_run,
        "campaignsProcessed": len(results),
        "results": results,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Backfill cm_analytics.simulation_team_aliases from cm_daily_priors and cm_known_teams"
    )
    parser.add_argument(
        "--campaigns",
        default=os.environ.get("CM_ALIAS_BACKFILL_CAMPAIGNS", ""),
        help="Optional comma-separated campaign IDs (default: all campaigns in cm_daily_priors)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Count eligible aliases without modifying Postgres",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    only = {item.strip() for item in args.campaigns.split(",") if item.strip()} or None
    with contextlib.closing(p.connect()) as db:
        summary = backfill_aliases(db, campaigns=only, dry_run=args.dry_run)
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
