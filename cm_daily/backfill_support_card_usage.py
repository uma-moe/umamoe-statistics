"""Backfill per-snapshot `support-cards` aggregates in PostgreSQL without re-simulating.

Reads evaluated teams (`NOT is_historical AND evaluation_races > 0`) and their referenced
build decks (`simulation_builds.public_data->'deck'`) for published CM snapshots that do
not yet have a `support-cards` aggregate payload + `public_metadata.supportCardUsage` entry.

Differences from fresh daily runs:
- Per-block race counts and finishing orders are not persisted in PostgreSQL, so confidence
  intervals use the plain Wilson 95% score interval (matching `wilson_lower` / `WILSON_Z`)
  and `runnerTop3` / `runnerTop3CI` are omitted (the frontend hides the Top 3 column when absent).
- Snapshots that already have both `public_metadata.supportCardUsage` and a `support-cards`
  row in `simulation_aggregate_payloads` are skipped unless `--overwrite` is passed, so
  full-fidelity daily runs are never downgraded.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import pathlib
import sys
from collections.abc import Sequence

import numpy as np
from psycopg2.extras import Json

PKG_ROOT = pathlib.Path(__file__).resolve().parent
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

import pipeline as p
from support_card_usage import (
    MAX_LIMIT_BREAK,
    SCHEMA_VERSION,
    WILSON_Z,
    Deck,
    support_card_usage,
)

AGGREGATE_KEY = "support-cards"
BACKFILL_SUPPORT_CARDS_LOCK_KEY = (800099, 812)


def _exact_int(value) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def wilson_interval(wb: np.ndarray, nb: np.ndarray) -> list[float]:
    """Plain Wilson 95% confidence interval over summed wins and exposures."""
    wins = int(wb.sum(dtype=np.int64))
    total = int(nb.sum(dtype=np.int64))
    if total <= 0:
        return [0.0, 1.0]
    clamped_wins = min(max(wins, 0), total)
    rate = clamped_wins / total
    z = WILSON_Z
    z2 = z * z
    denom = 1.0 + z2 / total
    center = (rate + z2 / (2.0 * total)) / denom
    radius = z * math.sqrt(rate * (1.0 - rate) / total + z2 / (4.0 * total * total)) / denom
    lo = 0.0 if clamped_wins <= 0 else max(0.0, center - radius)
    hi = 1.0 if clamped_wins >= total else min(1.0, center + radius)
    return [lo, hi]


def parse_build_deck(raw_deck) -> list[tuple[int, int]]:
    """Parse `simulation_builds.public_data->'deck'` into `(card_id, limit_break)` pairs."""
    if not isinstance(raw_deck, list):
        return []
    deck: list[tuple[int, int]] = []
    for entry in raw_deck:
        if not isinstance(entry, dict):
            continue
        card_id = _exact_int(entry.get("id"))
        if card_id is None:
            card_id = _exact_int(entry.get("support_card_id"))
        if card_id is None or card_id <= 0:
            continue
        raw_lb = _exact_int(entry.get("lb"))
        if raw_lb is None:
            raw_lb = _exact_int(entry.get("limit_break_count"))
        lb = 0 if raw_lb is None else min(max(raw_lb, 0), MAX_LIMIT_BREAK)
        deck.append((card_id, lb))
    return deck


def build_snapshot_support_card_usage(
    snapshot_id: str,
    team_rows: Sequence[tuple],
    decks_by_build: dict[str, list[tuple[int, int]]],
) -> dict | None:
    """Aggregate support card usage for one snapshot from its evaluated team rows and build decks.

    Each element of `team_rows` is:
        (owner_key, member_build_ids, member_styles, evaluation_races, team_wins, member_wins)
    """
    team_count = len(team_rows)
    if team_count == 0:
        return None

    owner_index: dict[str, int] = {}
    owner_ids = np.empty(team_count, dtype=np.int32)
    team_styles = np.empty((team_count, 3), dtype=np.int8)
    counts = np.empty((1, team_count), dtype=np.int64)
    member_wins = np.empty((1, team_count, 3), dtype=np.int64)
    team_decks: list[list[Deck]] = []

    for ti, row in enumerate(team_rows):
        owner_key, member_build_ids, member_styles, evaluation_races, team_wins, raw_member_wins = row
        if (
            not isinstance(member_build_ids, (list, tuple))
            or len(member_build_ids) != 3
            or not isinstance(member_styles, (list, tuple))
            or len(member_styles) != 3
            or not isinstance(raw_member_wins, (list, tuple))
            or len(raw_member_wins) != 3
        ):
            raise ValueError(f"Snapshot {snapshot_id} team row {ti} does not have 3 members")

        races = _exact_int(evaluation_races)
        t_wins = _exact_int(team_wins)
        if races is None or races <= 0:
            raise ValueError(f"Snapshot {snapshot_id} team row {ti} has invalid evaluation_races={evaluation_races!r}")

        styles: list[int] = []
        for raw_style in member_styles:
            style = _exact_int(raw_style)
            if style is None or not (1 <= style <= 6):
                raise ValueError(f"Snapshot {snapshot_id} team row {ti} has invalid style={raw_style!r}")
            styles.append(style)

        m_wins: list[int] = []
        for raw_win in raw_member_wins:
            win = _exact_int(raw_win)
            if win is None or win < 0:
                raise ValueError(f"Snapshot {snapshot_id} team row {ti} has invalid member_win={raw_win!r}")
            m_wins.append(win)

        if t_wins is None or t_wins < 0 or sum(m_wins) != t_wins or t_wins > races:
            raise ValueError(
                f"Snapshot {snapshot_id} team row {ti} has inconsistent wins: "
                f"member_wins={m_wins}, team_wins={team_wins!r}, races={races}"
            )

        owner_str = str(owner_key)
        oid = owner_index.get(owner_str)
        if oid is None:
            oid = len(owner_index)
            owner_index[owner_str] = oid

        owner_ids[ti] = oid
        team_styles[ti] = styles
        counts[0, ti] = races
        member_wins[0, ti] = m_wins
        team_decks.append([decks_by_build.get(bid, []) for bid in member_build_ids])

    usage = support_card_usage(
        owner_ids,
        team_decks,
        team_styles,
        member_wins,
        counts,
        wilson_interval,
        member_top3=None,
    )
    assert usage["totals"]["teams"] == team_count
    assert all(sum(card["limitBreaks"]) == card["runners"] for card in usage["cards"])

    if usage["totals"]["runnersWithDeck"] == 0 or not usage["cards"]:
        return None

    return {"snapshotId": snapshot_id, **usage}


def _load_build_decks(
    cursor,
    snapshot_id: str,
    build_ids: Sequence[str],
    *,
    batch_size: int = 2000,
) -> dict[str, list[tuple[int, int]]]:
    decks: dict[str, list[tuple[int, int]]] = {}
    for start in range(0, len(build_ids), batch_size):
        chunk = list(build_ids[start : start + batch_size])
        cursor.execute(
            """
            SELECT build_id, public_data->'deck'
            FROM cm_analytics.simulation_builds
            WHERE snapshot_id = %s
              AND build_id = ANY(%s)
            """,
            (snapshot_id, chunk),
        )
        for build_id, raw_deck in cursor.fetchall():
            decks[build_id] = parse_build_deck(raw_deck)
    return decks


def backfill_support_card_usage(
    db,
    *,
    only_snapshots: set[str] | None = None,
    include_disabled: bool = False,
    overwrite: bool = False,
    batch_size: int = 2000,
    dry_run: bool = False,
) -> dict:
    """Compute and persist `support-cards` aggregates for published snapshots missing them."""
    if batch_size <= 0:
        raise ValueError(f"batch_size must be positive, got {batch_size}")

    with db:
        with db.cursor() as cur:
            if only_snapshots:
                cur.execute(
                    """
                    SELECT
                        s.snapshot_id,
                        (jsonb_typeof(s.public_metadata->'supportCardUsage') = 'object') AS has_metadata,
                        EXISTS (
                            SELECT 1
                            FROM cm_analytics.simulation_aggregate_payloads a
                            WHERE a.snapshot_id = s.snapshot_id
                              AND a.aggregate_key = %s
                        ) AS has_payload
                    FROM cm_analytics.simulation_snapshots s
                    WHERE s.public_metadata <> '{}'::jsonb
                      AND (%s OR s.enabled)
                      AND s.snapshot_id = ANY(%s)
                    ORDER BY s.created_at DESC, s.snapshot_id DESC
                    """,
                    (AGGREGATE_KEY, include_disabled, sorted(only_snapshots)),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        s.snapshot_id,
                        (jsonb_typeof(s.public_metadata->'supportCardUsage') = 'object') AS has_metadata,
                        EXISTS (
                            SELECT 1
                            FROM cm_analytics.simulation_aggregate_payloads a
                            WHERE a.snapshot_id = s.snapshot_id
                              AND a.aggregate_key = %s
                        ) AS has_payload
                    FROM cm_analytics.simulation_snapshots s
                    WHERE s.public_metadata <> '{}'::jsonb
                      AND (%s OR s.enabled)
                    ORDER BY s.created_at DESC, s.snapshot_id DESC
                    """,
                    (AGGREGATE_KEY, include_disabled),
                )
            candidates = cur.fetchall()

    updated = 0
    skipped = 0
    per_snapshot: dict[str, dict] = {}
    metadata_marker = {"schemaVersion": SCHEMA_VERSION}

    for sid, has_metadata, has_payload in candidates:
        if has_metadata and has_payload and not overwrite:
            skipped += 1
            entry = {"snapshotId": sid, "status": "skipped_existing"}
            per_snapshot[sid] = entry
            print(json.dumps({"supportCardUsageBackfill": entry}), flush=True)
            continue

        with db:
            with db.cursor() as cur:
                cur.execute("SET LOCAL statement_timeout = '5min'")
                cur.execute(
                    """
                    SELECT owner_key, member_build_ids, member_styles, evaluation_races, team_wins, member_wins
                    FROM cm_analytics.simulation_teams
                    WHERE snapshot_id = %s
                      AND NOT is_historical
                      AND evaluation_races > 0
                    ORDER BY team_id
                    """,
                    (sid,),
                )
                team_rows = cur.fetchall()
                if not team_rows:
                    skipped += 1
                    entry = {"snapshotId": sid, "status": "skipped_no_evaluated_teams"}
                    per_snapshot[sid] = entry
                    print(json.dumps({"supportCardUsageBackfill": entry}), flush=True)
                    continue

                build_ids = sorted({bid for row in team_rows for bid in row[1]})
                decks_by_build = _load_build_decks(cur, sid, build_ids, batch_size=batch_size)

        payload = build_snapshot_support_card_usage(sid, team_rows, decks_by_build)
        if payload is None:
            skipped += 1
            entry = {"snapshotId": sid, "status": "skipped_no_deck_data", "teams": len(team_rows)}
            per_snapshot[sid] = entry
            print(json.dumps({"supportCardUsageBackfill": entry}), flush=True)
            continue

        if not dry_run:
            with db:
                with db.cursor() as cur:
                    cur.execute("SET LOCAL statement_timeout = '5min'")
                    cur.execute(
                        """
                        INSERT INTO cm_analytics.simulation_aggregate_payloads (snapshot_id, aggregate_key, payload)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (snapshot_id, aggregate_key)
                        DO UPDATE SET payload = EXCLUDED.payload
                        """,
                        (sid, AGGREGATE_KEY, Json(payload)),
                    )
                    cur.execute(
                        """
                        UPDATE cm_analytics.simulation_snapshots
                        SET public_metadata = jsonb_set(public_metadata, '{supportCardUsage}', %s::jsonb, true)
                        WHERE snapshot_id = %s
                        """,
                        (Json(metadata_marker), sid),
                    )

        updated += 1
        totals = payload["totals"]
        entry = {
            "snapshotId": sid,
            "status": "would_update" if dry_run else "updated",
            "teams": totals["teams"],
            "owners": totals["owners"],
            "runnersWithDeck": totals["runnersWithDeck"],
            "cards": len(payload["cards"]),
        }
        per_snapshot[sid] = entry
        print(json.dumps({"supportCardUsageBackfill": entry}), flush=True)

    return {
        "candidates": len(candidates),
        "updated": updated,
        "skipped": skipped,
        "perSnapshot": per_snapshot,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Backfill per-snapshot support-cards aggregates from cm_analytics PostgreSQL tables"
    )
    parser.add_argument(
        "--snapshots",
        default=os.environ.get("CM_BACKFILL_SNAPSHOTS", ""),
        help="Optional comma-separated snapshot IDs to process",
    )
    parser.add_argument(
        "--include-disabled",
        action="store_true",
        help="Include disabled snapshots as well as enabled snapshots",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Recompute snapshots that already have supportCardUsage metadata and payload",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=2000,
        help="Batch size for loading build decks from simulation_builds",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute aggregates without writing to PostgreSQL",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    if args.batch_size <= 0:
        raise ValueError(f"batch-size must be positive, got {args.batch_size}")

    only_snapshots = {s.strip() for s in args.snapshots.split(",") if s.strip()} or None

    with contextlib.closing(p.connect()) as db:
        db.autocommit = True
        with db.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s, %s)", BACKFILL_SUPPORT_CARDS_LOCK_KEY)
            if not cur.fetchone()[0]:
                raise RuntimeError("Another support-cards backfill job is already running")
        db.autocommit = False

        summary = backfill_support_card_usage(
            db,
            only_snapshots=only_snapshots,
            include_disabled=args.include_disabled,
            overwrite=args.overwrite,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )

    print(
        json.dumps(
            {
                "supportCardUsageBackfillComplete": True,
                "dryRun": args.dry_run,
                **summary,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
