"""Idempotent bootstrap CLI for the isolated cm_analytics PostgreSQL schema."""
from __future__ import annotations

import contextlib
import json
import os
import pathlib
import sys

SCHEMA_PATH = pathlib.Path(__file__).resolve().parent / "schema" / "cm_analytics.sql"
EXPECTED_TABLES = frozenset(
    (
        "cm_team_captures",
        "cm_daily_runs",
        "cm_daily_priors",
        "cm_selection_state",
        "cm_known_teams",
        "cm_benched_teams",
        "cm_team_reviews",
        "simulation_snapshots",
        "simulation_builds",
        "simulation_teams",
        "simulation_aggregate_payloads",
    )
)


def load_schema_sql(path: pathlib.Path | None = None) -> str:
    return (path or SCHEMA_PATH).read_text(encoding="utf-8")


def apply_schema(conn, schema_sql: str | None = None) -> dict:
    sql = schema_sql if schema_sql is not None else load_schema_sql()
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'cm_analytics'
                ORDER BY table_name
                """
            )
            found = {row[0] for row in cur.fetchall()}
    missing = sorted(EXPECTED_TABLES - found)
    if missing:
        raise RuntimeError(f"cm_analytics schema verification missing tables: {', '.join(missing)}")
    return {"schema": "cm_analytics", "tables": len(found), "applied": True}


def main(dsn: str | None = None) -> None:
    resolved_dsn = (
        dsn
        or os.environ.get("CM_DATABASE_URL")
        or os.environ.get("DATABASE_URL")
        or ""
    ).strip()
    if not resolved_dsn:
        raise RuntimeError("Set CM_DATABASE_URL or DATABASE_URL before applying cm_analytics schema")

    import psycopg2

    with contextlib.closing(
        psycopg2.connect(resolved_dsn, connect_timeout=15, application_name="umamoe-cm-schema")
    ) as conn:
        result = apply_schema(conn)
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"apply_schema error: {exc}", file=sys.stderr)
        raise SystemExit(1)
