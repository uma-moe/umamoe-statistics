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
        "cm_snapshot_owners",
        "cm_campaign_keys",
        "simulation_snapshots",
        "simulation_builds",
        "simulation_teams",
        "simulation_team_aliases",
        "simulation_aggregate_payloads",
    )
)
BACKEND_READER_ROLE = "honsemoe"
BACKEND_READ_TABLES = (
    "cm_daily_priors",
    "cm_known_teams",
    "cm_snapshot_owners",
    "simulation_builds",
    "simulation_snapshots",
    "simulation_team_aliases",
    "simulation_teams",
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
                raise RuntimeError(
                    f"cm_analytics schema verification missing tables: {', '.join(missing)}"
                )
            cur.execute(
                """
                SELECT
                    has_schema_privilege(r.oid, 'cm_analytics', 'USAGE') AS schema_usage,
                    ARRAY(
                        SELECT tbl
                        FROM unnest(%s::text[]) AS tbl
                        WHERE NOT has_table_privilege(r.oid, 'cm_analytics.' || tbl, 'SELECT')
                        ORDER BY tbl
                    ) AS missing_tables
                FROM pg_roles r
                WHERE r.rolname = %s
                """,
                (list(BACKEND_READ_TABLES), BACKEND_READER_ROLE),
            )
            grant_row = cur.fetchone()

    if grant_row is None:
        backend_grants = {"role": BACKEND_READER_ROLE, "role_exists": False}
    else:
        schema_usage = bool(grant_row[0])
        missing_tables = list(grant_row[1] or [])
        backend_grants = {
            "role": BACKEND_READER_ROLE,
            "role_exists": True,
            "schema_usage": schema_usage,
            "missing_tables": missing_tables,
        }
        if not schema_usage or missing_tables:
            print(
                f"apply_schema warning: role '{BACKEND_READER_ROLE}' still lacks cm_analytics privileges "
                f"(schema_usage={schema_usage}, missing_tables={missing_tables}); "
                "ensure schema/table owner grants USAGE on schema cm_analytics and SELECT on required tables",
                file=sys.stderr,
                flush=True,
            )

    return {
        "schema": "cm_analytics",
        "tables": len(found),
        "applied": True,
        "backend_read_grants": backend_grants,
    }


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
