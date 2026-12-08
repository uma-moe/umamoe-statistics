"""Retire obsolete inactive daily CM catalogues while keeping active + 1 rollback day.

Preserves every enabled snapshot, non-daily/experimental snapshots, the newest disabled
rollback day per active CM, and all simulation_snapshots headers / cm_daily_priors.
Optionally archives obsolete catalogues to R2 only when R2_PRIVATE_ARCHIVE_BUCKET is set;
otherwise deletes obsolete simulation_* / cm_snapshot_owners rows directly in Postgres.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import gzip
import hashlib
import json
import os
import pathlib
import re
import tempfile
from psycopg2.extras import Json

ARCHIVE_TABLES = ("simulation_builds", "simulation_teams", "simulation_aggregate_payloads")
VACUUM_TABLES = (
    "cm_snapshot_owners",
    "simulation_teams",
    "simulation_builds",
    "simulation_aggregate_payloads",
)
DAILY = re.compile(r"^cm\d+-\d{4}-\d{2}-\d{2}$")
RETENTION_LOCK_KEY = (173645, 20261025)


def retirement_plan(headers: list[dict]) -> dict:
    """Keep every enabled dataset, experiments, and the newest disabled rollback per CM."""
    keep = {row["snapshot_id"] for row in headers if row["enabled"]}
    current: dict[str, str] = {}
    for sid in keep:
        if DAILY.fullmatch(sid):
            campaign = sid.split("-", 1)[0]
            current[campaign] = max(current.get(campaign, ""), sid)

    for campaign, active in current.items():
        older = [
            row["snapshot_id"]
            for row in headers
            if DAILY.fullmatch(row["snapshot_id"])
            and row["snapshot_id"].startswith(campaign + "-")
            and row["snapshot_id"] < active
        ]
        if older:
            keep.add(max(older))

    targets = sorted(
        row["snapshot_id"]
        for row in headers
        if DAILY.fullmatch(row["snapshot_id"])
        and not row["enabled"]
        and not (row.get("public_metadata") or {}).get("catalogueRetired")
        and row["snapshot_id"] not in keep
        and row["snapshot_id"].split("-", 1)[0] in current
        and row["snapshot_id"] < current[row["snapshot_id"].split("-", 1)[0]]
    )
    return {"keep": sorted(keep), "retire": targets}


def sha(path: pathlib.Path) -> str:
    with pathlib.Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_rows(path: pathlib.Path, sid: str) -> int:
    rows = 0
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        for line in stream:
            assert json.loads(line)["snapshot_id"] == sid, "Archive contains another snapshot"
            rows += 1
    return rows


def verify_object(client, bucket: str, key: str, expected: str) -> None:
    response = client.get_object(Bucket=bucket, Key=key)
    digest = hashlib.sha256()
    try:
        while chunk := response["Body"].read(4 * 1024 * 1024):
            digest.update(chunk)
    finally:
        response["Body"].close()
    assert digest.hexdigest() == expected, "Stored catalogue archive checksum mismatch"


def backup_table(db, client, bucket: str, sid: str, table: str, folder: pathlib.Path) -> dict:
    assert table in ARCHIVE_TABLES
    path = folder / f"{table}.jsonl.gz"
    rows = 0
    with path.open("wb") as out, gzip.GzipFile(
        filename="", fileobj=out, mode="wb", compresslevel=1, mtime=0
    ) as compressed:
        with db.cursor(name=f"retire_{table}") as stream:
            stream.itersize = 200
            stream.execute(
                f"SELECT row_to_json(t)::text FROM cm_analytics.{table} t WHERE snapshot_id = %s",
                (sid,),
            )
            while batch := stream.fetchmany(200):
                for (line,) in batch:
                    compressed.write((line + "\n").encode("utf-8"))
                    rows += 1
    assert verify_rows(path, sid) == rows
    if rows:
        with gzip.open(path, "rt", encoding="utf-8") as source:
            sample = source.readline()
        with db.cursor() as cursor:
            cursor.execute(
                f"SELECT row_to_json(r)::jsonb = %s::jsonb "
                f"FROM json_populate_record(NULL::cm_analytics.{table}, %s::json) r",
                (sample, sample),
            )
            assert cursor.fetchone()[0], "Archive does not round-trip through PostgreSQL row type"
    checksum = sha(path)
    key = f"simdata-private-retired-catalogues/{sid}/v1/{table}.{checksum[:16]}.jsonl.gz"
    client.upload_file(
        str(path),
        bucket,
        key,
        ExtraArgs={"ContentType": "application/gzip", "Metadata": {"sha256": checksum}},
    )
    verify_object(client, bucket, key, checksum)
    return {"key": key, "sha256": checksum, "rows": rows, "bytes": path.stat().st_size}


def _archive_snapshot_to_r2(
    db, client, bucket: str, sid: str, header_json: str, folder: pathlib.Path
) -> dict:
    prefix = f"simdata-private-retired-catalogues/{sid}/v1/"
    header_bytes = (header_json + "\n").encode("utf-8")
    header_hash = hashlib.sha256(header_bytes).hexdigest()
    header_key = f"{prefix}snapshot.{header_hash[:16]}.json"
    client.put_object(
        Bucket=bucket, Key=header_key, Body=header_bytes, ContentType="application/json"
    )
    verify_object(client, bucket, header_key, header_hash)
    tables = {table: backup_table(db, client, bucket, sid, table, folder) for table in ARCHIVE_TABLES}
    proof = {
        "schemaVersion": 1,
        "snapshotId": sid,
        "verified": True,
        "manifestKey": f"{prefix}manifest.json",
        "snapshotHeader": {"key": header_key, "sha256": header_hash},
        "tables": tables,
        "archivedAt": dt.datetime.now(dt.UTC).isoformat(),
    }
    body = (json.dumps(proof, separators=(",", ":")) + "\n").encode("utf-8")
    client.put_object(
        Bucket=bucket, Key=proof["manifestKey"], Body=body, ContentType="application/json"
    )
    verify_object(client, bucket, proof["manifestKey"], hashlib.sha256(body).hexdigest())
    return proof


def _retire_snapshot_in_tx(
    db, cursor, sid: str, *, archive_client=None, archive_bucket: str | None = None, audit_root: pathlib.Path
) -> dict:
    assert DAILY.fullmatch(sid), f"Only dated daily CM catalogues may be retired, got: {sid!r}"
    cursor.execute("SELECT pg_try_advisory_xact_lock(%s, %s)", RETENTION_LOCK_KEY)
    locked = cursor.fetchone()
    if not locked or not locked[0]:
        raise RuntimeError("Catalogue retention is already running")

    cursor.execute(
        """
        SELECT enabled, public_metadata, row_to_json(s)::text
        FROM cm_analytics.simulation_snapshots s
        WHERE snapshot_id = %s
        FOR UPDATE
        """,
        (sid,),
    )
    row = cursor.fetchone()
    if row is None:
        return {"snapshotId": sid, "skipped": "not_found"}
    enabled, public_metadata, header_json = row
    public_metadata = public_metadata or {}
    if enabled:
        return {"snapshotId": sid, "skipped": "enabled"}
    if public_metadata.get("catalogueRetired"):
        return {"snapshotId": sid, "alreadyRetired": True}

    campaign = sid.split("-", 1)[0]
    pattern = f"^{campaign}-[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$"
    cursor.execute(
        """
        SELECT max(snapshot_id)
        FROM cm_analytics.simulation_snapshots
        WHERE enabled AND snapshot_id ~ %s
        """,
        (pattern,),
    )
    current_id = (cursor.fetchone() or (None,))[0]
    if not current_id or sid >= current_id:
        return {"snapshotId": sid, "skipped": "not_obsolete"}

    cursor.execute(
        """
        SELECT max(snapshot_id)
        FROM cm_analytics.simulation_snapshots
        WHERE NOT enabled AND snapshot_id < %s AND snapshot_id ~ %s
        """,
        (current_id, pattern),
    )
    rollback_id = (cursor.fetchone() or (None,))[0]
    if sid == rollback_id:
        return {"snapshotId": sid, "skipped": "newest_rollback"}

    archive_manifest = None
    if archive_client is not None and archive_bucket:
        with tempfile.TemporaryDirectory(prefix="archive-", dir=audit_root) as tmp:
            proof = _archive_snapshot_to_r2(
                db, archive_client, archive_bucket, sid, header_json, pathlib.Path(tmp)
            )
            archive_manifest = proof["manifestKey"]

    cursor.execute("DELETE FROM cm_analytics.cm_snapshot_owners WHERE snapshot_id = %s", (sid,))
    owners_deleted = max(cursor.rowcount, 0)
    cursor.execute("DELETE FROM cm_analytics.simulation_teams WHERE snapshot_id = %s", (sid,))
    teams_deleted = max(cursor.rowcount, 0)
    cursor.execute("DELETE FROM cm_analytics.simulation_builds WHERE snapshot_id = %s", (sid,))
    builds_deleted = max(cursor.rowcount, 0)
    cursor.execute(
        "DELETE FROM cm_analytics.simulation_aggregate_payloads WHERE snapshot_id = %s",
        (sid,),
    )
    aggregates_deleted = max(cursor.rowcount, 0)

    metadata_patch = {
        "catalogueRetired": True,
        "catalogueRetiredAt": dt.datetime.now(dt.UTC).isoformat(),
    }
    if archive_manifest is not None:
        metadata_patch["catalogueArchive"] = archive_manifest

    cursor.execute(
        """
        UPDATE cm_analytics.simulation_snapshots
        SET public_metadata = public_metadata || %s::jsonb
        WHERE snapshot_id = %s
        """,
        (Json(metadata_patch), sid),
    )

    return {
        "snapshotId": sid,
        "owners": owners_deleted,
        "teams": teams_deleted,
        "builds": builds_deleted,
        "aggregates": aggregates_deleted,
        "privateArchive": archive_manifest,
    }


def _vacuum_retired_tables(db) -> list[str]:
    """Run non-blocking VACUUM ANALYZE so Postgres immediately reuses reclaimed heap/index space."""
    vacuumed: list[str] = []
    prev_autocommit = getattr(db, "autocommit", None)
    if not isinstance(prev_autocommit, bool):
        return vacuumed
    try:
        db.autocommit = True
        with db.cursor() as cursor:
            for table in VACUUM_TABLES:
                cursor.execute(f"VACUUM (ANALYZE) cm_analytics.{table}")
                vacuumed.append(table)
    except Exception as exc:
        print(json.dumps({"catalogueVacuumWarning": str(exc)}), flush=True)
    finally:
        with contextlib.suppress(Exception):
            db.autocommit = prev_autocommit
    return vacuumed


def retire_catalogues(db, apply: bool = False, audit_root: pathlib.Path | str | None = None) -> dict:
    audit_path = pathlib.Path(
        audit_root
        or pathlib.Path(
            os.environ.get("CM_STATE_ROOT")
            or os.environ.get("CM20_STATE_ROOT")
            or "/var/lib/umamoe-analytics/cm"
        )
        / "catalogue-retention"
    )
    audit_path.mkdir(parents=True, exist_ok=True)

    with db:
        with db.cursor() as cursor:
            cursor.execute(
                "SELECT snapshot_id, enabled, public_metadata FROM cm_analytics.simulation_snapshots"
            )
            headers = [
                dict(zip(("snapshot_id", "enabled", "public_metadata"), row))
                for row in cursor.fetchall()
            ]

    plan = retirement_plan(headers)
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    report = {"startedAt": stamp, "apply": apply, "plan": plan, "retired": [], "deferred": []}
    receipt = audit_path / f"retention-{stamp}.json"
    receipt.write_text(json.dumps(report) + "\n", encoding="utf-8")
    print(json.dumps({"catalogueRetentionPlan": plan, "apply": apply}), flush=True)

    if not apply or not plan["retire"]:
        return report

    archive_bucket = (os.environ.get("R2_PRIVATE_ARCHIVE_BUCKET") or "").strip() or None
    archive_client = None
    if archive_bucket:
        import boto3

        archive_client = boto3.client(
            "s3",
            endpoint_url=os.environ["R2_ENDPOINT"],
            aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
            region_name="auto",
        )

    try:
        for sid in plan["retire"]:
            with db:
                with db.cursor() as cursor:
                    cursor.execute("SET LOCAL statement_timeout = '5min'")
                    deleted = _retire_snapshot_in_tx(
                        db,
                        cursor,
                        sid,
                        archive_client=archive_client,
                        archive_bucket=archive_bucket,
                        audit_root=audit_path,
                    )
            report["retired"].append(deleted)
            receipt.write_text(json.dumps(report) + "\n", encoding="utf-8")
            print(json.dumps({"catalogueRetired": deleted}), flush=True)
    finally:
        if archive_client is not None:
            archive_client.close()

    if any(item.get("teams", 0) or item.get("builds", 0) for item in report["retired"]):
        report["vacuumedTables"] = _vacuum_retired_tables(db)

    report["completedAt"] = dt.datetime.now(dt.UTC).isoformat()
    receipt.write_text(json.dumps(report) + "\n", encoding="utf-8")
    return report


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Retire obsolete disabled daily CM catalogues")
    parser.add_argument("--apply", action="store_true", help="Delete obsolete disabled catalogues")
    args = parser.parse_args(argv)
    import pipeline as p

    with contextlib.closing(p.connect()) as db:
        retire_catalogues(db, apply=args.apply)


if __name__ == "__main__":
    main()
