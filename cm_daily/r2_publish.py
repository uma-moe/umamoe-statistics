"""Publish ONLY sanitized public CM snapshot artifacts to R2 umamoe-data (data.uma.moe)."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import pathlib
import re
from concurrent.futures import ThreadPoolExecutor

PUBLIC_EXACT_FILES = frozenset(
    (
        "snapshot.json",
        "summary.json",
        "coverage.json",
        "editor-catalog.json",
        "uma-usage.json",
        "performers.json.gz",
        "skills/overview.json.gz",
    )
)
PUBLIC_PATTERN = re.compile(
    r"^(characters/[0-9]+-[0-9]+\.json|teams/[0-9]+\.json\.gz|skills/details/[0-9]+\.json\.gz)$"
)
IMMUTABLE_CACHE_CONTROL = "public, max-age=31536000, immutable"
MANIFEST_CACHE_CONTROL = "public, max-age=300"


def _sha256_file(path: pathlib.Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def is_allowed_public_relpath(rel_posix: str) -> bool:
    if "private" in rel_posix or rel_posix.endswith((".sqlite", ".sqlite.gz", ".db")):
        return False
    return rel_posix in PUBLIC_EXACT_FILES or bool(PUBLIC_PATTERN.fullmatch(rel_posix))


def make_r2_client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT"],
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def _upload_one(client, bucket: str, key: str, path: pathlib.Path, is_gzip: bool) -> dict:
    sha = _sha256_file(path)
    extra = {
        "ContentType": "application/json",
        "CacheControl": IMMUTABLE_CACHE_CONTROL,
        "Metadata": {"sha256": sha},
    }
    if is_gzip:
        extra["ContentEncoding"] = "gzip"
    client.upload_file(str(path), bucket, key, ExtraArgs=extra)
    head = client.head_object(Bucket=bucket, Key=key)
    if head["ContentLength"] != path.stat().st_size or head.get("Metadata", {}).get("sha256") != sha:
        raise AssertionError(f"R2 verification failed for {key}")
    return {"key": key, "bytes": path.stat().st_size, "sha256": sha}


def publish_snapshot_assets(
    output_root: pathlib.Path,
    snapshot_id: str,
    *,
    client=None,
    bucket: str | None = None,
    prefix: str | None = None,
    concurrency: int = 8,
) -> dict:
    """Upload sanitized public files for one snapshotId to R2 under {prefix}/{snapshot_id}/."""
    bucket_name = bucket or os.environ.get("R2_DATA_BUCKET") or os.environ.get("R2_BUCKET") or "umamoe-data"
    cm_prefix = (prefix if prefix is not None else os.environ.get("R2_CM_PREFIX", "cm")).strip("/")
    data_dir = pathlib.Path(output_root) / "data" / snapshot_id
    if not data_dir.is_dir():
        raise FileNotFoundError(f"Snapshot data directory missing: {data_dir}")

    s3 = client or make_r2_client()
    tasks: list[tuple[str, pathlib.Path, bool]] = []
    for p in sorted(data_dir.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(data_dir).as_posix()
        if not is_allowed_public_relpath(rel):
            raise AssertionError(f"Refusing to publish non-allowlisted file to public R2: {rel}")
        is_gz = rel.endswith(".json.gz")
        public_rel = rel[:-3] if is_gz else rel
        key = f"{cm_prefix}/{snapshot_id}/{public_rel}" if cm_prefix else f"{snapshot_id}/{public_rel}"
        tasks.append((key, p, is_gz))

    if not tasks:
        raise RuntimeError(f"No public snapshot assets found in {data_dir}")

    with ThreadPoolExecutor(max_workers=max(1, min(concurrency, 8))) as pool:
        inventory = list(pool.map(lambda item: _upload_one(s3, bucket_name, *item), tasks))

    receipt = {
        "snapshotId": snapshot_id,
        "bucket": bucket_name,
        "prefix": f"{cm_prefix}/{snapshot_id}" if cm_prefix else snapshot_id,
        "files": inventory,
        "verifiedAt": dt.datetime.now(dt.UTC).isoformat(),
    }
    manifest_key = f"{receipt['prefix']}/archive.json"
    s3.put_object(
        Bucket=bucket_name,
        Key=manifest_key,
        Body=json.dumps(receipt, separators=(",", ":")).encode("utf-8"),
        ContentType="application/json",
        CacheControl=IMMUTABLE_CACHE_CONTROL,
    )
    (pathlib.Path(output_root) / "archive.json").write_text(
        json.dumps(receipt, separators=(",", ":")) + "\n", encoding="utf-8"
    )
    return receipt


def publish_usage_and_activate_manifest(
    output_root: pathlib.Path,
    snapshot_meta: dict,
    usage_payload: dict | None = None,
    *,
    published_at: str | None = None,
    client=None,
    bucket: str | None = None,
    prefix: str | None = None,
) -> dict:
    """Upload uma-usage.json (if present) and atomically update cm/manifest.json LAST."""
    bucket_name = bucket or os.environ.get("R2_DATA_BUCKET") or os.environ.get("R2_BUCKET") or "umamoe-data"
    cm_prefix = (prefix if prefix is not None else os.environ.get("R2_CM_PREFIX", "cm")).strip("/")
    sid = snapshot_meta["snapshotId"]
    s3 = client or make_r2_client()
    base_key = f"{cm_prefix}/{sid}" if cm_prefix else sid

    if usage_payload is not None:
        usage_bytes = json.dumps(usage_payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        s3.put_object(
            Bucket=bucket_name,
            Key=f"{base_key}/uma-usage.json",
            Body=usage_bytes,
            ContentType="application/json",
            CacheControl=IMMUTABLE_CACHE_CONTROL,
        )

    manifest_key = f"{cm_prefix}/manifest.json" if cm_prefix else "manifest.json"
    try:
        resp = s3.get_object(Bucket=bucket_name, Key=manifest_key)
        manifest = json.loads(resp["Body"].read().decode("utf-8"))
    except Exception as exc:
        code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404") or type(exc).__name__ == "NoSuchKey":
            manifest = {"schemaVersion": 1, "snapshots": []}
        else:
            raise

    entry = {
        **snapshot_meta,
        "basePath": f"/{base_key}",
        "publishedAt": published_at or dt.datetime.now(dt.UTC).isoformat(),
    }
    snapshots = [s for s in manifest.get("snapshots", []) if s.get("snapshotId") != sid]
    snapshots.insert(0, entry)
    snapshots.sort(
        key=lambda s: (s.get("publishedAt") or "", s.get("snapshotId") or ""),
        reverse=True,
    )
    manifest["schemaVersion"] = 1
    manifest["snapshots"] = snapshots
    manifest["updatedAt"] = dt.datetime.now(dt.UTC).isoformat()

    s3.put_object(
        Bucket=bucket_name,
        Key=manifest_key,
        Body=json.dumps(manifest, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        ContentType="application/json",
        CacheControl=MANIFEST_CACHE_CONTROL,
    )
    return manifest
