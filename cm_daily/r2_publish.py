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
        "support-cards.json",
        "performers.json.gz",
        "skills/overview.json.gz",
    )
)
PUBLIC_PATTERN = re.compile(
    r"^(characters/[0-9]+-[0-9]+\.json|teams/[0-9]+\.json\.gz|skills/details/[0-9]+\.json\.gz)$"
)
CM_ID_FROM_SID_PATTERN = re.compile(r"^(cm\d+(?:-post)?)-")
IMMUTABLE_CACHE_CONTROL = "public, max-age=31536000, immutable"
MANIFEST_CACHE_CONTROL = "public, max-age=300"


def _snapshot_cm_id(entry: dict) -> str:
    cm_id = str(entry.get("cmId") or "").strip()
    if cm_id:
        return cm_id
    sid = str(entry.get("snapshotId") or "").strip()
    match = CM_ID_FROM_SID_PATTERN.match(sid)
    return match.group(1) if match else ""


def _validate_snapshot_id_segment(snapshot_id: str) -> str:
    sid = str(snapshot_id or "").strip()
    if not sid or "/" in sid or "\\" in sid or ".." in sid:
        raise ValueError(f"Unsafe snapshotId for R2 prefix: {snapshot_id!r}")
    return sid


def _delete_r2_prefix(client, bucket: str, prefix: str) -> int:
    """Delete all objects strictly under a trailing-slash snapshot prefix in R2."""
    if not prefix or not prefix.endswith("/") or ".." in prefix:
        raise ValueError(f"Refusing to delete unsafe R2 prefix: {prefix!r}")
    deleted = 0
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**kwargs)
        keys = [obj["Key"] for obj in resp.get("Contents", []) if obj.get("Key", "").startswith(prefix)]
        for start in range(0, len(keys), 1000):
            batch = keys[start : start + 1000]
            client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
            )
            deleted += len(batch)
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return deleted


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
    delete_superseded: bool = True,
) -> dict:
    """Upload uma-usage.json (if present), atomically replace same-CM entries in cm/manifest.json,
    and delete superseded same-CM prefixes from R2 after the manifest update commits."""
    bucket_name = bucket or os.environ.get("R2_DATA_BUCKET") or os.environ.get("R2_BUCKET") or "umamoe-data"
    cm_prefix = (prefix if prefix is not None else os.environ.get("R2_CM_PREFIX", "cm")).strip("/")
    sid = _validate_snapshot_id_segment(snapshot_meta["snapshotId"])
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
    entry_cm_id = _snapshot_cm_id(entry)

    snapshots = []
    superseded_sids: list[str] = []
    for existing in manifest.get("snapshots", []):
        existing_sid = str(existing.get("snapshotId") or "").strip()
        if existing_sid == sid:
            continue
        if entry_cm_id and _snapshot_cm_id(existing) == entry_cm_id:
            if existing_sid:
                superseded_sids.append(existing_sid)
            continue
        snapshots.append(existing)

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

    if delete_superseded:
        for old_sid in superseded_sids:
            try:
                safe_old = _validate_snapshot_id_segment(old_sid)
                if safe_old == sid:
                    continue
                old_prefix = f"{cm_prefix}/{safe_old}/" if cm_prefix else f"{safe_old}/"
                deleted = _delete_r2_prefix(s3, bucket_name, old_prefix)
                print(
                    json.dumps(
                        {
                            "phase": "r2-superseded-cleaned",
                            "replacedBy": sid,
                            "supersededSnapshotId": safe_old,
                            "deletedObjects": deleted,
                        }
                    ),
                    flush=True,
                )
            except Exception as exc:
                # Never roll back an already-published snapshot if post-activation R2 cleanup fails.
                print(
                    json.dumps(
                        {
                            "phase": "r2-superseded-cleanup-warning",
                            "replacedBy": sid,
                            "supersededSnapshotId": old_sid,
                            "error": f"{type(exc).__name__}: {exc}",
                        }
                    ),
                    flush=True,
                )

    return manifest


def prune_superseded_snapshots(
    *,
    apply: bool = False,
    client=None,
    bucket: str | None = None,
    prefix: str | None = None,
) -> dict:
    """Keep only the newest snapshot per cmId in R2 manifest.json and delete superseded prefixes."""
    bucket_name = bucket or os.environ.get("R2_DATA_BUCKET") or os.environ.get("R2_BUCKET") or "umamoe-data"
    cm_prefix = (prefix if prefix is not None else os.environ.get("R2_CM_PREFIX", "cm")).strip("/")
    manifest_key = f"{cm_prefix}/manifest.json" if cm_prefix else "manifest.json"
    s3 = client or make_r2_client()

    resp = s3.get_object(Bucket=bucket_name, Key=manifest_key)
    manifest = json.loads(resp["Body"].read().decode("utf-8"))
    ordered = sorted(
        manifest.get("snapshots", []),
        key=lambda s: (s.get("publishedAt") or "", s.get("snapshotId") or ""),
        reverse=True,
    )

    kept: list[dict] = []
    seen_cm_ids: set[str] = set()
    superseded_sids: list[str] = []
    for item in ordered:
        cm_id = _snapshot_cm_id(item)
        item_sid = str(item.get("snapshotId") or "").strip()
        if cm_id and cm_id in seen_cm_ids:
            if item_sid:
                superseded_sids.append(item_sid)
            continue
        if cm_id:
            seen_cm_ids.add(cm_id)
        kept.append(item)

    deleted_counts: dict[str, int] = {}
    if apply and superseded_sids:
        manifest["schemaVersion"] = 1
        manifest["snapshots"] = kept
        manifest["updatedAt"] = dt.datetime.now(dt.UTC).isoformat()
        s3.put_object(
            Bucket=bucket_name,
            Key=manifest_key,
            Body=json.dumps(manifest, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json",
            CacheControl=MANIFEST_CACHE_CONTROL,
        )
        kept_sids = {str(item.get("snapshotId") or "").strip() for item in kept}
        for old_sid in superseded_sids:
            safe_old = _validate_snapshot_id_segment(old_sid)
            if safe_old in kept_sids:
                continue
            old_prefix = f"{cm_prefix}/{safe_old}/" if cm_prefix else f"{safe_old}/"
            deleted_counts[safe_old] = _delete_r2_prefix(s3, bucket_name, old_prefix)

    return {
        "apply": apply,
        "kept": [item.get("snapshotId") for item in kept],
        "superseded": superseded_sids,
        "deletedObjects": deleted_counts,
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Manage public CM snapshot assets in R2")
    parser.add_argument("--prune-superseded", action="store_true", help="Prune older snapshots sharing a cmId")
    parser.add_argument("--apply", action="store_true", help="Apply deletions (default is dry-run)")
    args = parser.parse_args()
    if args.prune_superseded:
        print(json.dumps(prune_superseded_snapshots(apply=args.apply)), flush=True)
    else:
        parser.error("Specify --prune-superseded")
