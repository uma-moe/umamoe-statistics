"""Campaign-stable, privacy-preserving public team IDs and legacy alias syncing."""
from __future__ import annotations

import hashlib
import hmac
import re
import secrets

TEAM_ID_SCHEME_HMAC_V2 = "hmac-v2"
_HEX64_RE = re.compile(r"^[a-f0-9]{64}$")
_CAMPAIGN_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


def is_hex64(value: str) -> bool:
    return isinstance(value, str) and bool(_HEX64_RE.fullmatch(value))


def stable_team_id(campaign_id: str, viewer_id: str, signature: str, hmac_key_hex: str) -> str:
    """Derive a campaign-stable 64-hex public team_id using a server-private HMAC key.

    Scoped to (campaign_id, viewer_id, signature) so:
    - The same team keeps the exact same public team_id across every daily rebuild of a CM.
    - Two different owners can never collide even if they submit identical team signatures.
    - Public team stats/skills cannot be used to brute-force 9-digit trainer viewer_ids.
    """
    campaign = str(campaign_id).strip()
    viewer = str(viewer_id).strip()
    sig = str(signature).strip()
    if not campaign or not viewer or not sig:
        raise ValueError("campaign_id, viewer_id, and signature must be non-empty")
    if not is_hex64(hmac_key_hex):
        raise ValueError("team_id HMAC key must be a 64-character lowercase hex string")
    key = bytes.fromhex(hmac_key_hex)
    message = f"cm-team-v2:{campaign}:{viewer}:{sig}".encode("utf-8")
    return hmac.new(key, message, hashlib.sha256).hexdigest()


def legacy_team_id(snapshot_id: str, row_id: int, signature: str) -> str:
    """Legacy per-snapshot team_id hash (retained for resuming older frozen runs)."""
    return hashlib.sha256(f"{snapshot_id}:{row_id}:{signature}".encode("utf-8")).hexdigest()


def ensure_campaign_team_id_key_cursor(cursor, campaign_id: str) -> str:
    """Fetch or atomically create a campaign's private 256-bit HMAC key using an open cursor."""
    if not _CAMPAIGN_ID_RE.fullmatch(campaign_id):
        raise ValueError(f"Invalid campaign_id: {campaign_id!r}")
    candidate_key = secrets.token_hex(32)
    cursor.execute(
        """
        INSERT INTO cm_analytics.cm_campaign_keys (campaign_id, team_id_key)
        VALUES (%s, %s)
        ON CONFLICT (campaign_id) DO NOTHING
        """,
        (campaign_id, candidate_key),
    )
    cursor.execute(
        "SELECT team_id_key FROM cm_analytics.cm_campaign_keys WHERE campaign_id = %s",
        (campaign_id,),
    )
    row = cursor.fetchone()
    if not row or not is_hex64(row[0]):
        raise RuntimeError(f"Missing or invalid campaign team_id HMAC key for {campaign_id!r}")
    return row[0]


def ensure_campaign_team_id_key(db, campaign_id: str) -> str:
    """Fetch or atomically create a campaign's private 256-bit HMAC key in its own transaction."""
    with db:
        with db.cursor() as cursor:
            return ensure_campaign_team_id_key_cursor(cursor, campaign_id)


def sync_team_aliases(cursor, campaign_id: str) -> dict:
    """Map every historical teamId in cm_daily_priors to its current canonical team_id.

    Safe to call repeatedly inside a publish transaction, rollback, or one-shot backfill.
    Never exposes viewer_id; stores only (campaign_id, alias_team_id, canonical_team_id).
    """
    if not _CAMPAIGN_ID_RE.fullmatch(campaign_id):
        raise ValueError(f"Invalid campaign_id: {campaign_id!r}")

    cursor.execute(
        """
        INSERT INTO cm_analytics.simulation_team_aliases (campaign_id, alias_team_id, canonical_team_id)
        SELECT DISTINCT ON (p.campaign_id, ev_elem->>'teamId')
            p.campaign_id,
            ev_elem->>'teamId' AS alias_team_id,
            k.team_data->>'teamId' AS canonical_team_id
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
        ORDER BY p.campaign_id, ev_elem->>'teamId', p.study_date DESC
        ON CONFLICT (campaign_id, alias_team_id) DO UPDATE
        SET canonical_team_id = excluded.canonical_team_id,
            updated_at = now()
        WHERE simulation_team_aliases.canonical_team_id IS DISTINCT FROM excluded.canonical_team_id
        """,
        (campaign_id,),
    )
    upserted = max(cursor.rowcount, 0)

    # Avoid an `OR NOT EXISTS (...)` correlated subplan over cm_known_teams:
    # compute orphaned canonical IDs via EXCEPT (HashSetOp/MergeSetOp) and prune
    # through the (campaign_id, canonical_team_id) index.
    cursor.execute(
        """
        WITH stale_canonical AS MATERIALIZED (
            SELECT a.canonical_team_id AS team_id
            FROM cm_analytics.simulation_team_aliases a
            WHERE a.campaign_id = %s
            EXCEPT
            SELECT k.team_data->>'teamId'
            FROM cm_analytics.cm_known_teams k
            WHERE k.campaign_id = %s
              AND (k.team_data->>'teamId') IS NOT NULL
        ),
        stale_aliases AS (
            SELECT a.campaign_id, a.alias_team_id
            FROM cm_analytics.simulation_team_aliases a
            WHERE a.campaign_id = %s
              AND a.alias_team_id = a.canonical_team_id
            UNION
            SELECT a.campaign_id, a.alias_team_id
            FROM cm_analytics.simulation_team_aliases a
            JOIN stale_canonical s
              ON s.team_id = a.canonical_team_id
            WHERE a.campaign_id = %s
        )
        DELETE FROM cm_analytics.simulation_team_aliases a
        USING stale_aliases d
        WHERE a.campaign_id = d.campaign_id
          AND a.alias_team_id = d.alias_team_id
        """,
        (campaign_id, campaign_id, campaign_id, campaign_id),
    )
    pruned = max(cursor.rowcount, 0)

    return {"campaign": campaign_id, "upserted": upserted, "pruned": pruned}
