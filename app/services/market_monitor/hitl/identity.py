"""Deterministic UUID5 and SHA-256 identity helpers for Market Bulletin HITL."""

from __future__ import annotations

import hashlib
import json
import math
import re
import unicodedata
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from app.services.market_monitor.hitl.storage_policy import ARTIFACT_ID_PREFIX

MB_NAMESPACE = uuid5(NAMESPACE_URL, "https://vam.wfp.org/hitl/market-bulletin/v1")
FROZEN_EVIDENCE_SEED = "mb-frozen-evidence-v1"


def _reject_nonfinite(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"Non-finite float is forbidden in canonical JSON: {value!r}")
    if isinstance(value, dict):
        return {str(k): _reject_nonfinite(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_reject_nonfinite(v) for v in value]
    return value


def canonical_json_bytes(value: Any) -> bytes:
    """Serialize any JSON-compatible structure deterministically, failing closed on NaN/Inf."""
    checked = _reject_nonfinite(value)
    return json.dumps(
        checked,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def canonical_sha256(value: Any) -> str:
    """Return the hex SHA-256 digest of a canonically serialized JSON structure."""
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def artifact_uuid(sha256_hex: str) -> UUID:
    """Deterministic content-addressed artifact UUID matching `id_prefix='mb'`."""
    digest = str(sha256_hex or "").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError(f"Invalid SHA-256 hex digest: {sha256_hex!r}")
    return uuid5(NAMESPACE_URL, f"{ARTIFACT_ID_PREFIX}:sha256:{digest}")


def validated_scope_uuid(request_id: UUID) -> UUID:
    """Deterministic `validated_scopes` record identity for idempotent scope validation."""
    return uuid5(MB_NAMESPACE, f"validated-scope:{request_id}")


def session_uuid(request_id: UUID, validated_scope_id: UUID) -> UUID:
    """Deterministic session UUID derived from command request_id and validated scope."""
    return uuid5(MB_NAMESPACE, f"session:{request_id}:{validated_scope_id}")


def evidence_version_uuid(session_id: UUID) -> UUID:
    """Deterministic frozen evidence manifest UUID for a session."""
    return uuid5(session_id, FROZEN_EVIDENCE_SEED)


def unit_uuid(session_id: UUID, section_id: str) -> UUID:
    """Deterministic ReviewUnit UUID for a section within a session."""
    cleaned = str(section_id or "").strip()
    if not cleaned:
        raise ValueError("section_id must be non-empty")
    return uuid5(session_id, cleaned)


def operation_uuid(session_id: UUID, request_id: UUID, kind: str) -> UUID:
    """Deterministic operation UUID for an idempotent command on a session."""
    cleaned = str(kind or "").strip()
    if not cleaned:
        raise ValueError("operation kind must be non-empty")
    return uuid5(MB_NAMESPACE, f"operation:{session_id}:{cleaned}:{request_id}")


def confirmation_uuid(session_id: UUID, unit_id: UUID, request_id: UUID) -> UUID:
    """Deterministic confirmation event UUID."""
    return uuid5(MB_NAMESPACE, f"confirmation:{session_id}:{unit_id}:{request_id}")


def normalized_slug(value: str) -> str:
    """ASCII snake_case slug for analytical fact identifiers and chart IDs."""
    normalized = unicodedata.normalize("NFKD", str(value))
    ascii_value = normalized.encode("ascii", "ignore").decode("ascii").casefold()
    slug = re.sub(r"[^a-z0-9]+", "_", ascii_value).strip("_")
    return slug or "unnamed"


def context_token(value: str) -> str:
    """Collision-resistant normalized context token (`{slug}_{8hex}`)."""
    normalized = unicodedata.normalize("NFKC", str(value)).strip()
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:8]
    return f"{normalized_slug(normalized)}_{digest}"
