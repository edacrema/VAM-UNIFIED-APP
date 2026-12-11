"""Deterministic UUID5 identities, canonical SHA-256 digests, and credential redaction."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

_SECRET_PATTERN = re.compile(
    r"(?i)\b(api[_-]?key|token|secret|password|authorization|bearer)\s*([=:])\s*([^\s,;\"']+)"
)


def canonical_sha256(value: Any) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def evidence_manifest_uuid(session_id: UUID, confirmed_version: int) -> UUID:
    return uuid5(NAMESPACE_URL, f"so:{session_id}:evidence-manifest:v{confirmed_version}")


def signal_source_uuid(session_id: UUID, evidence_id: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"so:{session_id}:signal:{evidence_id}")


def regional_unit_uuid(session_id: UUID) -> UUID:
    return uuid5(NAMESPACE_URL, f"so:{session_id}:unit:regional_outlook")


def review_uuid(session_id: UUID, unit_id: UUID, revision_id: UUID) -> UUID:
    return uuid5(NAMESPACE_URL, f"so:{session_id}:review:{unit_id}:{revision_id}")


def confirmation_uuid(session_id: UUID, unit_id: UUID, request_id: UUID) -> UUID:
    return uuid5(NAMESPACE_URL, f"so:{session_id}:confirm:{unit_id}:{request_id}")


def redact_secrets(message: str) -> str:
    if not message:
        return ""
    redacted = _SECRET_PATTERN.sub(r"\1\2[redacted]", message)
    redacted = re.sub(r"\bAIza[0-9A-Za-z_-]{10,}\b", "[redacted]", redacted)
    redacted = re.sub(r"\bsk-[0-9A-Za-z_-]{10,}\b", "[redacted]", redacted)
    redacted = re.sub(r"\bya29\.[0-9A-Za-z._-]+\b", "[redacted]", redacted)
    return redacted[:2000]
