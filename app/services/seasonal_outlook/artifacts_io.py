"""Verified JSON artifact helpers and session-scoped artifact registration."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from app.shared.persistence.ports import ArtifactStore
from app.shared.types import ArtifactRef


def encode_json_bytes(value: Any) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")


def put_json_artifact(artifacts: ArtifactStore, value: Any) -> ArtifactRef:
    return artifacts.put_immutable(encode_json_bytes(value), "application/json")


def read_json_artifact(artifacts: ArtifactStore, ref: ArtifactRef | dict[str, Any]) -> Any:
    validated = ref if isinstance(ref, ArtifactRef) else ArtifactRef.model_validate(ref)
    raw = artifacts.read_verified(validated)
    return json.loads(raw.decode("utf-8"))


def register_session_artifact(
    tx: Any,
    session_id: UUID | str,
    ref: ArtifactRef,
    *,
    kind: str,
    filename: str | None = None,
) -> None:
    artifact_id = str(ref.artifact_id)
    existing = tx.get("artifacts", artifact_id)
    if existing is not None:
        return
    tx.put(
        "artifacts",
        artifact_id,
        {
            "artifact_id": artifact_id,
            "session_id": str(session_id),
            "kind": kind,
            "filename": filename,
            "artifact": ref.model_dump(mode="json"),
        },
        immutable=True,
    )
