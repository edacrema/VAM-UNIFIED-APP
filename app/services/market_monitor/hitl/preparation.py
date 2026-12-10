"""Partial analytical preparation records and session-scoped artifact publication helpers."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl.identity import canonical_json_bytes
from app.services.market_monitor.hitl.schemas import (
    AnalyticalPreparation,
    FigureList,
    NumericalArtifact,
    PreparedFigure,
)
from app.shared.persistence.ports import ArtifactStore
from app.shared.persistence.records import record
from app.shared.types import ArtifactRef


def json_artifact(artifacts: ArtifactStore, value: Any) -> ArtifactRef:
    """Persist a canonical JSON structure as an immutable `application/json` artifact."""
    return artifacts.put_immutable(canonical_json_bytes(value), "application/json")


def read_json(artifacts: ArtifactStore, reference: ArtifactRef | Mapping[str, Any]) -> Any:
    """Verify and parse an immutable JSON artifact."""
    validated = (
        reference
        if isinstance(reference, ArtifactRef)
        else ArtifactRef.model_validate(reference)
    )
    return json.loads(artifacts.read_verified(validated).decode("utf-8"))


def publish_artifact(tx: Any, session_id: UUID | str, reference: ArtifactRef) -> None:
    """Authorize session-scoped user download for a verified artifact.

    Must ONLY be called for user-facing downloadable artifacts (figure PNGs,
    figure `input_data`/metadata JSONs, `basket_definitions_table`, 5 numerical
    CSV/JSON tables, and verified DOCX exports) — never for server-only
    `text/plain` article bodies.
    """
    identity = f"{session_id}:{reference.artifact_id}"
    if tx.get("artifacts", identity) is None:
        tx.put(
            "artifacts",
            identity,
            {"session_id": str(session_id), "artifact": record(reference)},
            immutable=True,
        )


__all__ = [
    "AnalyticalPreparation",
    "FigureList",
    "NumericalArtifact",
    "PreparedFigure",
    "json_artifact",
    "publish_artifact",
    "read_json",
]
