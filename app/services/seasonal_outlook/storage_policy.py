"""Seasonal Outlook HITL 2.0 storage contract; physical SQL enforcement remains in adapters."""

from __future__ import annotations

from typing import Protocol

from app.shared.persistence.policy import CheckpointPolicy, RepositoryPolicy
from app.shared.persistence.ports import Repository

SO_APPLICATION_ID = 0x534F3230  # "SO20"
ARTIFACT_ID_PREFIX = "so"
STRUCTURED_SCHEMA_NAME = "so_structured_output"

PREPARATION_NAMESPACE = "so-preparation-v1"
FULL_REVIEW_NAMESPACE = "so-full-review-v1"
SO_NAMESPACES: tuple[str, ...] = (
    PREPARATION_NAMESPACE,
    FULL_REVIEW_NAMESPACE,
)

STORAGE_POLICY = RepositoryPolicy(
    immutable_collections=frozenset(
        {
            "evidence_versions",
            "evidence_confirmations",
            "evidence",
            "revisions",
            "confirmations",
            "operation_results",
            "artifacts",
            "revision_artifacts",
            "report_inputs",
            "report_snapshots",
            "report_exports",
        }
    ),
    schema_version=1,
    application_id=SO_APPLICATION_ID,
    operation_collection="operations",
    session_collection="sessions",
    confirmation_collection="confirmations",
)

CHECKPOINT_POLICY = CheckpointPolicy(
    default_namespace=PREPARATION_NAMESPACE,
    schema_version=1,
)


class SessionRepository(Repository, Protocol):
    """Seasonal Outlook collection constraints plus session-list pagination."""

    def list_sessions(
        self, cursor: str | None, limit: int
    ) -> tuple[list[dict], str | None]: ...
