"""Market Bulletin HITL storage contract; physical SQL enforcement remains in adapters."""

from __future__ import annotations

from typing import Protocol

from app.shared.persistence.policy import CheckpointPolicy, RepositoryPolicy
from app.shared.persistence.ports import Repository

MB_APPLICATION_ID = 0x4D423230  # "MB20"
ARTIFACT_ID_PREFIX = "mb"
STRUCTURED_SCHEMA_NAME = "mb_structured_output"

PREPARATION_NAMESPACE = "mb-preparation-v1"
FULL_REVIEW_NAMESPACE = "mb-full-review-v1"
MB_NAMESPACES: tuple[str, ...] = (
    PREPARATION_NAMESPACE,
    FULL_REVIEW_NAMESPACE,
)

STORAGE_POLICY = RepositoryPolicy(
    immutable_collections=frozenset(
        {
            "revisions",
            "confirmations",
            "evidence",
            "validated_scopes",
            "operation_results",
            "artifacts",
        }
    ),
    schema_version=1,
    application_id=MB_APPLICATION_ID,
    operation_collection="operations",
    session_collection="sessions",
    confirmation_collection="confirmations",
)

CHECKPOINT_POLICY = CheckpointPolicy(
    default_namespace=PREPARATION_NAMESPACE,
    schema_version=1,
)

STORAGE_CONSTRAINTS = {
    "active_operation": "one pending/running operation per session",
    "confirmation_request": "unique confirmation request within a session",
    "operation_session": "inserted operation must reference an existing session",
    "immutable_update": "immutable records cannot be updated",
    "immutable_delete": "immutable records cannot be deleted",
    "command_update": "ledger entries cannot be updated",
    "command_delete": "ledger entries cannot be deleted",
}


class SessionRepository(Repository, Protocol):
    """Market Bulletin collection constraints plus session-list pagination."""

    def list_sessions(
        self, cursor: str | None, limit: int
    ) -> tuple[list[dict], str | None]: ...
