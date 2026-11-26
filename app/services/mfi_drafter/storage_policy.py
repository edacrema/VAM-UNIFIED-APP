"""MFI storage contract; physical SQL enforcement remains in the local adapter."""

from typing import Protocol

from app.shared.persistence.policy import CheckpointPolicy, RepositoryPolicy
from app.shared.persistence.ports import Repository

STORAGE_POLICY = RepositoryPolicy(
    immutable_collections=frozenset(
        {
            "revisions",
            "confirmations",
            "evidence",
            "validated_inputs",
            "operation_results",
            "artifacts",
        }
    ),
    schema_version=1,
    application_id=0x4D464932,
    operation_collection="operations",
    session_collection="sessions",
    confirmation_collection="confirmations",
)
CHECKPOINT_POLICY = CheckpointPolicy(default_namespace="mfi-preparation-v1", schema_version=1)

# These are the named physical constraints of the existing SQLite schema.
# They are not a configurable SQL-generation framework.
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
    """MFI collection constraints plus the application session-list projection."""

    def list_sessions(self, cursor: str | None, limit: int) -> tuple[list[dict], str | None]: ...
