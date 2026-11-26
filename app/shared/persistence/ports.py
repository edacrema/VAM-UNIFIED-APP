"""Neutral transactional record, artifact and checkpoint capabilities."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from langgraph.checkpoint.base import BaseCheckpointSaver

from app.shared.types import ArtifactRef


class StorageError(RuntimeError):
    pass


class StorageConflict(StorageError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class ArtifactScope:
    """Records whose artifacts may be used by a transaction, plus new uploads.

    Adapters may use this hint to verify bytes before taking a database lock.
    A session includes its published artifact associations. Explicit records
    also cover inputs which have not yet been assigned to a session.
    """

    session_id: str | None = None
    records: tuple[tuple[str, str], ...] = ()
    include_new: bool = True


class Transaction(Protocol):
    """Atomic snapshot with read-your-writes, including scans.

    expected=None creates only; updates compare the current revision and require
    exactly expected+1. immutable rows cannot be updated. Exceptions roll back
    every write. Domain collection constraints are additional, not generic SQL.
    """

    def get(self, collection: str, identity: UUID | str) -> dict | None: ...
    def put(
        self,
        collection: str,
        identity: UUID | str,
        value: dict,
        *,
        immutable: bool = False,
        expected: int | None = None,
    ) -> None: ...
    def scan(
        self,
        collection: str,
        *,
        session_id: UUID | str | None = None,
        after: str = "",
        limit: int = 100,
    ) -> list[dict]:
        """Lexical identity order, exclusive after cursor, limit 1..100."""
        ...


class Repository(Protocol):
    """Durable JSON records and an immutable namespaced command ledger.

    command commits accept's writes and outcome together, or rolls both back.
    Matching fingerprints replay before invoking accept; mismatches conflict.
    The caller computes the canonical fingerprint; intent is retained, not hashed
    by this port. Reads do not enforce session ownership: the domain must do so.
    """

    def transaction(
        self, *, artifact_scope: ArtifactScope | None = None
    ) -> AbstractContextManager[Transaction]: ...
    def read(self, collection: str, record_id: UUID | str) -> dict | None: ...
    def command(
        self,
        namespace: str,
        request_id: UUID,
        fingerprint: str,
        intent: dict,
        accept: Callable[[Transaction], dict],
        *,
        artifact_scope: ArtifactScope | None = None,
    ) -> tuple[dict, bool]: ...


class ArtifactStore(Protocol):
    def put_immutable(self, content: bytes, mime_type: str) -> ArtifactRef: ...
    def read_verified(self, artifact: ArtifactRef) -> bytes: ...
    def verify_references(self, value: object) -> None:
        """Recursively verify artifact-shaped mappings in dict/list/tuple values."""
        ...


@dataclass(frozen=True)
class CheckpointOwner:
    session_id: str
    validate: Callable[[Transaction], object]


class CheckpointFactory(Protocol):
    def open(
        self, namespace: str | None = None, *, owner: CheckpointOwner | None = None
    ) -> AbstractContextManager[BaseCheckpointSaver]:
        """Durable saver; thread_id is the session UUID, separate from domain records."""
        ...
