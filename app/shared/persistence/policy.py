"""Explicit storage settings consumed by adapters; no product defaults."""

from dataclasses import dataclass


@dataclass(frozen=True)
class RepositoryPolicy:
    immutable_collections: frozenset[str]
    schema_version: int
    application_id: int
    operation_collection: str | None = None
    session_collection: str | None = None
    confirmation_collection: str | None = None


@dataclass(frozen=True)
class CheckpointPolicy:
    default_namespace: str
    schema_version: int
