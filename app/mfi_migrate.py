"""Explicit owner-only migrations/preflight; no objects or model calls."""

from app.execution_server import NAMESPACES
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.shared.infrastructure.postgres.checkpoints import PostgresCheckpoints
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.infrastructure.postgres.outbox import PostgresOutbox
from app.shared.infrastructure.postgres.repository import PostgresRepository


class NoArtifactIO:
    generation_lookup = None

    def __getattr__(self, name):
        raise RuntimeError("Migration/preflight must not access domain artifacts")


def database_command(environment, *, migrate):
    key = "MFI_MIGRATION_DSN" if migrate else "MFI_POSTGRES_DSN"
    if not environment.get(key) or not environment.get("MFI_POSTGRES_SCHEMA"):
        raise ValueError("Explicit database role DSN and schema required")
    config = PostgresConfig(environment[key], environment["MFI_POSTGRES_SCHEMA"])
    repository = PostgresRepository(config, NoArtifactIO(), policy=STORAGE_POLICY, migrate=migrate)
    try:
        PostgresCheckpoints(
            repository, policy=CHECKPOINT_POLICY, namespaces=NAMESPACES, migrate=migrate
        )
        PostgresOutbox(repository, migrate=migrate)
    finally:
        repository.close()
