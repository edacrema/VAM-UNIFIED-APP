"""Explicit owner-only migrations/preflight; no objects or model calls."""

import re

from psycopg import sql

from app.execution_server import NAMESPACES
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.shared.infrastructure.postgres.checkpoints import PostgresCheckpoints, physical_schema
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.infrastructure.postgres.outbox import PostgresOutbox
from app.shared.infrastructure.postgres.repository import PostgresRepository


class NoArtifactIO:
    generation_lookup = None

    def __getattr__(self, name):
        raise RuntimeError("Migration/preflight must not access domain artifacts")


def _grant_runtime_role(
    repository: PostgresRepository, schemas: tuple[str, ...], runtime_role: str
) -> None:
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", runtime_role):
        raise ValueError("Invalid runtime database role identifier")
    role_id = sql.Identifier(runtime_role)
    with repository.database.connection() as conn, conn.transaction():
        for target_schema in schemas:
            schema_id = sql.Identifier(target_schema)
            conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema_id, role_id))
            conn.execute(
                sql.SQL(
                    "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {} TO {}"
                ).format(schema_id, role_id)
            )
            conn.execute(
                sql.SQL("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {} TO {}").format(
                    schema_id, role_id
                )
            )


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
        runtime_role = (environment.get("MFI_RUNTIME_DB_USER") or "").strip()
        if migrate and runtime_role:
            all_schemas = (
                config.schema,
                *(physical_schema(config.schema, ns) for ns in NAMESPACES),
            )
            _grant_runtime_role(repository, all_schemas, runtime_role)
    finally:
        repository.close()
