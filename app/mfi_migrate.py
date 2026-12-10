"""Explicit owner-only migrations/preflight; no objects or model calls."""

import re

from psycopg import sql

from app.hitl_runtime import HitlServiceSpec, mfi_service_spec
from app.shared.infrastructure.env import service_env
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


def database_command(environment, *, migrate, spec: HitlServiceSpec | None = None):
    active_spec = spec or mfi_service_spec()
    prefix = active_spec.env_prefix
    dsn_key = "MIGRATION_DSN" if migrate else "POSTGRES_DSN"
    dsn = service_env(environment, prefix, dsn_key)
    schema = service_env(environment, prefix, "POSTGRES_SCHEMA")
    if not dsn or not schema:
        raise ValueError("Explicit database role DSN and schema required")
    config = PostgresConfig(dsn, schema)
    repository = PostgresRepository(
        config, NoArtifactIO(), policy=active_spec.storage_policy, migrate=migrate
    )
    try:
        PostgresCheckpoints(
            repository,
            policy=active_spec.checkpoint_policy,
            namespaces=active_spec.namespaces,
            migrate=migrate,
        )
        PostgresOutbox(repository, migrate=migrate)
        runtime_role = service_env(environment, prefix, "RUNTIME_DB_USER").strip()
        if migrate and runtime_role:
            all_schemas = (
                config.schema,
                *(physical_schema(config.schema, ns) for ns in active_spec.namespaces),
            )
            _grant_runtime_role(repository, all_schemas, runtime_role)
    finally:
        repository.close()
