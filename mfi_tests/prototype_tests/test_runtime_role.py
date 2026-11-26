"""Migrations belong to owner; the runtime role can work without DDL privileges."""

from uuid import uuid4

import pytest
from cloud_support import NAMESPACES, ControlledObjectTransport
from psycopg import sql
from psycopg.conninfo import make_conninfo

from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.shared.infrastructure.gcp.prototype import PrototypePersistence
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.persistence.ports import StorageError


def test_runtime_has_no_migration_ownership(stores, tmp_path):
    db = stores.repository.database
    role = "mfi_rt_" + uuid4().hex[:16]
    schemas = [db.config.schema, *stores.checkpoints.mapping.values()]
    with db.connection() as conn:
        conn.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
        for schema in schemas:
            conn.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                    sql.Identifier(schema), sql.Identifier(role)
                )
            )
            conn.execute(
                sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
                    sql.Identifier(schema), sql.Identifier(role)
                )
            )
            mutable = (
                ["records"]
                if schema == db.config.schema
                else ["checkpoints", "checkpoint_blobs", "checkpoint_writes"]
            )
            insert_only = ["commands", "artifact_generations"] if schema == db.config.schema else []
            for table in mutable:
                conn.execute(
                    sql.SQL("GRANT INSERT, UPDATE ON {}.{} TO {}").format(
                        sql.Identifier(schema), sql.Identifier(table), sql.Identifier(role)
                    )
                )
            for table in insert_only:
                conn.execute(
                    sql.SQL("GRANT INSERT ON {}.{} TO {}").format(
                        sql.Identifier(schema), sql.Identifier(table), sql.Identifier(role)
                    )
                )
    runtime = None
    try:
        runtime = PrototypePersistence(
            PostgresConfig(make_conninfo(db.config.dsn, user=role), db.config.schema),
            ControlledObjectTransport(tmp_path / "objects.sqlite"),
            storage_policy=STORAGE_POLICY,
            checkpoint_policy=CHECKPOINT_POLICY,
            namespaces=NAMESPACES,
        )
        runtime.repository.command(
            "runtime",
            uuid4(),
            "a" * 64,
            {},
            lambda tx: tx.put("generic", "runtime", {}) or {"ok": True},
        )
        with pytest.raises(StorageError):
            with runtime.repository.database.connection() as conn:
                conn.execute("CREATE TABLE forbidden(id integer)")
        with pytest.raises(StorageError):
            with runtime.repository.database.connection() as conn:
                conn.execute("UPDATE repository_metadata SET version=99")
    finally:
        if runtime:
            runtime.close()
            runtime.close()
        with db.connection() as conn:
            for schema in schemas:
                conn.execute(
                    sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}").format(
                        sql.Identifier(schema), sql.Identifier(role)
                    )
                )
                conn.execute(
                    sql.SQL("REVOKE ALL ON SCHEMA {} FROM {}").format(
                        sql.Identifier(schema), sql.Identifier(role)
                    )
                )
            conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))
