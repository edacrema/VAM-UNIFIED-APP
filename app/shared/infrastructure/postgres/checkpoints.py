"""Supported saver with schema isolation and transactional domain fencing.

Every write goes through _cursor(pipeline=True). We deliberately use a normal
transaction instead of pipelining: the ownership checks and all writes share its
connection and commit. No SQL transaction spans a graph node or model request.
"""

import hashlib
import importlib.metadata
import re
import time
from contextlib import contextmanager

import psycopg
from langgraph.checkpoint.postgres import PostgresSaver
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.shared.infrastructure.postgres.database import lock_id
from app.shared.infrastructure.postgres.repository import PostgresTransaction
from app.shared.persistence.ports import StorageConflict, StorageError


def physical_schema(root, namespace):
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", namespace):
        raise ValueError("Invalid checkpoint namespace")
    return root + "_cp1_" + hashlib.sha256(namespace.encode()).hexdigest()[:16]


def versions():
    return {
        p: importlib.metadata.version(p)
        for p in ("langgraph", "langgraph-checkpoint", "langgraph-checkpoint-postgres", "psycopg")
    }


class FencedPostgresSaver(PostgresSaver):
    def __init__(self, conn, repository, owner):
        super().__init__(conn)
        self.repository, self.owner, self.broken = repository, owner, False

    def _identity(self, config):
        if self.owner is None or str(config["configurable"]["thread_id"]) != self.owner.session_id:
            raise StorageConflict("ownership_lost")

    def put(self, config, checkpoint, metadata, new_versions):
        self._identity(config)
        return super().put(config, checkpoint, metadata, new_versions)

    def put_writes(self, config, writes, task_id, task_path=""):
        self._identity(config)
        return super().put_writes(config, writes, task_id, task_path)

    def delete_thread(self, thread_id):
        raise StorageError("Checkpoint deletion is not supported by the prototype")

    @contextmanager
    def _cursor(self, *, pipeline=False):
        if self.broken:
            raise StorageConflict("ownership_lost")
        try:
            with self.lock, self.conn.transaction():
                if pipeline:
                    if self.owner is None:
                        raise StorageConflict("ownership_lost")
                    self.repository.database.lock(self.conn)
                    # Domain tables are qualified through a temporary search path.
                    cp_schema = self.conn.execute("SELECT current_schema() AS s").fetchone()["s"]

                    def validate():
                        self.conn.execute(
                            sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                                sql.Identifier(self.repository.database.config.schema)
                            )
                        )
                        self.owner.validate(
                            PostgresTransaction(
                                self.conn, self.repository.artifacts, self.repository.policy
                            )
                        )
                        self.conn.execute(
                            sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                                sql.Identifier(cp_schema)
                            )
                        )

                    validate()
                with self.conn.cursor(binary=True, row_factory=dict_row) as cur:
                    yield cur
                if pipeline:
                    validate()
        except psycopg.Error:
            self.broken = True
            raise StorageError(
                "PostgreSQL checkpoint connection failed; saver is invalid"
            ) from None


class PostgresCheckpoints:
    def __init__(self, repository, *, policy, namespaces, migrate=False):
        self.repository, self.policy = repository, policy
        self.namespaces = tuple(namespaces)
        if policy.default_namespace not in self.namespaces:
            raise ValueError("Default checkpoint namespace must be explicitly registered")
        self.mapping = {
            n: physical_schema(repository.database.config.schema, n) for n in self.namespaces
        }
        for namespace in self.namespaces:
            self.initialize(namespace, migrate=migrate)

    def initialize(self, namespace, *, migrate):
        db, schema = self.repository.database, self.mapping[namespace]
        with db.connection(schema) as conn:
            # Saver.setup has concurrent index DDL: session lock, autocommit, no
            # enclosing transaction. A crash releases the lock; setup is resumable.
            key = lock_id(schema, "migration")
            # A blocking SELECT pg_advisory_lock itself holds a snapshot.
            # CREATE INDEX CONCURRENTLY can wait for that snapshot and deadlock
            # against its advisory-lock waiter. Each try finishes in autocommit.
            deadline = time.monotonic() + db.config.timeout_seconds
            while not conn.execute(
                "SELECT pg_try_advisory_lock(%s) AS acquired", (key,)
            ).fetchone()["acquired"]:
                if time.monotonic() >= deadline:
                    raise StorageError("Checkpoint migration lock timeout")
                time.sleep(0.02)
            try:
                exists = conn.execute(
                    "SELECT 1 FROM pg_namespace WHERE nspname=%s", (schema,)
                ).fetchone()
                if not exists:
                    if not migrate:
                        raise StorageError("Checkpoint schema requires explicit migration")
                    conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
                    conn.execute(
                        sql.SQL("SET search_path TO {}, pg_catalog").format(sql.Identifier(schema))
                    )
                    conn.execute(
                        "CREATE TABLE compatibility (singleton boolean PRIMARY KEY CHECK(singleton), manifest jsonb NOT NULL)"
                    )
                    conn.execute(
                        "INSERT INTO compatibility VALUES(true,%s)",
                        (
                            Jsonb(
                                {
                                    "mapping": 1,
                                    "namespace": namespace,
                                    "schema_version": self.policy.schema_version,
                                    "packages": versions(),
                                }
                            ),
                        ),
                    )
                tables = conn.execute(
                    "SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name='compatibility'",
                    (schema,),
                ).fetchone()
                if not tables:
                    raise StorageError("Unknown checkpoint schema")
                manifest = conn.execute("SELECT manifest FROM compatibility").fetchall()
                expected = {
                    "mapping": 1,
                    "namespace": namespace,
                    "schema_version": self.policy.schema_version,
                    "packages": versions(),
                }
                if manifest != [{"manifest": expected}]:
                    raise StorageError("Incompatible checkpoint mapping or package versions")
                if migrate:
                    PostgresSaver(conn).setup()
                migrations = conn.execute(
                    "SELECT v FROM checkpoint_migrations ORDER BY v"
                ).fetchall()
                if [row["v"] for row in migrations] != list(range(len(PostgresSaver.MIGRATIONS))):
                    raise StorageError("Incompatible or incomplete checkpoint migrations")
            finally:
                conn.execute("SELECT pg_advisory_unlock(%s)", (key,))

    @contextmanager
    def open(self, namespace=None, *, owner=None):
        namespace = self.policy.default_namespace if namespace is None else namespace
        if namespace not in self.mapping:
            raise StorageError("Unregistered checkpoint workflow")
        with self.repository.database.connection(self.mapping[namespace]) as conn:
            saver = FencedPostgresSaver(conn, self.repository, owner)
            try:
                yield saver
            finally:
                # An escaped saver can never acquire a new connection or write.
                saver.broken = True
