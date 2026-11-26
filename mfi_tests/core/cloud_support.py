"""Synthetic-only transport and composition. Never imported by production code."""

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.shared.infrastructure.gcp.prototype import PrototypePersistence
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.persistence.ports import StorageError

NAMESPACES = (
    "mfi-preparation-v1",
    "mfi-preparation-v3",
    "mfi-review-slice-v1",
    "mfi-full-review-v1",
)


class ControlledObjectTransport:
    """Local durable object emulator: real SQLite CAS; explicitly NOT GCS/IAM."""

    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS objects "
                "(id TEXT PRIMARY KEY, bytes BLOB NOT NULL, mime TEXT, generation INTEGER NOT NULL)"
            )
        self.closed = False

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            with db:
                yield db
        finally:
            db.close()

    def create(self, identity, content, mime_type):
        with self.connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO objects VALUES(?,?,?,1)", (identity, content, mime_type)
            )

    def read(self, identity, generation, size):
        with self.connect() as db:
            row = db.execute(
                "SELECT bytes,generation FROM objects WHERE id=?", (identity,)
            ).fetchone()
        if row is None or (generation is not None and str(row[1]) != generation):
            raise StorageError("Controlled object missing or generation changed")
        return row[0], str(row[1])

    def damage(self, ref, content):
        with self.connect() as db:
            if content is None:
                db.execute("DELETE FROM objects WHERE id=?", (str(ref.artifact_id),))
            else:
                db.execute(
                    "UPDATE objects SET bytes=?,generation=generation+1 WHERE id=?",
                    (content, str(ref.artifact_id)),
                )

    def close(self):
        self.closed = True


def pg_config(schema):
    dsn = os.environ.get("MFI_TEST_POSTGRES_DSN")
    if not dsn:
        raise RuntimeError(
            "Prerequisite missing: explicit MFI_TEST_POSTGRES_DSN for real PostgreSQL"
        )
    return PostgresConfig(dsn=dsn, schema=schema)


def persistence(root, schema, *, migrate=False):
    return PrototypePersistence(
        pg_config(schema),
        ControlledObjectTransport(Path(root) / "objects.sqlite"),
        storage_policy=STORAGE_POLICY,
        checkpoint_policy=CHECKPOINT_POLICY,
        namespaces=NAMESPACES,
        migrate=migrate,
    )


def runtime(root, schema, *, migrate=False):
    from draft_model import DraftModel

    from app.bootstrap import compose_persistence_prototype

    return compose_persistence_prototype(
        pg_config(schema),
        ControlledObjectTransport(Path(root) / "objects.sqlite"),
        model=DraftModel(root=Path(root)),
        sources={name: EmptySource() for name in ("reliefweb", "seerist")},
        migrate=migrate,
    )


class EmptySource:
    timeout = 1
    page_size = 8
    configuration = {"synthetic": True}
    before_request = None

    def fetch(self, **kwargs):
        if self.before_request:
            self.before_request(self.timeout)
        return ()

    def close(self):
        pass
