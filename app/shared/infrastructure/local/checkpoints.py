"""Supported SQLite saver, with a separate file for each versioned graph namespace."""

import importlib.metadata
import re
from contextlib import contextmanager
from pathlib import Path

from langgraph.checkpoint.sqlite import SqliteSaver

from app.shared.persistence.policy import CheckpointPolicy
from app.shared.persistence.ports import StorageError


class SQLiteCheckpoints:
    def __init__(self, root: Path, *, policy: CheckpointPolicy):
        self.root = root.resolve()
        self.policy = policy
        self.root.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def open(self, namespace=None, *, owner=None):
        namespace = self.policy.default_namespace if namespace is None else namespace
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", namespace):
            raise ValueError("Invalid checkpoint namespace")
        with SqliteSaver.from_conn_string(str(self.root / (namespace + ".sqlite"))) as saver:
            version = saver.conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, self.policy.schema_version):
                raise StorageError(
                    "Incompatible checkpoint schema; restore the matching checkpoint/domain backup"
                )
            saver.conn.execute(
                "CREATE TABLE IF NOT EXISTS mfi_compatibility (package TEXT PRIMARY KEY, version TEXT NOT NULL)"
            )
            for package in ("langgraph", "langgraph-checkpoint", "langgraph-checkpoint-sqlite"):
                installed = importlib.metadata.version(package)
                prior = saver.conn.execute(
                    "SELECT version FROM mfi_compatibility WHERE package=?", (package,)
                ).fetchone()
                if prior and prior[0] != installed:
                    raise StorageError(
                        "Checkpoint package versions differ; use the recorded lockfile or an explicitly verified migration"
                    )
                saver.conn.execute(
                    "INSERT OR IGNORE INTO mfi_compatibility VALUES(?,?)", (package, installed)
                )
            saver.conn.execute(f"PRAGMA user_version={self.policy.schema_version}")
            saver.conn.commit()
            saver.conn.execute("PRAGMA synchronous=FULL")
            saver.setup()
            yield saver


def thread_config(session_id):
    return {"configurable": {"thread_id": str(session_id), "checkpoint_ns": ""}}
