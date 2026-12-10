"""SQLite domain authority. JSON records preserve neutral, versioned schemas."""

import json
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from app.shared.persistence.policy import RepositoryPolicy
from app.shared.persistence.ports import ArtifactStore, StorageConflict, StorageError

_COLLECTION_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")

MIGRATIONS = {
    1: (
        "CREATE TABLE records (collection TEXT NOT NULL, id TEXT NOT NULL, session_id TEXT, revision INTEGER NOT NULL CHECK(revision >= 0), immutable INTEGER NOT NULL CHECK(immutable IN (0,1)), value TEXT NOT NULL CHECK(json_valid(value)), PRIMARY KEY(collection,id))",
        "CREATE INDEX session_records ON records(collection,session_id,id)",
        "CREATE UNIQUE INDEX active_operation ON records(session_id) WHERE collection='operations' AND json_extract(value,'$.status') IN ('pending','running')",
        "CREATE UNIQUE INDEX confirmation_request ON records(session_id,json_extract(value,'$.request_id')) WHERE collection='confirmations'",
        "CREATE TRIGGER operation_session BEFORE INSERT ON records WHEN NEW.collection='operations' AND NOT EXISTS(SELECT 1 FROM records WHERE collection='sessions' AND id=NEW.session_id) BEGIN SELECT RAISE(ABORT,'missing session'); END",
        "CREATE TABLE commands (namespace TEXT NOT NULL, request_id TEXT NOT NULL, fingerprint TEXT NOT NULL CHECK(length(fingerprint)=64), intent TEXT NOT NULL CHECK(json_valid(intent)), outcome TEXT NOT NULL CHECK(json_valid(outcome)), PRIMARY KEY(namespace,request_id))",
        "CREATE TRIGGER immutable_update BEFORE UPDATE ON records WHEN OLD.immutable=1 BEGIN SELECT RAISE(ABORT,'immutable record'); END",
        "CREATE TRIGGER immutable_delete BEFORE DELETE ON records WHEN OLD.immutable=1 BEGIN SELECT RAISE(ABORT,'immutable record'); END",
        "CREATE TRIGGER command_update BEFORE UPDATE ON commands BEGIN SELECT RAISE(ABORT,'immutable command'); END",
        "CREATE TRIGGER command_delete BEFORE DELETE ON commands BEGIN SELECT RAISE(ABORT,'immutable command'); END",
    )
}


def _validate_collection_name(name: str | None) -> str | None:
    if name is None:
        return None
    if not _COLLECTION_RE.fullmatch(name):
        raise ValueError(f"Invalid SQLite policy collection identifier: {name!r}")
    return name


def _migration_statements(version: int, policy: RepositoryPolicy) -> tuple[str, ...]:
    if version != 1:
        return MIGRATIONS[version]
    op_col = _validate_collection_name(policy.operation_collection)
    conf_col = _validate_collection_name(policy.confirmation_collection)
    sess_col = _validate_collection_name(policy.session_collection)
    statements: list[str] = [
        "CREATE TABLE records (collection TEXT NOT NULL, id TEXT NOT NULL, session_id TEXT, revision INTEGER NOT NULL CHECK(revision >= 0), immutable INTEGER NOT NULL CHECK(immutable IN (0,1)), value TEXT NOT NULL CHECK(json_valid(value)), PRIMARY KEY(collection,id))",
        "CREATE INDEX session_records ON records(collection,session_id,id)",
    ]
    if op_col:
        statements.append(
            f"CREATE UNIQUE INDEX active_operation ON records(session_id) WHERE collection='{op_col}' AND json_extract(value,'$.status') IN ('pending','running')"
        )
    if conf_col:
        statements.append(
            f"CREATE UNIQUE INDEX confirmation_request ON records(session_id,json_extract(value,'$.request_id')) WHERE collection='{conf_col}'"
        )
    if op_col and sess_col:
        statements.append(
            f"CREATE TRIGGER operation_session BEFORE INSERT ON records WHEN NEW.collection='{op_col}' AND NOT EXISTS(SELECT 1 FROM records WHERE collection='{sess_col}' AND id=NEW.session_id) BEGIN SELECT RAISE(ABORT,'missing session'); END"
        )
    statements.extend(
        (
            "CREATE TABLE commands (namespace TEXT NOT NULL, request_id TEXT NOT NULL, fingerprint TEXT NOT NULL CHECK(length(fingerprint)=64), intent TEXT NOT NULL CHECK(json_valid(intent)), outcome TEXT NOT NULL CHECK(json_valid(outcome)), PRIMARY KEY(namespace,request_id))",
            "CREATE TRIGGER immutable_update BEFORE UPDATE ON records WHEN OLD.immutable=1 BEGIN SELECT RAISE(ABORT,'immutable record'); END",
            "CREATE TRIGGER immutable_delete BEFORE DELETE ON records WHEN OLD.immutable=1 BEGIN SELECT RAISE(ABORT,'immutable record'); END",
            "CREATE TRIGGER command_update BEFORE UPDATE ON commands BEGIN SELECT RAISE(ABORT,'immutable command'); END",
            "CREATE TRIGGER command_delete BEFORE DELETE ON commands BEGIN SELECT RAISE(ABORT,'immutable command'); END",
        )
    )
    return tuple(statements)


def encode(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


class SQLiteTransaction:
    def __init__(
        self, connection: sqlite3.Connection, artifacts: ArtifactStore, policy: RepositoryPolicy
    ):
        self.connection, self.artifacts = connection, artifacts
        self.policy = policy

    def get(self, collection, identity):
        row = self.connection.execute(
            "SELECT value FROM records WHERE collection=? AND id=?", (collection, str(identity))
        ).fetchone()
        return json.loads(row[0]) if row else None

    def put(self, collection, identity, value, *, immutable=False, expected=None):
        if collection in self.policy.immutable_collections:
            immutable = True
        old = self.get(collection, identity)
        if expected is None and old is not None:
            raise StorageConflict("record_exists")
        if expected is not None and (old is None or old.get("revision", 0) != expected):
            raise StorageConflict("stale_revision")
        if old is not None and value.get("revision", 0) != expected + 1:
            raise StorageConflict("revision_must_increment")
        self.artifacts.verify_references(value)
        args = (
            value.get("session_id"),
            value.get("revision", 0),
            int(immutable),
            encode(value),
            collection,
            str(identity),
        )
        if old is None:
            self.connection.execute(
                "INSERT INTO records(session_id,revision,immutable,value,collection,id) VALUES(?,?,?,?,?,?)",
                args,
            )
        else:
            self.connection.execute(
                "UPDATE records SET session_id=?,revision=?,immutable=?,value=? WHERE collection=? AND id=?",
                args,
            )

    def scan(self, collection, *, session_id=None, after="", limit=100):
        if not 1 <= limit <= 100:
            raise ValueError("Read limit must be 1..100")
        sql = "SELECT value FROM records WHERE collection=? AND id>?"
        args = [collection, after]
        if session_id is not None:
            sql += " AND session_id=?"
            args.append(str(session_id))
        rows = self.connection.execute(sql + " ORDER BY id LIMIT ?", (*args, limit)).fetchall()
        return [json.loads(row[0]) for row in rows]


class SQLiteRepository:
    def __init__(self, path: Path, artifacts: ArtifactStore, *, policy: RepositoryPolicy):
        self.path, self.artifacts = path.resolve(), artifacts
        self.policy = policy
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.migrate()

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        return db

    def migrate(self):
        db = self.connect()
        try:
            try:
                db.execute("BEGIN EXCLUSIVE")
                version = db.execute("PRAGMA user_version").fetchone()[0]
                application = db.execute("PRAGMA application_id").fetchone()[0]
                tables = db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                if (
                    version > self.policy.schema_version
                    or application not in (0, self.policy.application_id)
                    or (version == 0 and tables)
                    or (version > 0 and application != self.policy.application_id)
                ):
                    raise StorageError(
                        "Incompatible domain database; restore a compatible backup or use the matching application. Never delete/recreate it."
                    )
                for next_version in range(version + 1, self.policy.schema_version + 1):
                    for sql in _migration_statements(next_version, self.policy):
                        db.execute(sql)
                    db.execute(f"PRAGMA user_version={next_version}")
                db.execute(f"PRAGMA application_id={self.policy.application_id}")
                db.commit()
                db.execute("PRAGMA journal_mode=WAL")
            except Exception:
                db.rollback()
                raise
        finally:
            db.close()

    @contextmanager
    def transaction(self, *, artifact_scope=None):
        db = None
        try:
            db = self.connect()
            db.execute("BEGIN IMMEDIATE")
            yield SQLiteTransaction(db, self.artifacts, self.policy)
            db.commit()
        except sqlite3.IntegrityError as error:
            if db:
                db.rollback()
            raise StorageConflict("constraint_conflict") from error
        except sqlite3.Error as error:
            if db:
                db.rollback()
            raise StorageError("Database transaction failed") from error
        except BaseException:
            if db:
                db.rollback()
            raise
        finally:
            if db:
                db.close()

    def read(self, collection, record_id):
        with self.transaction() as tx:
            return tx.get(collection, record_id)

    def list_sessions(self, cursor, limit):
        collection = self.policy.session_collection or "sessions"
        with self.transaction() as tx:
            values = tx.scan(collection, after=cursor or "", limit=limit)
        return values, values[-1]["session_id"] if len(values) == limit else None

    def command(self, namespace, request_id, fingerprint, intent, accept, *, artifact_scope=None):
        with self.transaction() as tx:
            prior = tx.connection.execute(
                "SELECT fingerprint,outcome FROM commands WHERE namespace=? AND request_id=?",
                (namespace, str(request_id)),
            ).fetchone()
            if prior:
                if prior[0] != fingerprint:
                    raise StorageConflict("idempotency_conflict")
                outcome = json.loads(prior[1])
                self.artifacts.verify_references(outcome)
                return outcome, True
            outcome = accept(tx)
            tx.connection.execute(
                "INSERT INTO commands VALUES(?,?,?,?,?)",
                (namespace, str(request_id), fingerprint, encode(intent), encode(outcome)),
            )
            return outcome, False
