"""Serialized transactions, immutable ledger and versioned schema; no callback retry."""

from contextlib import contextmanager, nullcontext
from dataclasses import asdict
from pathlib import Path

from psycopg import sql
from psycopg.types.json import Jsonb

from app.shared.infrastructure.postgres.database import Database, lock_id
from app.shared.persistence.artifact_references import references
from app.shared.persistence.ports import StorageConflict, StorageError


def policy_record(policy):
    return {**asdict(policy), "immutable_collections": sorted(policy.immutable_collections)}


class PostgresTransaction:
    def __init__(self, connection, artifacts, policy):
        self.connection, self.artifacts, self.policy = connection, artifacts, policy

    def get(self, collection, identity):
        row = self.connection.execute(
            "SELECT value FROM records WHERE collection=%s AND id=%s",
            (collection, str(identity)),
        ).fetchone()
        return row["value"] if row else None

    def put(self, collection, identity, value, *, immutable=False, expected=None):
        old = self.get(collection, identity)
        if expected is None and old is not None:
            raise StorageConflict("record_exists")
        if expected is not None and (old is None or old.get("revision", 0) != expected):
            raise StorageConflict("stale_revision")
        if old is not None and value.get("revision", 0) != expected + 1:
            raise StorageConflict("revision_must_increment")
        self.artifacts.verify_references(value)
        immutable = immutable or collection in self.policy.immutable_collections
        args = (
            value.get("session_id"),
            value.get("revision", 0),
            immutable,
            Jsonb(value),
            collection,
            str(identity),
        )
        if old is None:
            self.connection.execute(
                "INSERT INTO records(session_id,revision,immutable,value,collection,id) "
                "VALUES(%s,%s,%s,%s,%s,%s)",
                args,
            )
        else:
            result = self.connection.execute(
                "UPDATE records SET session_id=%s,revision=%s,immutable=%s,value=%s "
                "WHERE collection=%s AND id=%s AND revision=%s",
                (*args, expected),
            )
            if result.rowcount != 1:
                raise StorageConflict("stale_revision")

    def scan(self, collection, *, session_id=None, after="", limit=100):
        if not 1 <= limit <= 100:
            raise ValueError("Read limit must be 1..100")
        query = "SELECT value FROM records WHERE collection=%s AND id>%s"
        args = [collection, after]
        if session_id is not None:
            query += " AND session_id=%s"
            args.append(str(session_id))
        rows = self.connection.execute(query + " ORDER BY id LIMIT %s", (*args, limit)).fetchall()
        return [row["value"] for row in rows]


class PostgresRepository:
    def __init__(self, config, artifacts, *, policy, migrate=False):
        self.database = Database(config)
        self.artifacts, self.policy = artifacts, policy
        try:
            self.initialize(migrate=migrate)
            if hasattr(self.artifacts, "generation_lookup"):
                self.artifacts.generation_lookup = self.artifact_generation
        except BaseException:
            self.close()
            raise

    def initialize(self, *, migrate):
        if self.policy.schema_version != 1:
            raise StorageError("Unsupported repository policy schema")
        db = self.database
        with db.connection() as conn, conn.transaction():
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s)", (lock_id(db.config.schema, "migration"),)
            )
            exists = conn.execute(
                "SELECT 1 FROM pg_namespace WHERE nspname=%s", (db.config.schema,)
            ).fetchone()
            if not exists:
                if not migrate:
                    raise StorageError("PostgreSQL schema requires explicit migration")
                conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(db.config.schema)))
                conn.execute(
                    sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                        sql.Identifier(db.config.schema)
                    )
                )
                conn.execute((Path(__file__).parent / "migrations/001_repository.sql").read_text())
                conn.execute(
                    "INSERT INTO repository_metadata VALUES(true,1,%s)",
                    (Jsonb(policy_record(self.policy)),),
                )
                if self.policy.operation_collection:
                    conn.execute(
                        sql.SQL(
                            "CREATE UNIQUE INDEX active_operation ON records(session_id) "
                            "WHERE collection={} AND value->>'status' IN ('pending','running')"
                        ).format(sql.Literal(self.policy.operation_collection))
                    )
                if self.policy.confirmation_collection:
                    conn.execute(
                        sql.SQL(
                            "CREATE UNIQUE INDEX confirmation_request ON records"
                            "(session_id,(value->>'request_id')) WHERE collection={}"
                        ).format(sql.Literal(self.policy.confirmation_collection))
                    )
            tables = conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=%s "
                "AND table_name='repository_metadata'",
                (db.config.schema,),
            ).fetchone()
            if not tables:
                raise StorageError("Unknown PostgreSQL schema; no automatic adoption")
            meta = conn.execute("SELECT version,policy FROM repository_metadata").fetchall()
            if (
                len(meta) != 1
                or meta[0]["version"] not in (1, 2)
                or meta[0]["policy"] != policy_record(self.policy)
            ):
                raise StorageError("Incompatible PostgreSQL schema or storage policy")

    def _artifact_inputs(self, conn, scope, command_key):
        records = []
        if scope is not None:
            clauses, args = [], []
            if scope.session_id is not None:
                clauses.append("session_id=%s")
                args.append(str(scope.session_id))
            for collection, identity in scope.records:
                clauses.append("(collection=%s AND id=%s)")
                args.extend((collection, str(identity)))
            if clauses:
                records = conn.execute(
                    "SELECT collection,id,value FROM records WHERE "
                    + " OR ".join(clauses)
                    + " ORDER BY collection,id",
                    args,
                ).fetchall()
        command = None
        if command_key:
            command = conn.execute(
                "SELECT fingerprint,outcome FROM commands WHERE namespace=%s AND request_id=%s",
                command_key,
            ).fetchone()
        return {"records": records, "command": command}

    @staticmethod
    def _artifact_catalog(conn, identities=None):
        query = "SELECT reference,generation FROM artifact_generations"
        args = ()
        if identities is not None:
            query += " WHERE artifact_id=ANY(%s)"
            args = (identities,)
        return conn.execute(query + " ORDER BY artifact_id", args).fetchall()

    @contextmanager
    def transaction(self, *, artifact_scope=None, _command_key=None):
        # Only preparation is retried. No callback, model or upload is repeated.
        prepare = hasattr(self.artifacts, "prepare_transaction")
        uploads = (
            self.artifacts.new_references()
            if prepare and artifact_scope is not None and artifact_scope.include_new
            else []
        )
        for _ in range(3):
            scope = nullcontext()
            if prepare:
                with self.database.connection() as conn:
                    inputs = self._artifact_inputs(conn, artifact_scope, _command_key)
                    selected, identities = None, None
                    if artifact_scope is not None:
                        selected = list(references(inputs))
                        selected.extend(uploads)
                        identities = sorted({str(ref.artifact_id) for ref in selected})
                    rows = self._artifact_catalog(conn, identities)
                    self.artifacts.registered(rows)
                scope = self.artifacts.prepare_transaction(rows, selected=selected)
            with scope:
                with self.database.connection() as conn, conn.transaction():
                    self.database.lock(conn)
                    if prepare:
                        if (
                            self._artifact_catalog(conn, identities) != rows
                            or self._artifact_inputs(conn, artifact_scope, _command_key) != inputs
                        ):
                            continue
                    tx = PostgresTransaction(conn, self.artifacts, self.policy)
                    yield tx
                    committed = self._commit_receipts(conn)
                if prepare:
                    self.artifacts.registered(committed)
                return
        raise StorageError("Artifact manifest changed during preparation; callback was not invoked")

    def _commit_receipts(self, conn):
        if not hasattr(self.artifacts, "commit_receipts"):
            return []
        receipts = self.artifacts.commit_receipts()
        for ref, generation in receipts:
            old = conn.execute(
                "SELECT generation,reference FROM artifact_generations WHERE artifact_id=%s",
                (str(ref.artifact_id),),
            ).fetchone()
            if old:
                if old["generation"] != generation or any(
                    old["reference"][k] != ref.model_dump(mode="json")[k]
                    for k in ("artifact_id", "sha256", "size")
                ):
                    raise StorageError("Artifact generation changed")
            else:
                conn.execute(
                    "INSERT INTO artifact_generations VALUES(%s,%s,%s)",
                    (str(ref.artifact_id), Jsonb(ref.model_dump(mode="json")), generation),
                )
        return [
            {"reference": ref.model_dump(mode="json"), "generation": generation}
            for ref, generation in receipts
        ]

    def read(self, collection, record_id):
        with self.database.connection() as conn:
            return PostgresTransaction(conn, self.artifacts, self.policy).get(collection, record_id)

    def list_sessions(self, cursor, limit):
        collection = self.policy.session_collection or "sessions"
        with self.database.connection() as conn:
            values = PostgresTransaction(conn, self.artifacts, self.policy).scan(
                collection, after=cursor or "", limit=limit
            )
        return values, values[-1]["session_id"] if len(values) == limit else None

    def command(self, namespace, request_id, fingerprint, intent, accept, *, artifact_scope=None):
        with self.transaction(
            artifact_scope=artifact_scope, _command_key=(namespace, str(request_id))
        ) as tx:
            prior = tx.connection.execute(
                "SELECT fingerprint,outcome FROM commands WHERE namespace=%s AND request_id=%s",
                (namespace, str(request_id)),
            ).fetchone()
            if prior:
                if prior["fingerprint"] != fingerprint:
                    raise StorageConflict("idempotency_conflict")
                self.artifacts.verify_references(prior["outcome"])
                return prior["outcome"], True
            outcome = accept(tx)
            self.artifacts.verify_references(outcome)
            tx.connection.execute(
                "INSERT INTO commands VALUES(%s,%s,%s,%s,%s)",
                (namespace, str(request_id), fingerprint, Jsonb(intent), Jsonb(outcome)),
            )
            return outcome, False

    def close(self):
        self.database.close()

    def artifact_generation(self, identity):
        with self.database.connection() as conn:
            row = conn.execute(
                "SELECT generation FROM artifact_generations WHERE artifact_id=%s", (identity,)
            ).fetchone()
            return row["generation"] if row else None
