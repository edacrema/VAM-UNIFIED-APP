"""Dispatch bookkeeping only: SQL claims, bounded scans and late-writer fencing."""

from pathlib import Path
from uuid import uuid4

from app.shared.infrastructure.postgres.database import lock_id
from app.shared.persistence.ports import StorageConflict, StorageError


class PostgresOutbox:
    def __init__(self, repository, *, migrate=False):
        self.repository, self.db = repository, repository.database
        with self.db.connection() as conn, conn.transaction():
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s)", (lock_id(self.db.config.schema, "migration"),)
            )
            self.db.lock(conn)
            version = conn.execute("SELECT version FROM repository_metadata").fetchone()["version"]
            if version == 1 and migrate:
                conn.execute((Path(__file__).parent / "migrations/002_dispatch.sql").read_text())
                version = 2
            if version != 2:
                raise StorageError("Execution requires explicit dispatch migration 002")

    def read(self, operation_id):
        with self.db.connection() as conn:
            return conn.execute(
                "SELECT * FROM dispatch_outbox WHERE operation_id=%s", (str(operation_id),)
            ).fetchone()

    def diagnostics(self):
        with self.db.connection() as conn:
            row = conn.execute(
                "SELECT count(*) AS pending,COALESCE(extract(epoch FROM "
                "(clock_timestamp()-min(created_at))),0)::bigint AS oldest_seconds "
                "FROM dispatch_outbox WHERE state<>'done'"
            ).fetchone()
            return row

    def submit(self, session_id, operation_id):
        # Optional post-commit notification must never turn acceptance into an
        # error. The SQL trigger already registered dispatch atomically.
        from app.shared.infrastructure.telemetry import emit

        emit(None, "operation_accepted", session_id=str(session_id), operation_id=str(operation_id))

    def page(self, limit=25):
        if not 1 <= limit <= 100:
            raise ValueError("Dispatch batch must be 1..100")
        with self.db.connection() as conn, conn.transaction():
            self.db.lock(conn)
            cursor = conn.execute("SELECT * FROM dispatch_cursor").fetchone()
            after, ceiling = cursor["after_id"], cursor["ceiling"]
            if not ceiling:
                ceiling = conn.execute(
                    "SELECT COALESCE(max(operation_id),'') AS id FROM dispatch_outbox "
                    "WHERE state<>'done'"
                ).fetchone()["id"]
            rows = conn.execute(
                "SELECT * FROM dispatch_outbox WHERE operation_id>%s AND operation_id<=%s "
                "AND state<>'done' ORDER BY operation_id LIMIT %s",
                (after, ceiling, limit),
            ).fetchall()
            end = not rows or len(rows) < limit or rows[-1]["operation_id"] == ceiling
            conn.execute(
                "UPDATE dispatch_cursor SET after_id=%s,ceiling=%s",
                ("", "") if end else (rows[-1]["operation_id"], ceiling),
            )
            return rows

    def claim(self, operation_id):
        with self.db.connection() as conn, conn.transaction():
            self.db.lock(conn)
            row = conn.execute(
                "SELECT *, clock_timestamp() AS clock FROM dispatch_outbox WHERE operation_id=%s",
                (str(operation_id),),
            ).fetchone()
            if not row or row["state"] == "done" or row["due_at"] > row["clock"]:
                return None
            if row["state"] == "sending" and row["lease_until"] > row["clock"]:
                return None
            # Same name after unknown accept, fresh random generation after bounded
            # retries or accepted-but-still-pending. Tombstones cannot starve recovery.
            fresh = row["state"] == "accepted" or row["name_attempts"] >= 3
            generation = uuid4() if fresh else row["generation"]
            return conn.execute(
                "UPDATE dispatch_outbox SET revision=revision+1,state='sending',owner=%s,"
                "lease_until=clock_timestamp()+interval '30 seconds',updated_at=clock_timestamp(),"
                "generation=%s,attempts=attempts+1,name_attempts=%s WHERE operation_id=%s "
                "AND revision=%s RETURNING *",
                (
                    uuid4(),
                    generation,
                    1 if fresh else row["name_attempts"] + 1,
                    str(operation_id),
                    row["revision"],
                ),
            ).fetchone()

    def complete_send(self, claim, outcome):
        if outcome not in {"accepted", "exists", "unknown", "unavailable", "rejected"}:
            raise ValueError("Invalid send outcome")
        accepted = outcome in {"accepted", "exists"}
        delay = 360 if accepted else min(60, 2 ** min(claim["attempts"] - 1, 6))
        with self.db.connection() as conn, conn.transaction():
            self.db.lock(conn)
            result = conn.execute(
                "UPDATE dispatch_outbox SET revision=revision+1,state=%s,owner=NULL,lease_until=NULL,"
                "due_at=clock_timestamp()+%s*interval '1 second',updated_at=clock_timestamp(),"
                "last_error=%s WHERE operation_id=%s AND revision=%s AND owner=%s "
                "AND lease_until>clock_timestamp() RETURNING operation_id",
                (
                    "accepted" if accepted else "unknown",
                    delay,
                    None if accepted else outcome,
                    claim["operation_id"],
                    claim["revision"],
                    claim["owner"],
                ),
            ).fetchone()
            if not result:
                raise StorageConflict("dispatch_ownership_lost")

    def done(self, row):
        with self.db.connection() as conn, conn.transaction():
            self.db.lock(conn)
            return (
                conn.execute(
                    "UPDATE dispatch_outbox SET revision=revision+1,state='done',owner=NULL,"
                    "lease_until=NULL,updated_at=clock_timestamp() "
                    "WHERE operation_id=%s AND revision=%s RETURNING operation_id",
                    (row["operation_id"], row["revision"]),
                ).fetchone()
                is not None
            )
