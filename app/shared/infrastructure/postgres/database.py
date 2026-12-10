"""Bounded connections and stable lock identities for the isolated prototype."""

import hashlib
import re
from contextlib import contextmanager
from dataclasses import dataclass, field

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

from app.shared.persistence.ports import StorageConflict, StorageError


@dataclass(frozen=True)
class PostgresConfig:
    dsn: str = field(repr=False)
    schema: str = "mfi_prototype"
    max_connections: int = 4
    timeout_seconds: int = 10

    def __post_init__(self):
        if not self.dsn or not re.fullmatch(r"(?:mfi|mb|so)_[a-z0-9_]{1,35}", self.schema):
            raise ValueError(
                "Explicit DSN and dedicated service schema (mfi_*, mb_*, or so_*) are required"
            )
        if not 1 <= self.max_connections <= 8 or not 1 <= self.timeout_seconds <= 30:
            raise ValueError("Invalid PostgreSQL connection bounds")


def lock_id(schema, purpose="writer"):
    return int.from_bytes(
        hashlib.sha256(("mfi-pg-v1:" + schema + ":" + purpose).encode()).digest()[:8],
        "big",
        signed=True,
    )


class Database:
    def __init__(self, config: PostgresConfig):
        self.config = config
        self.closed = False
        self.pool = ConnectionPool(
            config.dsn,
            min_size=0,
            max_size=config.max_connections,
            timeout=config.timeout_seconds,
            max_waiting=16,
            open=True,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                "connect_timeout": config.timeout_seconds,
                "options": f"-c statement_timeout={config.timeout_seconds * 1000} "
                f"-c lock_timeout={config.timeout_seconds * 1000} "
                "-c idle_in_transaction_session_timeout=30000",
            },
        )

    @contextmanager
    def connection(self, schema=None):
        try:
            with self.pool.connection() as conn:
                conn.execute(
                    sql.SQL("SET search_path TO {}, pg_catalog").format(
                        sql.Identifier(schema or self.config.schema)
                    )
                )
                yield conn
        except psycopg.IntegrityError:
            raise StorageConflict("constraint_conflict") from None
        except (psycopg.Error, PoolTimeout):
            raise StorageError("PostgreSQL operation failed") from None

    def lock(self, conn):
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (lock_id(self.config.schema),))

    def close(self):
        if not self.closed:
            self.closed = True
            self.pool.close()
