"""Real server, independent connections/processes and deterministic contention."""

import json
import multiprocessing as mp
import os
from uuid import uuid4

import pytest
from cloud_support import persistence
from psycopg import sql

from app.shared.persistence.ports import StorageConflict, StorageError


def contend(root, schema, start, ready, result, kind, index):
    stores = persistence(root, schema, migrate=True)
    ready.put(os.getpid())
    start.wait(20)
    repo = stores.repository
    try:
        if kind in ("replay", "fingerprint"):

            def accept(tx):
                tx.put("effects", str(index), {"pid": os.getpid()})
                return {"winner": index}

            value = repo.command(
                "test",
                "same",
                (str(index) if kind == "fingerprint" else "a") * 64,
                {},
                accept,
            )
            result.put(("ok", value, os.getpid()))
        else:
            with repo.transaction() as tx:
                if kind == "active":
                    tx.put("operations", str(index), {"session_id": "s", "status": "pending"})
                else:
                    tx.put(
                        "generic",
                        "same",
                        {"revision": 1 if kind == "cas" else 0},
                        expected=0 if kind == "cas" else None,
                    )
            result.put(("ok", None, os.getpid()))
    except StorageConflict as error:
        result.put((error.code, None, os.getpid()))
    finally:
        stores.close()


@pytest.mark.parametrize("kind", ["create", "cas", "replay", "fingerprint", "active"])
def test_two_process_contention(stores, tmp_path, kind):
    repo = stores.repository
    with repo.transaction() as tx:
        if kind == "cas":
            tx.put("generic", "same", {"revision": 0})
        tx.put("sessions", "s", {"session_id": "s"})
    ctx = mp.get_context("spawn")
    ready, result, start = ctx.Queue(), ctx.Queue(), ctx.Event()
    children = [
        ctx.Process(
            target=contend,
            args=(str(tmp_path), repo.database.config.schema, start, ready, result, kind, i),
        )
        for i in (1, 2)
    ]
    for child in children:
        child.start()
    pids = {ready.get(timeout=30), ready.get(timeout=30)}
    assert len(pids) == 2
    start.set()
    observed = [result.get(timeout=30), result.get(timeout=30)]
    (tmp_path / ("contention-" + kind + ".json")).write_text(
        json.dumps(
            {"ready_pids": sorted(pids), "release": "both ready before event", "results": observed}
        )
    )
    for child in children:
        child.join(30)
        assert child.exitcode == 0
    if kind == "replay":
        assert sorted(v[1][1] for v in observed) == [False, True]
        assert observed[0][1][0] == observed[1][1][0]
    else:
        assert sorted(v[0] for v in observed) == sorted(
            [
                "ok",
                {
                    "create": "record_exists",
                    "cas": "stale_revision",
                    "fingerprint": "idempotency_conflict",
                    "active": "constraint_conflict",
                }[kind],
            ]
        )
    if kind in ("replay", "fingerprint"):
        with repo.transaction() as tx:
            assert len(tx.scan("effects")) == 1


def test_sql_guards_and_order(stores):
    repo = stores.repository
    with repo.transaction() as tx:
        for key in ["é", "A", "a", "Z", "中", "😀"]:
            tx.put("generic", key, {"id": key})
        assert [v["id"] for v in tx.scan("generic")] == sorted(["é", "A", "a", "Z", "中", "😀"])
        tx.put("revisions", "r", {})
    with pytest.raises(StorageConflict):
        with repo.database.connection() as conn:
            conn.execute("DELETE FROM records WHERE collection='revisions'")
    with repo.transaction() as tx:
        tx.put("confirmations", "a", {"session_id": "s", "request_id": "same"})
    with pytest.raises(StorageConflict):
        with repo.transaction() as tx:
            tx.put("confirmations", "b", {"session_id": "s", "request_id": "same"})


def test_disconnect_rolls_back(stores):
    repo = stores.repository
    with pytest.raises(StorageError):
        with repo.transaction() as tx:
            tx.put("generic", "lost", {})
            pid = tx.connection.info.backend_pid
            with repo.database.connection() as killer:
                killer.execute("SELECT pg_terminate_backend(%s)", (pid,))
    assert repo.read("generic", "lost") is None
    with repo.transaction() as tx:
        tx.put("generic", "healthy", {})
    assert repo.read("generic", "healthy") == {}


def test_unknown_schema_version(stores, tmp_path):
    repo = stores.repository
    with repo.database.connection() as conn:
        conn.execute("UPDATE repository_metadata SET version=999")
    with pytest.raises(StorageError, match="Incompatible"):
        persistence(tmp_path, repo.database.config.schema, migrate=True)


def test_startup_unknown_namespace_refused(stores, tmp_path):
    schema = "mfi_unknown_" + uuid4().hex[:12]
    with stores.repository.database.connection() as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    with pytest.raises(StorageError, match="Unknown"):
        persistence(tmp_path, schema, migrate=True)


def test_concurrent_initial_migrations(tmp_path):
    schema = "mfi_start_" + uuid4().hex[:16]
    ctx = mp.get_context("spawn")
    ready, result, start = ctx.Queue(), ctx.Queue(), ctx.Event()
    children = [
        ctx.Process(target=contend, args=(str(tmp_path), schema, start, ready, result, "create", i))
        for i in (1, 2)
    ]
    for child in children:
        child.start()
    pids = {ready.get(timeout=30), ready.get(timeout=30)}
    assert len(pids) == 2
    start.set()
    observed = [result.get(timeout=30), result.get(timeout=30)]
    for child in children:
        child.join(30)
        assert child.exitcode == 0
    assert sorted(v[0] for v in observed) == ["ok", "record_exists"]
    reopened = persistence(tmp_path, schema)
    reopened.close()
