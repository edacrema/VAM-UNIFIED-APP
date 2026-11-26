import base64
import json
import multiprocessing as mp
import os
from uuid import uuid4

import pytest
from execution_support import ControlledQueue, execution, force_due, seed

from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.persistence.ports import StorageConflict


def test_atomic_command_outbox_ledger_replay_and_rollback(executed):
    repo = executed.runtime.repository
    sid, oid, rid = str(uuid4()), str(uuid4()), uuid4()

    def accept(tx):
        tx.put("sessions", sid, {"session_id": sid, "revision": 0, "active_operation_id": oid})
        tx.put(
            "operations",
            oid,
            {
                "operation_id": oid,
                "session_id": sid,
                "revision": 0,
                "status": "pending",
                "kind": "draft",
            },
        )
        assert tx.connection.execute(
            "SELECT 1 FROM dispatch_outbox WHERE operation_id=%s", (oid,)
        ).fetchone()
        return {"operation_id": oid}

    def fail(tx):
        accept(tx)
        raise ValueError("rollback")

    with pytest.raises(ValueError):
        repo.command(sid, rid, "a" * 64, {}, fail)
    assert repo.read("operations", oid) is None
    assert executed.outbox.read(oid) is None
    with repo.database.connection() as db:
        assert not db.execute("SELECT * FROM commands").fetchall()
    outcome, replay = repo.command(sid, rid, "a" * 64, {}, accept)
    assert not replay
    row = executed.outbox.read(oid)
    assert repo.command(sid, rid, "a" * 64, {}, lambda tx: pytest.fail("replayed callback")) == (
        outcome,
        True,
    )
    assert executed.outbox.read(oid) == row
    with pytest.raises(StorageConflict, match="idempotency_conflict"):
        repo.command(sid, rid, "b" * 64, {}, accept)
    with pytest.raises(StorageConflict):
        with repo.transaction() as tx:
            tx.put(
                "operations",
                str(uuid4()),
                {
                    "operation_id": str(uuid4()),
                    "session_id": sid,
                    "revision": 0,
                    "status": "pending",
                },
            )
    with pytest.raises(StorageConflict):
        with repo.database.connection() as db:
            db.execute(
                "UPDATE dispatch_outbox SET session_id=%s,revision=revision+1 WHERE operation_id=%s",
                (str(uuid4()), oid),
            )
    with pytest.raises(StorageConflict):
        with repo.database.connection() as db:
            db.execute("UPDATE dispatch_outbox SET attempts=7 WHERE operation_id=%s", (oid,))
    other_session = str(uuid4())
    with repo.transaction() as tx:
        tx.put("sessions", other_session, {"session_id": other_session, "revision": 0})
    for mutation in ({"session_id": other_session}, {"operation_id": str(uuid4())}):
        with pytest.raises(StorageConflict):
            with repo.transaction() as tx:
                current = tx.get("operations", oid)
                tx.put("operations", oid, {**current, **mutation, "revision": 1}, expected=0)
    assert repo.read("operations", oid)["session_id"] == sid
    assert executed.outbox.read(oid) == row


def test_lost_accept_reconciles_name_then_fresh_generation(executed, tmp_path):
    sid, oid = seed(executed)
    queue = ControlledQueue(tmp_path)
    queue.mode("lost_response")
    assert executed.reconciler.run_batch()["sent"] == 1
    first = executed.outbox.read(oid)
    assert first["state"] == "unknown"
    assert len(queue.tasks()) == 1
    force_due(executed, oid)
    assert executed.reconciler.run_batch()["sent"] == 1
    accepted = executed.outbox.read(oid)
    assert accepted["state"] == "accepted"
    assert accepted["generation"] == first["generation"]
    # Simulate a consumed task/tombstone while operation remains recoverable.
    with queue.connect() as db:
        db.execute("UPDATE tasks SET status='tombstone'")
    force_due(executed, oid)
    executed.reconciler.run_batch()
    fresh = executed.outbox.read(oid)
    assert fresh["generation"] != first["generation"]
    assert len(queue.tasks()) == 1
    assert len(queue.tasks("tombstone")) == 1
    assert executed.runtime.repository.read("operations", oid)["status"] == "pending"
    task = queue.tasks()[0]
    message = json.loads(base64.b64decode(task["httpRequest"]["body"]))
    assert set(message) == {"version", "session_id", "operation_id", "generation"}
    assert message["session_id"] == sid
    assert task["dispatchDeadline"] == "300s"
    assert task["httpRequest"]["oidcToken"]["audience"] == "https://worker.synthetic"


def test_dispatcher_fencing_and_postcommit_unavailability(executed, tmp_path):
    sid, oid = seed(executed)
    first = executed.outbox.claim(oid)
    assert executed.outbox.claim(oid) is None
    force_due(executed, oid, expire_claim=True)
    second = executed.outbox.claim(oid)
    assert first["owner"] != second["owner"]
    with pytest.raises(StorageConflict, match="dispatch_ownership_lost"):
        executed.outbox.complete_send(first, "accepted")
    executed.outbox.complete_send(second, "unknown")
    queue = ControlledQueue(tmp_path)
    queue.mode("unavailable")
    force_due(executed, oid)
    executed.reconciler.run_batch()
    assert executed.outbox.read(oid)["state"] == "unknown"
    executed.outbox.submit(sid, oid)
    assert executed.runtime.repository.read("operations", oid)["status"] == "pending"
    queue.mode("normal")
    force_due(executed, oid)
    executed.reconciler.run_batch()
    assert executed.outbox.read(oid)["state"] == "accepted"


def reconcile_child(root, schema, barrier, pipe):
    value = execution(root, schema)
    try:
        barrier.wait(20)
        result = value.reconciler.run_batch(25)
        pipe.send({"pid": os.getpid(), **result})
    finally:
        value.close()


def test_two_reconciler_processes_paginate_bounded_batches(executed, tmp_path):
    for _ in range(41):
        seed(executed)
    ctx = mp.get_context("spawn")
    barrier = ctx.Barrier(2)
    children = []
    for _ in range(2):
        parent, child = ctx.Pipe()
        process = ctx.Process(
            target=reconcile_child,
            args=(str(tmp_path), executed.outbox.db.config.schema, barrier, child),
        )
        process.start()
        children.append((process, parent))
    receipts = []
    try:
        for process, pipe in children:
            assert pipe.poll(60)
            receipts.append(pipe.recv())
            process.join(15)
            assert process.exitcode == 0
    finally:
        for process, _ in children:
            if process.is_alive():
                process.kill()
                process.join()
    assert len({r["pid"] for r in receipts}) == 2
    assert sum(r["scanned"] for r in receipts) == 41
    assert all(r["scanned"] <= 25 for r in receipts)
    assert len(ControlledQueue(tmp_path).tasks()) == 41
    (tmp_path / "reconcilers.json").write_text(json.dumps(receipts))


@pytest.mark.parametrize(
    "status", ["failed", "uncertain", "awaiting_human", "succeeded", "obsolete"]
)
def test_terminal_never_redispatched(executed, tmp_path, status):
    _, oid = seed(executed, status=status)
    result = executed.reconciler.run_batch()
    assert result["done"] == 1
    assert executed.outbox.read(oid)["state"] == "done"
    assert not ControlledQueue(tmp_path).tasks()


def test_unknown_name_attempts_are_bounded_and_old_generation_is_safe(executed, tmp_path):
    sid, oid = seed(executed)
    ControlledQueue(tmp_path).mode("unavailable")
    first = executed.outbox.read(oid)["generation"]
    for _ in range(4):
        force_due(executed, oid)
        executed.reconciler.run_batch()
    assert executed.outbox.read(oid)["generation"] != first
    called = []
    executed.delivery.handlers = {
        "draft": lambda ctx: called.append(ctx.operation_id) or "awaiting_human"
    }
    status, _ = executed.delivery.deliver(
        DispatchMessage(session_id=sid, operation_id=oid, generation=str(first))
    )
    assert status == 204 and called == [oid]
    assert (
        executed.delivery.deliver(
            DispatchMessage(session_id=sid, operation_id=oid, generation=str(uuid4()))
        )[0]
        == 204
    )
    assert called == [oid]
