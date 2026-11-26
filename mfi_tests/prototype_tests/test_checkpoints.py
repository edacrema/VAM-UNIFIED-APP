"""Checkpoint fencing follows the real saver put/put_writes paths."""

import json
import multiprocessing as mp
import os

import pytest
from cloud_support import NAMESPACES, persistence
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from app.services.mfi_drafter.operation_runtime import claim, recover
from app.services.mfi_drafter.worker import checkpoint_owner
from app.shared.persistence.ports import StorageConflict, StorageError
from app.shared.persistence.records import update


def seed(repo, sid="s", opid="op"):
    with repo.transaction() as tx:
        tx.put(
            "sessions",
            sid,
            {
                "session_id": sid,
                "revision": 0,
                "active_operation_id": opid,
                "status": "drafting",
                "evidence_version_id": None,
            },
        )
        tx.put(
            "operations",
            opid,
            {
                "operation_id": opid,
                "session_id": sid,
                "revision": 0,
                "status": "pending",
                "kind": "draft",
                "expected_session_revision": 0,
                "evidence_version_id": None,
            },
        )


def config(sid="s"):
    return {"configurable": {"thread_id": sid, "checkpoint_ns": ""}}


def stale_worker(root, schema, channel):
    stores = persistence(root, schema)
    context = claim(stores.repository, "op")
    with stores.checkpoints.open(owner=checkpoint_owner(context)) as saver:
        saved = saver.put(config(), empty_checkpoint(), {"source": "input", "step": 0}, {})
        channel.send(
            {
                "event": "claimed-and-checkpointed",
                "pid": os.getpid(),
                "backend_pid": saver.conn.info.backend_pid,
            }
        )
        action = channel.recv()
        outcomes = []
        for label, call in [
            ("domain", lambda: context.publish(lambda tx, *_: tx.put("forbidden", "late", {}))),
            (
                "put",
                lambda: saver.put(config(), empty_checkpoint(), {"source": "loop", "step": 1}, {}),
            ),
            ("put_writes", lambda: saver.put_writes(saved, [("late", "forbidden")], "task")),
        ]:
            try:
                call()
                outcomes.append([label, "unexpected-success"])
            except (StorageConflict, StorageError) as error:
                outcomes.append([label, getattr(error, "code", "connection_failed")])
        channel.send({"event": action, "outcomes": outcomes, "pid": os.getpid()})
    stores.close()


@pytest.mark.parametrize("loss", ["lease", "connection"])
def test_live_obsolete_worker_cannot_publish_or_checkpoint(stores, tmp_path, loss):
    seed(stores.repository)
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(
        target=stale_worker, args=(str(tmp_path), stores.repository.database.config.schema, child)
    )
    process.start()
    assert parent.poll(30)
    first = parent.recv()
    if loss == "connection":
        with stores.repository.database.connection() as conn:
            conn.execute("SELECT pg_terminate_backend(%s)", (first["backend_pid"],))
    with stores.repository.transaction() as tx:
        update(
            tx, "operations", "op", tx.get("operations", "op"), deadline="2000-01-01T00:00:00+00:00"
        )
    assert recover(stores.repository) == ["op"]
    newer = claim(stores.repository, "op")
    assert newer
    with stores.checkpoints.open(owner=checkpoint_owner(newer)) as saver:
        saver.put(config(), empty_checkpoint(), {"source": "input", "step": 2}, {})
    parent.send("takeover-complete")
    assert parent.poll(30)
    late = parent.recv()
    process.join(30)
    assert process.exitcode == 0
    assert first["pid"] != os.getpid()
    assert all(result != "unexpected-success" for _, result in late["outcomes"])
    assert stores.repository.read("forbidden", "late") is None
    with stores.checkpoints.open() as saver:
        history = list(saver.list(config()))
        assert len(history) == 2
        assert all(not item.pending_writes for item in history)
    (tmp_path / "events.json").write_text(
        json.dumps([first, {"pid": os.getpid(), "event": "takeover"}, late])
    )


def test_namespace_restart_interrupt_resume_and_session_isolation(stores):
    seed(stores.repository)
    owner = checkpoint_owner(claim(stores.repository, "op"))

    def pause(state):
        return {"answer": interrupt({"question": state["workflow"]})}

    builder = StateGraph(dict)
    builder.add_node("pause", pause)
    builder.add_edge(START, "pause")
    builder.add_edge("pause", END)
    for ns in NAMESPACES:
        with stores.checkpoints.open(ns, owner=owner) as saver:
            graph = builder.compile(checkpointer=saver)
            value = graph.invoke({"workflow": ns}, config(), durability="sync")
            assert value["__interrupt__"][0].value == {"question": ns}
    for ns in NAMESPACES:
        with stores.checkpoints.open(ns, owner=owner) as saver:
            graph = builder.compile(checkpointer=saver)
            assert graph.get_state(config()).values["workflow"] == ns
            assert not graph.get_state(config("other")).values
            assert (
                graph.invoke(Command(resume="accepted"), config(), durability="sync")["answer"]
                == "accepted"
            )
        with stores.checkpoints.open(ns) as saver:
            assert (
                saver.get_tuple(config()).checkpoint["channel_values"]["__root__"]["answer"]
                == "accepted"
            )
            with pytest.raises(StorageConflict):
                saver.put(config(), empty_checkpoint(), {}, {})


def test_transaction_fence_rolls_back_after_expiry(stores):
    seed(stores.repository)
    context = claim(stores.repository, "op", seconds=0)
    with stores.checkpoints.open(owner=checkpoint_owner(context)) as saver:
        with pytest.raises(StorageConflict, match="ownership_lost"):
            saver.put(config(), empty_checkpoint(), {}, {})
        assert saver.get_tuple(config()) is None
