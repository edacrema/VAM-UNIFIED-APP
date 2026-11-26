"""Deliveries across native workers; separate sessions overlap outside SQL locks."""

import json
import multiprocessing as mp
import os

import pytest
from cloud_support import persistence
from langgraph.checkpoint.base import empty_checkpoint
from test_checkpoints import config, seed

from app.services.mfi_drafter.operation_runtime import MfiOperationQueue
from app.services.mfi_drafter.worker import checkpoint_owner


def delivery(root, schema, start, release, events):
    stores = persistence(root, schema)
    queue = MfiOperationQueue(stores.repository)

    def handle(context):
        events.put({"event": "entered", "pid": os.getpid(), "session": context.session_id})
        assert release.wait(30)
        with stores.checkpoints.open(owner=checkpoint_owner(context)) as saver:
            saver.put(
                config(context.session_id), empty_checkpoint(), {"source": "input", "step": 0}, {}
            )
        context.publish(
            lambda tx, *_: tx.put(
                "operation_results",
                context.operation_id,
                {"session_id": context.session_id, "kept": True},
            )
        )

    events.put({"event": "ready", "pid": os.getpid()})
    start.wait(30)
    try:
        worked = queue.run_once({"draft": handle}, 300)
        events.put({"event": "done", "pid": os.getpid(), "worked": worked})
    finally:
        stores.close()


@pytest.mark.parametrize("sessions", [1, 2])
def test_delivery_and_parallel_sessions(stores, tmp_path, sessions):
    for index in range(sessions):
        seed(stores.repository, "s" + str(index), "op" + str(index))
    ctx = mp.get_context("spawn")
    start, release, events = ctx.Event(), ctx.Event(), ctx.Queue()
    children = [
        ctx.Process(
            target=delivery,
            args=(str(tmp_path), stores.repository.database.config.schema, start, release, events),
        )
        for _ in range(2)
    ]
    for child in children:
        child.start()
    log = [events.get(timeout=30), events.get(timeout=30)]
    assert all(v["event"] == "ready" for v in log)
    start.set()
    middle = [events.get(timeout=30), events.get(timeout=30)]
    log += middle
    assert sum(v["event"] == "entered" for v in middle) == sessions
    # For two sessions both handlers reached the external-work boundary before
    # release: no transaction is held for the duration of a node/model.
    release.set()
    for _ in range(sessions):
        log.append(events.get(timeout=30))
    for child in children:
        child.join(30)
        assert child.exitcode == 0
    assert sum(v.get("worked", False) for v in log) == sessions
    assert len({v["pid"] for v in log}) == 2
    (tmp_path / "worker-events.json").write_text(json.dumps(log))
