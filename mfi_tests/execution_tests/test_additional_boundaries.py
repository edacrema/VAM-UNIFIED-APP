import json
import multiprocessing as mp
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import httpx
from execution_support import ControlledQueue, HTTPProcess, HTTPWorkers, execution, seed
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_preparation import start
from test_sources import decision

from app.shared.infrastructure.postgres.database import lock_id
from app.shared.persistence.records import update


def test_source_retry_continue_and_legacy_preparation_produce_dispatch(executed, tmp_path):
    runners = HTTPWorkers(tmp_path, executed.outbox.db.config.schema)
    try:
        with httpx.Client(base_url=runners.api.url, timeout=30) as client:
            accepted, _, _ = start(
                client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1))
            )
            sid = accepted["session_id"]
            base = "/api/v1/mfi/sessions/" + sid
            # Explicit synthetic legacy namespace to reach preparation_continue.
            with executed.runtime.repository.transaction() as tx:
                prep = tx.get("preparation", sid)
                update(
                    tx,
                    "preparation",
                    sid,
                    prep,
                    graph_namespace="mfi-preparation-v1",
                    retrieval="not_implemented",
                    context_analysis="not_implemented",
                )
            assert runners.run_once()
            assert client.get(base + "/preparation").json()["status"] == "partial"
            body = {
                "request_id": str(uuid4()),
                "expected_session_revision": client.get(base).json()["revision"],
            }
            response = client.post(base + "/preparation/continue", json=body)
            assert response.status_code == 202
            (tmp_path / "fail-seerist").write_text("synthetic")
            assert runners.run_once()
            assert client.get(base).json()["status"] == "awaiting_context_decision"
            body = decision(client, base, "retry_failed")
            response = client.post(base + "/context-decision", json=body)
            assert response.status_code == 202
            assert client.post(base + "/context-decision", json=body).json()["replayed"]
            assert runners.run_once()
            assert client.get(base).json()["status"] == "awaiting_context_decision"
            body = decision(client, base, "continue_available")
            assert client.post(base + "/context-decision", json=body).status_code == 202
            assert runners.run_once()
            assert client.get(base + "/preparation").json()["status"] == "ready"
            with executed.outbox.db.connection() as db:
                rows = db.execute(
                    "SELECT r.value->>'kind' AS kind FROM records r JOIN dispatch_outbox o "
                    "ON r.id=o.operation_id WHERE r.collection='operations'"
                ).fetchall()
            assert {"prepare", "preparation_continue", "context_retry"} <= {r["kind"] for r in rows}
    finally:
        runners.close()


def claim_send_child(root, schema, oid, barrier, pipe):
    value = execution(root, schema)
    try:
        barrier.wait(20)
        row = value.outbox.claim(oid)
        if row:
            value.outbox.complete_send(row, "accepted")
        pipe.send({"pid": os.getpid(), "claimed": row is not None})
    finally:
        value.close()


def test_two_dispatchers_same_intent_and_no_network_under_sql_lock(executed, tmp_path):
    _, oid = seed(executed)
    ctx = mp.get_context("spawn")
    barrier = ctx.Barrier(2)
    children = []
    for _ in range(2):
        parent, child = ctx.Pipe()
        process = ctx.Process(
            target=claim_send_child,
            args=(str(tmp_path), executed.outbox.db.config.schema, oid, barrier, child),
        )
        process.start()
        children.append((process, parent))
    receipts = []
    try:
        for process, pipe in children:
            assert pipe.poll(40)
            receipts.append(pipe.recv())
            process.join(15)
            assert process.exitcode == 0
    finally:
        for process, _ in children:
            if process.is_alive():
                process.kill()
                process.join()
    assert sum(r["claimed"] for r in receipts) == 1
    _, second = seed(executed)
    original = executed.tasks.send

    def send(message):
        with executed.outbox.db.connection() as db, db.transaction():
            assert db.execute(
                "SELECT pg_try_advisory_xact_lock(%s) AS acquired",
                (lock_id(executed.outbox.db.config.schema),),
            ).fetchone()["acquired"]
        return original(message)

    executed.tasks.send = send
    assert executed.reconciler.run_batch()["sent"] == 1
    assert executed.outbox.read(second)["state"] == "accepted"
    (tmp_path / "dispatcher-race.json").write_text(json.dumps(receipts))


def test_two_sessions_overlap_inside_two_http_processes(executed, tmp_path):
    schema = executed.outbox.db.config.schema
    api = HTTPProcess(tmp_path, schema, "api")
    workers = [HTTPProcess(tmp_path, schema, "worker", boundary="claim") for _ in range(2)]
    queue = ControlledQueue(tmp_path)
    try:
        with httpx.Client(base_url=api.url, timeout=30) as client:
            for _ in range(2):
                start(client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1)))
        assert executed.reconciler.run_batch()["sent"] == 2
        tasks = queue.tasks()
        with ThreadPoolExecutor(2) as pool:
            futures = [
                pool.submit(queue.deliver, task, worker.url, tmp_path)
                for task, worker in zip(tasks, workers, strict=True)
            ]
            events = []
            for worker in workers:
                assert worker.pipe.poll(30)
                events.append(worker.pipe.recv())
            assert all(e["boundary"] == "claim" for e in events)
            with executed.outbox.db.connection() as db:
                assert (
                    db.execute(
                        "SELECT count(*) AS n FROM records WHERE collection='operations' "
                        "AND value->>'status'='running'"
                    ).fetchone()["n"]
                    == 2
                )
            for worker in workers:
                worker.pipe.send("continue")
            assert all(f.result(180).status_code == 204 for f in futures)
        (tmp_path / "http-overlap.json").write_text(json.dumps(events))
    finally:
        for worker in workers:
            worker.close()
        api.close()


def test_import_inert_and_resource_close_once(executed, tmp_path):
    code = """
import socket, threading
from unittest.mock import patch
def forbidden(*args, **kwargs): raise AssertionError('resource initialized at import')
with patch.object(socket, 'getaddrinfo', forbidden), patch.object(threading.Thread, 'start', forbidden):
    import app.execution_server, app.execution_http
    import app.shared.infrastructure.gcp.identity, app.shared.infrastructure.gcp.tasks
print('inert')
"""
    backend = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(backend), "PYTHON_DOTENV_DISABLED": "1"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    counts = []
    original = executed.tasks.close

    def close():
        counts.append("close")
        original()

    executed.tasks.close = close
    executed.close()
    executed.close()
    assert counts == ["close"]
    assert executed.persistence.repository.database.closed
