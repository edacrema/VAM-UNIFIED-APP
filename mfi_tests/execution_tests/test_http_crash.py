"""Kill actual worker/reconciler interpreters, never replace PostgreSQL with a mock."""

import json
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import pytest
from execution_support import ControlledQueue, HTTPProcess, force_due, token
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_preparation import start
from test_reports import mutation
from test_sources import expire


@pytest.mark.parametrize(
    "boundary",
    [
        "claim",
        "model_response",
        "response_saved",
        "candidate_saved",
        "domain_published",
        "checkpoint_saved",
        "before_ack",
    ],
)
def test_crash_worker_before_ack(executed, tmp_path, boundary):
    schema = executed.outbox.db.config.schema
    api = HTTPProcess(tmp_path, schema, "api")
    worker = HTTPProcess(tmp_path, schema, "worker")
    queue = ControlledQueue(tmp_path)
    crashed = None
    try:
        with httpx.Client(base_url=api.url, timeout=30) as client:
            accepted, _, _ = start(
                client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1))
            )
            base = "/api/v1/mfi/sessions/" + accepted["session_id"]
            executed.reconciler.run_batch()
            assert queue.deliver(queue.tasks()[0], worker.url, tmp_path).status_code == 204
            intent, _ = mutation(client, base, "/drafting/start", max_units=1)
            executed.reconciler.run_batch()
            tasks = queue.tasks()
            assert len(tasks) == 1
            task = tasks[0]
            crashed = HTTPProcess(tmp_path, schema, "worker", boundary=boundary)
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(queue.deliver, task, crashed.url, tmp_path)
                assert crashed.pipe.poll(90), "Worker did not reach crash boundary"
                event = crashed.pipe.recv()
                assert event["boundary"] == boundary
                crashed.process.kill()
                crashed.process.join(15)
                with pytest.raises(httpx.TransportError):
                    future.result(15)
            oid = intent["operation_id"]
            uncertain = boundary == "model_response"
            if boundary != "before_ack":
                expire(executed.runtime, oid)
            # HTTP redelivery performs the same domain recovery as reconciler.
            response = queue.deliver(task, worker.url, tmp_path)
            assert response.status_code == 204
            op = executed.runtime.repository.read("operations", oid)
            assert op["status"] == ("uncertain" if uncertain else "awaiting_human")
            assert len((tmp_path / "draft-model-calls.jsonl").read_text().splitlines()) == 1
            # Same message and fresh dispatch generations never retry an uncertain call.
            assert queue.deliver(task, worker.url, tmp_path).status_code == 204
            if uncertain:
                response = client.post(
                    base + "/operations/" + oid + "/retry",
                    json={
                        "request_id": str(uuid4()),
                        "expected_session_revision": client.get(base).json()["revision"],
                        "expected_operation_attempt": 1,
                    },
                )
                assert response.status_code == 202
                executed.reconciler.run_batch()
                assert len(queue.tasks()) == 1
                assert queue.deliver(queue.tasks()[0], worker.url, tmp_path).status_code == 204
            calls = len((tmp_path / "draft-model-calls.jsonl").read_text().splitlines())
            assert calls == (2 if uncertain else 1)
            assert client.get(base).json()["status"] == "awaiting_review"
            (tmp_path / "crash-http-receipt.json").write_text(
                json.dumps(
                    {
                        **event,
                        "worker_pid": worker.ready["pid"],
                        "api_pid": api.ready["pid"],
                        "exitcode": crashed.process.exitcode,
                        "calls": calls,
                        "explicit_retry": uncertain,
                        "ack": response.status_code,
                    }
                )
            )
    finally:
        if crashed:
            crashed.close()
        worker.close()
        api.close()


def test_reconciler_crash_after_remote_accept_before_receipt(executed, tmp_path):
    from execution_support import seed

    _, oid = seed(executed)
    schema = executed.outbox.db.config.schema
    crashed = HTTPProcess(tmp_path, schema, "reconciler", boundary="task_accepted")
    queue = ControlledQueue(tmp_path)
    try:
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(
                httpx.post,
                crashed.url + "/reconcile",
                content=b'{"version":1}',
                headers={
                    "Authorization": token(tmp_path, "reconciler"),
                    "Content-Type": "application/json",
                },
                timeout=90,
            )
            assert crashed.pipe.poll(40)
            event = crashed.pipe.recv()
            assert event["boundary"] == "task_accepted"
            assert len(queue.tasks()) == 1
            crashed.process.kill()
            crashed.process.join(15)
            with pytest.raises(httpx.TransportError):
                future.result(15)
        assert executed.outbox.read(oid)["state"] == "sending"
        force_due(executed, oid, expire_claim=True)
        assert executed.reconciler.run_batch()["sent"] == 1
        assert len(queue.tasks()) == 1
        assert executed.outbox.read(oid)["state"] == "accepted"
        (tmp_path / "dispatch-crash.json").write_text(json.dumps(event))
    finally:
        crashed.close()
