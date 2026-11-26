"""Historical crash assertions through the assembled builders, plus disconnect."""

import base64
import json
import socket
from concurrent.futures import ThreadPoolExecutor

import execution_support
import httpx
import pytest
from support import load_workflow_helpers, server_process, user_token


@pytest.fixture(autouse=True)
def packaged(monkeypatch, tmp_path):
    load_workflow_helpers()
    monkeypatch.setattr(execution_support, "server_process", server_process)
    original = httpx.Client

    class ProductClient(original):
        def __init__(self, *args, **kwargs):
            if kwargs.get("base_url"):
                kwargs["headers"] = {
                    **kwargs.get("headers", {}),
                    "Authorization": user_token(tmp_path),
                }
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", ProductClient)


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
def test_packaged_crash_worker_before_ack(executed, tmp_path, boundary):
    from test_http_crash import test_crash_worker_before_ack

    test_crash_worker_before_ack(executed, tmp_path, boundary)


def test_packaged_reconciler_lost_ack(executed, tmp_path):
    from test_http_crash import test_reconciler_crash_after_remote_accept_before_receipt

    test_reconciler_crash_after_remote_accept_before_receipt(executed, tmp_path)


@pytest.mark.parametrize("loss", ["lease", "connection"])
def test_packaged_live_obsolete_writer_is_fenced(executed, tmp_path, loss):
    from test_checkpoints import test_live_obsolete_worker_cannot_publish_or_checkpoint

    test_live_obsolete_worker_cannot_publish_or_checkpoint(executed.persistence, tmp_path, loss)


def test_packaged_expired_checkpoint_transaction_rolls_back(executed):
    from test_checkpoints import test_transaction_fence_rolls_back_after_expiry

    test_transaction_fence_rolls_back_after_expiry(executed.persistence)


def test_packaged_source_retry_continue_and_successors(executed, tmp_path):
    from test_additional_boundaries import (
        test_source_retry_continue_and_legacy_preparation_produce_dispatch,
    )

    test_source_retry_continue_and_legacy_preparation_produce_dispatch(executed, tmp_path)


def test_packaged_two_sessions_overlap(executed, tmp_path):
    from test_additional_boundaries import test_two_sessions_overlap_inside_two_http_processes

    test_two_sessions_overlap_inside_two_http_processes(executed, tmp_path)


def test_packaged_dispatcher_race(executed, tmp_path, monkeypatch):
    import test_additional_boundaries
    from support import claim_send_child
    from test_additional_boundaries import (
        test_two_dispatchers_same_intent_and_no_network_under_sql_lock,
    )

    monkeypatch.setattr(test_additional_boundaries, "claim_send_child", claim_send_child)
    test_two_dispatchers_same_intent_and_no_network_under_sql_lock(executed, tmp_path)


def test_packaged_transport_lost_accept(executed, tmp_path):
    from test_dispatch import test_lost_accept_reconciles_name_then_fresh_generation

    test_lost_accept_reconciles_name_then_fresh_generation(executed, tmp_path)


def test_packaged_transport_postcommit_unavailable(executed, tmp_path):
    from test_dispatch import test_dispatcher_fencing_and_postcommit_unavailability

    test_dispatcher_fencing_and_postcommit_unavailability(executed, tmp_path)


@pytest.mark.parametrize("disconnect", ["close", "read_timeout"])
def test_client_disconnect_does_not_cancel_or_ack_work(executed, tmp_path, disconnect):
    from execution_support import ControlledQueue, HTTPProcess, token
    from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
    from test_preparation import start
    from test_reports import mutation

    schema = executed.outbox.db.config.schema
    api = HTTPProcess(tmp_path, schema, "api")
    worker = HTTPProcess(tmp_path, schema, "worker")
    blocked = None
    queue = ControlledQueue(tmp_path)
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
            task = queue.tasks()[0]
            blocked = HTTPProcess(tmp_path, schema, "worker", boundary="before_ack")
            body = base64.b64decode(task["httpRequest"]["body"])
            if disconnect == "close":
                stream = socket.create_connection(("127.0.0.1", blocked.ready["port"]))
                header = (
                    "POST /execute HTTP/1.1\r\nHost: localhost\r\n"
                    f"Authorization: {token(tmp_path)}\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
                ).encode()
                stream.sendall(header + body)
                assert blocked.pipe.poll(90)
                event = blocked.pipe.recv()
                stream.close()
            else:
                with ThreadPoolExecutor(1) as pool:
                    response = pool.submit(
                        httpx.post,
                        blocked.url + "/execute",
                        content=body,
                        headers={
                            "Authorization": token(tmp_path),
                            "Content-Type": "application/json",
                        },
                        timeout=httpx.Timeout(90, read=1),
                    )
                    assert blocked.pipe.poll(90)
                    event = blocked.pipe.recv()
                    with pytest.raises(httpx.ReadTimeout):
                        response.result(10)
            assert event["boundary"] == "before_ack"
            oid = intent["operation_id"]
            assert executed.runtime.repository.read("operations", oid)["status"] == "awaiting_human"
            assert queue.tasks()  # No success response was observed by the queue.
            blocked.pipe.send("resume")
            assert queue.deliver(task, worker.url, tmp_path).status_code == 204
            assert len((tmp_path / "draft-model-calls.jsonl").read_text().splitlines()) == 1
            (tmp_path / "disconnect.json").write_text(
                json.dumps(
                    {
                        "kind": disconnect,
                        "event": event,
                        "persisted_before_ack": True,
                        "calls": 1,
                        "redelivery": 204,
                    }
                )
            )
    finally:
        if blocked:
            blocked.close()
        worker.close()
        api.close()
