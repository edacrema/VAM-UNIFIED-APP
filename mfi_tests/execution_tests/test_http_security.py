import json
from dataclasses import replace
from uuid import uuid4

import httpx
import pytest
from execution_support import identity, seed, token
from fastapi.testclient import TestClient

from app.execution_http import create_private_app
from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.infrastructure.gcp.identity import CertificateRequest, GoogleIdentity
from app.shared.infrastructure.gcp.tasks import CloudTasksTransport, TasksConfig
from app.shared.persistence.ports import StorageError


def body(sid, oid):
    return {"version": 1, "session_id": sid, "operation_id": oid, "generation": str(uuid4())}


@pytest.mark.parametrize(
    "changes",
    [
        {"iss": "evil"},
        {"aud": "https://evil.invalid"},
        {"email": "evil@example.com"},
        {"sub": "99"},
        {"email_verified": False},
        {"exp": 1},
        {"iat": 9999999999},
        {"nbf": 9999999999},
        {"exp": "tomorrow"},
    ],
)
def test_real_signature_and_claim_validation(executed, tmp_path, changes):
    auth = identity(tmp_path, "worker")
    with TestClient(create_private_app(identity=auth, delivery=executed.delivery)) as client:
        response = client.post(
            "/execute", json={}, headers={"Authorization": token(tmp_path, **changes)}
        )
        assert response.status_code == 401
    auth.close()


def test_missing_forged_signature_oversize_malformed_and_unknown_version(executed, tmp_path):
    auth = identity(tmp_path, "worker")
    with TestClient(create_private_app(identity=auth, delivery=executed.delivery)) as client:
        assert (
            client.post(
                "/execute", json={}, headers={"X-CloudTasks-TaskName": "trusted"}
            ).status_code
            == 401
        )
        signed = token(tmp_path)
        changed = signed[:-8] + ("AAAAAAAA" if not signed.endswith("AAAAAAAA") else "BBBBBBBB")
        assert (
            client.post("/execute", json={}, headers={"Authorization": changed}).status_code == 401
        )
        headers = {"Authorization": signed, "Content-Type": "application/json"}
        assert client.post("/execute", content=b"x" * 1025, headers=headers).status_code == 413
        for content in [
            b"{",
            b"[]",
            b"null",
            b'{"version":2}',
            json.dumps({**body(str(uuid4()), str(uuid4())), "prompt": "forbidden"}).encode(),
        ]:
            assert client.post("/execute", content=content, headers=headers).status_code == 400
        assert client.get("/health").status_code == 200
        assert client.get("/ready").status_code == 200
        assert client.post("/dependencies", headers=headers).status_code == 200
    auth.close()


def test_targeted_operation_duplicate_mismatch_busy_and_storage(executed, tmp_path, monkeypatch):
    a_sid, a = seed(executed)
    b_sid, b = seed(executed)
    called = []
    executed.delivery.handlers = {
        "draft": lambda ctx: called.append(ctx.operation_id) or "awaiting_human"
    }
    monkeypatch.setattr(
        executed.delivery.queue, "run_once", lambda *a: pytest.fail("global poller")
    )
    auth = identity(tmp_path, "worker")
    with TestClient(create_private_app(identity=auth, delivery=executed.delivery)) as client:
        headers = {"Authorization": token(tmp_path)}
        assert client.post("/execute", json=body(b_sid, a), headers=headers).status_code == 400
        assert client.post("/execute", json=body(a_sid, a), headers=headers).status_code == 204
        assert called == [a]
        assert executed.runtime.repository.read("operations", b)["status"] == "pending"
        assert client.post("/execute", json=body(a_sid, a), headers=headers).status_code == 204
        assert called == [a]
        from app.services.mfi_drafter.operation_runtime import claim

        owner = claim(executed.runtime.repository, b)
        assert client.post("/execute", json=body(b_sid, b), headers=headers).status_code == 503
        owner.finish("uncertain")
        assert client.post("/execute", json=body(b_sid, b), headers=headers).status_code == 204
        monkeypatch.setattr(
            executed.delivery, "inspect", lambda *a: (_ for _ in ()).throw(StorageError())
        )
        assert client.post("/execute", json=body(a_sid, a), headers=headers).status_code == 503
    auth.close()


def test_adapter_constructs_real_requests_sanitizes_and_closes(tmp_path, caplog):
    config = TasksConfig(
        "synthetic",
        "europe-west8",
        "queue",
        "https://worker.invalid/execute",
        "delivery@synthetic.iam.gserviceaccount.com",
        "https://worker.invalid",
    )
    seen = []

    def request(req):
        seen.append(req)
        return httpx.Response(403, text="PRIVATE_SECRET")

    client = httpx.Client(transport=httpx.MockTransport(request))
    transport = CloudTasksTransport(config, lambda: "PRIVATE_TOKEN", client=client)
    msg = DispatchMessage(
        session_id=str(uuid4()), operation_id=str(uuid4()), generation=str(uuid4())
    )
    assert transport.send(msg) == "rejected"
    assert len(seen) == 1 and seen[0].method == "POST"
    assert seen[0].headers["content-type"] == "application/json"
    assert (
        str(seen[0].url)
        == "https://cloudtasks.googleapis.com/v2/projects/synthetic/locations/europe-west8/queues/queue/tasks"
    )
    transport.close()
    transport.close()
    assert client.is_closed
    assert "PRIVATE" not in caplog.text
    for changes in [
        {"project": ""},
        {"worker_url": "http://worker"},
        {"audience": ""},
        {"queue": "x/y"},
        {"service_account": "personal@gmail.com"},
        {"dispatch_deadline": 600},
    ]:
        with pytest.raises(ValueError):
            replace(config, **changes)


def test_cert_transport_failure_retries_and_role_separation(executed, tmp_path):
    auth = identity(tmp_path, "reconciler")
    with TestClient(create_private_app(identity=auth, reconciler=executed.reconciler)) as client:
        assert (
            client.post(
                "/reconcile",
                content=b'{"version":1}',
                headers={"Authorization": token(tmp_path), "Content-Type": "application/json"},
            ).status_code
            == 401
        )
    auth.close()
    auth = GoogleIdentity(
        "https://worker.synthetic",
        "delivery@synthetic.iam.gserviceaccount.com",
        "123456",
        request=CertificateRequest(
            httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(503)))
        ),
    )
    with TestClient(create_private_app(identity=auth, delivery=executed.delivery)) as client:
        assert (
            client.post("/execute", json={}, headers={"Authorization": token(tmp_path)}).status_code
            == 503
        )
    auth.close()


def test_telemetry_export_failure_does_not_affect_delivery(executed):
    from app.shared.infrastructure.telemetry import emit

    class Broken:
        def emit(self, *args):
            raise RuntimeError("exporter unavailable")

    emit(Broken(), "operation_accepted", operation_id=str(uuid4()), token="DO_NOT_LOG")


def test_remote_budget_caps_claim_and_never_extends_local_lease(executed):
    import time
    from datetime import datetime

    from app.services.mfi_drafter.operation_runtime import claim

    _, oid = seed(executed)
    assert claim(executed.runtime.repository, oid, budget_deadline=time.monotonic() - 1) is None
    assert executed.runtime.repository.read("operations", oid)["status"] == "pending"
    context = claim(executed.runtime.repository, oid, budget_deadline=time.monotonic() + 5)
    op = executed.runtime.repository.read("operations", oid)
    assert (
        0
        < (
            datetime.fromisoformat(op["deadline"]) - datetime.fromisoformat(op["started_at"])
        ).total_seconds()
        <= 5
    )
    context.finish()
    _, other = seed(executed)
    context = claim(executed.runtime.repository, other)
    op = executed.runtime.repository.read("operations", other)
    assert (
        299
        < (
            datetime.fromisoformat(op["deadline"]) - datetime.fromisoformat(op["started_at"])
        ).total_seconds()
        <= 301
    )
    context.finish()


def test_configuration_requires_all_server_inputs_and_distinct_identities(executed):
    from app.execution_server import ServerConfig

    with pytest.raises(ValueError, match="Incomplete"):
        ServerConfig.from_environment({})
    values = {
        "MFI_POSTGRES_DSN": "host=127.0.0.1 dbname=synthetic",
        "MFI_POSTGRES_SCHEMA": "mfi_synthetic",
        "MFI_TASKS_PROJECT": "synthetic",
        "MFI_TASKS_REGION": "europe-west8",
        "MFI_TASKS_QUEUE": "queue",
        "MFI_WORKER_URL": "https://worker.synthetic/execute",
        "MFI_WORKER_EMAIL": "worker@synthetic.iam.gserviceaccount.com",
        "MFI_WORKER_AUDIENCE": "https://worker.synthetic",
        "MFI_WORKER_SUBJECT": "123",
        "MFI_RECONCILER_EMAIL": "reconcile@synthetic.iam.gserviceaccount.com",
        "MFI_RECONCILER_SUBJECT": "456",
        "MFI_RECONCILER_AUDIENCE": "https://reconcile.synthetic",
        "MFI_ARTIFACT_BUCKET": "synthetic-bucket",
        "MFI_ARTIFACT_PREFIX": "phase5/synthetic",
        "FRONTEND_ORIGIN": "https://frontend.synthetic",
    }
    config = ServerConfig.from_environment(values)
    assert "dbname=synthetic" not in repr(config)
    for key in values:
        with pytest.raises(ValueError):
            ServerConfig.from_environment({k: v for k, v in values.items() if k != key})
    with pytest.raises(ValueError):
        replace(config, reconciler_subject=config.worker_subject)
    with pytest.raises(ValueError):
        replace(config, concurrency=2)


def test_storage_failure_preserves_local_policy_and_remote_recovery(executed):
    from test_sources import expire

    from app.services.mfi_drafter.operation_runtime import MfiOperationQueue

    local_sid, local_id = seed(executed)

    def broken(context):
        raise StorageError("synthetic storage failure")

    queue = MfiOperationQueue(executed.runtime.repository)
    assert queue.run_operation(local_id, {"draft": broken})
    assert executed.runtime.repository.read("operations", local_id)["status"] == "failed"
    sid, oid = seed(executed)
    calls = []

    def external_then_storage(context):
        context.external_call_started()
        calls.append(context.operation_id)
        raise StorageError("synthetic storage failure after external start")

    executed.delivery.handlers = {"draft": external_then_storage}
    message = DispatchMessage(session_id=sid, operation_id=oid, generation=str(uuid4()))
    assert executed.delivery.deliver(message)[0] == 503
    assert executed.runtime.repository.read("operations", oid)["status"] == "running"
    expire(executed.runtime, oid)
    assert executed.delivery.deliver(message)[0] == 204
    assert executed.runtime.repository.read("operations", oid)["status"] == "uncertain"
    assert calls == [oid]
