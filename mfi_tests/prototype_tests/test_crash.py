"""Kill real processes at production publication boundaries on PostgreSQL."""

import json
import multiprocessing as mp
import os
from uuid import uuid4

import pytest
from cloud_support import runtime
from fastapi.testclient import TestClient
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_preparation import start
from test_reports import mutation
from test_sources import expire

from app.api import create_app
from app.services.mfi_drafter import operation_runtime
from app.services.mfi_drafter.worker import register
from app.shared.infrastructure.config import Settings


def crash_worker(root, schema, boundary, pipe):
    deps, stores = runtime(root, schema)

    def stop(name):
        if name == boundary:
            pipe.send({"boundary": name, "pid": os.getpid()})
            pipe.recv()  # Parent kills this actual interpreter at the observed boundary.

    original_claim = operation_runtime.claim

    def claim(*args, **kwargs):
        result = original_claim(*args, **kwargs)
        if result:
            stop("claim")
        return result

    operation_runtime.claim = claim
    original_generate = deps.model.generate

    def generate(request):
        response = original_generate(request)
        stop("model_response")
        return response

    deps.model.generate = generate
    original_put = deps.artifacts.put_immutable

    def put(content, mime):
        ref = original_put(content, mime)
        if mime == "application/json":
            value = json.loads(content)
            if isinstance(value, dict) and {"finish_reason", "text"} <= value.keys():
                stop("upload")
        return ref

    deps.artifacts.put_immutable = put
    original_publish = operation_runtime.OperationContext.publish

    def publish(self, accept):
        result = original_publish(self, accept)
        with deps.repository.transaction() as tx:
            calls = tx.scan("draft_calls", session_id=self.session_id)
            candidates = tx.scan("draft_candidates", session_id=self.session_id)
            saved = tx.get("operation_results", self.operation_id)
        if any(c["status"] == "received" for c in calls):
            stop("response_saved")
        if candidates:
            stop("candidate_saved")
        if saved:
            stop("domain_published")
        return result

    operation_runtime.OperationContext.publish = publish
    original_finish = operation_runtime.OperationContext.finish

    def finish(self, *args, **kwargs):
        stop("checkpoint_saved")
        return original_finish(self, *args, **kwargs)

    operation_runtime.OperationContext.finish = finish
    register(deps)
    try:
        deps.executor.run_once()
        pipe.send({"boundary": "unexpected-completion", "pid": os.getpid()})
    finally:
        stores.close()


@pytest.mark.parametrize(
    "boundary",
    [
        "claim",
        "model_response",
        "upload",
        "response_saved",
        "candidate_saved",
        "domain_published",
        "checkpoint_saved",
    ],
)
def test_native_crash_recovery(stores, tmp_path, boundary):
    schema = stores.repository.database.config.schema
    deps, owned = runtime(tmp_path, schema)
    try:
        register(deps)
        with TestClient(
            create_app(Settings("local", "http://localhost", tmp_path), deps)
        ) as client:
            accepted, _, _ = start(
                client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1))
            )
            sid = accepted["session_id"]
            base = "/api/v1/mfi/sessions/" + sid
            assert deps.executor.run_once()
            intent, _ = mutation(client, base, "/drafting/start", max_units=1)
            ctx = mp.get_context("spawn")
            parent, child = ctx.Pipe()
            process = ctx.Process(
                target=crash_worker, args=(str(tmp_path), schema, boundary, child)
            )
            process.start()
            try:
                assert parent.poll(60), "Boundary not reached"
                event = parent.recv()
                assert event == {"boundary": boundary, "pid": process.pid}
            finally:
                process.kill()
                process.join(20)
            assert process.exitcode != 0
            expire(deps, intent["operation_id"])
            deps.executor.recover_pending()
            op = deps.repository.read("operations", intent["operation_id"])
            uncertain = boundary in {"model_response", "upload"}
            assert op["status"] == ("uncertain" if uncertain else "pending")
            if uncertain:
                assert not deps.executor.run_once()
                # A duplicate delivery is not authorization for another model call.
                assert len((tmp_path / "draft-model-calls.jsonl").read_text().splitlines()) == 1
                response = client.post(
                    base + "/operations/" + intent["operation_id"] + "/retry",
                    json={
                        "request_id": str(uuid4()),
                        "expected_session_revision": client.get(base).json()["revision"],
                        "expected_operation_attempt": 1,
                    },
                )
                assert response.status_code == 202, response.text
            if boundary == "upload":
                with deps.artifacts.transport.connect() as db:
                    objects = {row[0] for row in db.execute("SELECT id FROM objects")}
                with deps.repository.database.connection() as db:
                    referenced = {
                        r["artifact_id"]
                        for r in db.execute("SELECT artifact_id FROM artifact_generations")
                    }
                assert objects - referenced  # real orphan, no GC or overwrite
            # Restart the worker composition, preserving PostgreSQL and objects.
            resumed, resumed_stores = runtime(tmp_path, schema)
            try:
                register(resumed)
                assert resumed.executor.run_once()
                assert not resumed.executor.run_once()
                assert client.get(base).json()["status"] == "awaiting_review"
                calls = (tmp_path / "draft-model-calls.jsonl").read_text().splitlines()
                assert len(calls) == (2 if uncertain else 1)
                with resumed.repository.transaction() as tx:
                    assert len(tx.scan("draft_candidates", session_id=sid)) == 1
                    assert not tx.scan("confirmations", session_id=sid)
                (tmp_path / "crash-receipt.json").write_text(
                    json.dumps(
                        {
                            **event,
                            "exit_code": process.exitcode,
                            "calls": len(calls),
                            "explicit_retry": uncertain,
                            "restored": "awaiting_review",
                        }
                    )
                )
            finally:
                resumed_stores.close()
    finally:
        owned.close()
