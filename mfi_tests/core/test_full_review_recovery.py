# ruff: noqa: F811
"""Kill actual native API/worker processes around accepted Round 5 boundaries."""

import json
import os
import socket
import subprocess
import time
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from subprocess_support import python_child
from test_drafting import current
from test_drafting_recovery import child, restored
from test_full_review import complete, confirm, full, reopen, visible
from test_sources import analytical_seed, expire, wait_boundary  # noqa: F401

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("boundary", ["response_saved", "unreturned_call", "revision_published"])
def test_rewrite_worker_kill_reuses_received_output(analytical_seed, boundary):
    root, _, deps, client, base, _, _ = full(analytical_seed)
    session, _, body = visible(
        client, base, "Exact pre-dispatch rewrite text", "Exact durable instruction"
    )
    result = client.post(base + "/units/" + session["active_unit_id"] + "/rewrite", json=body)
    assert result.status_code == 202, result.text
    operation_id = result.json()["operation_id"]
    process = child(root, boundary)
    wait_boundary(root, process)
    assert process.poll() is not None
    expire(deps, operation_id)
    recovered = restored(root)
    recovered.executor.recover_pending()
    if boundary == "unreturned_call":
        assert recovered.repository.read("operations", operation_id)["status"] == "uncertain"
        retry = client.post(
            base + "/operations/" + operation_id + "/retry",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": client.get(base).json()["revision"],
                "expected_operation_attempt": 1,
            },
        )
        assert retry.status_code == 202, retry.text
    process = child(root)
    assert process.wait(45) == 0
    session, detail = current(client, base)
    assert session["status"] == "awaiting_review"
    assert detail["unit"]["working_comment"] == body["comment"]
    requests = [
        json.loads(line)
        for line in (root / "draft-model-calls.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(requests) == (3 if boundary == "unreturned_call" else 2)
    payload = json.loads(requests[-1]["input_text"])
    assert payload["rewrite_input"]["comment"] == body["comment"]
    assert "Exact pre-dispatch rewrite text" in json.dumps(payload["rewrite_input"]["document"])
    assert not restored(root).executor.run_once()


def test_real_api_acceptance_kills_and_summary_response_recovery(analytical_seed):
    root, sid, deps, local, base, _, _ = full(analytical_seed)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    def api():
        log = (root / ("round5-api-" + uuid4().hex + ".log")).open("w")
        args, env = python_child(
            ["mfi_tests/core/qa_server.py", "api", str(root), "--port", str(port)],
            {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]), "PYTHONUTF8": "1"},
        )
        process = subprocess.Popen(args, cwd=ROOT, env=env, stdout=log, stderr=log)
        log.close()
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline and process.poll() is None:
            try:
                if (
                    httpx.get(
                        f"http://127.0.0.1:{port}/api/v1/health", timeout=1, trust_env=False
                    ).status_code
                    == 200
                ):
                    assert (
                        httpx.get(
                            f"http://127.0.0.1:{port}/qa/runtime", timeout=1, trust_env=False
                        ).json()["pid"]
                        == process.pid
                    )
                    return process
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        process.kill()
        process.wait(10)
        raise AssertionError(f"API failed to start; evidence: {root}")

    def stop(process, boundary):
        process.kill()
        assert process.wait(10) is not None
        (root / f"api-{process.pid}.death.json").write_text(
            json.dumps({"pid": process.pid, "boundary": boundary, "exit_code": process.returncode}),
            encoding="utf-8",
        )

    with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=25, trust_env=False) as http:
        process = api()
        try:
            session, _, body = visible(
                http, base, "Accepted before worker dispatch", "Survives API kill"
            )
            url = base + "/units/" + session["active_unit_id"] + "/rewrite"
            accepted = http.post(url, json=body)
            assert accepted.status_code == 202, accepted.text
        finally:
            stop(process, "rewrite_intent_committed")
        process = api()
        try:
            assert http.post(url, json=body).json()["replayed"]
            assert current(http, base)[1]["unit"]["working_comment"] == body["comment"]
        finally:
            stop(process, "rewrite_intent_replayed")
        worker = child(root)
        assert worker.wait(45) == 0
        confirm(local, base)
        assert deps.executor.run_once()
        target = local.get(base + "/unit-plan").json()["units"][0]["unit_id"]
        suspended = current(local, base)[0]["active_unit_id"]
        process = api()
        try:
            reopen(
                http, base, target, "Suspended through API death", "Suspended comment through death"
            )
        finally:
            stop(process, "reopen_intent_committed")  # graph still at its old interrupt
        worker = child(root)
        assert worker.wait(45) == 0
        process = api()
        try:
            accepted = confirm(http, base, "Changed upstream before dispatch")
            units = http.get(base + "/unit-plan").json()["units"]
            assert next(u for u in units if u["unit_id"] == suspended)["status"] == "needs_review"
        finally:
            stop(process, "confirmation_invalidation_successor_committed")
        worker = child(root)
        assert worker.wait(45) == 0
        detail = current(local, base)[1]
        assert detail["working_revision"]["plain_text"].endswith("Suspended through API death")
        assert detail["unit"]["working_comment"] == "Suspended comment through death"
        complete(deps, local, base)
        units = local.get(base + "/unit-plan").json()["units"]
        reopen(local, base, units[-2]["unit_id"])
        worker = child(root)
        assert worker.wait(45) == 0
        process = api()
        try:
            accepted = confirm(http, base, "Country change requiring a new summary")
        finally:
            stop(process, "country_confirmation_summary_successor_committed")
        before = len((root / "draft-model-calls.jsonl").read_text(encoding="utf-8").splitlines())
        worker = child(root, "response_saved")
        wait_boundary(root, worker)
        expire(deps, accepted["next_operation_id"])
        worker = child(root)
        assert worker.wait(45) == 0
        assert (
            len((root / "draft-model-calls.jsonl").read_text(encoding="utf-8").splitlines())
            == before + 1
        )
        assert current(local, base)[1]["unit"]["kind"] == "executive_summary"
        complete(deps, local, base)
        with deps.repository.transaction() as tx:
            events = tx.scan("confirmations", session_id=sid)
            assert len({e["request_id"] for e in events}) == len(events)
        assert local.get(base).json()["status"] == "review_complete"
