# ruff: noqa: F811
import json
import os
import subprocess
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest
from draft_model import DraftModel
from round03_support import dependencies
from subprocess_support import fault_marker, python_child
from test_drafting import command, current, setup
from test_sources import analytical_seed, expire, wait_boundary  # noqa: F401

from app.services.mfi_drafter.worker import register

ROOT = Path(__file__).resolve().parents[2]


def child(root, boundary=""):
    output = (root / ("draft-child-" + uuid4().hex + ".log")).open("w")
    marker, environment = fault_marker(
        root, {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]), "PYTHONUTF8": "1"}
    )
    arguments, environment = python_child(
        ["mfi_tests/core/drafting_process.py", str(root), "--boundary", boundary],
        environment,
    )
    p = subprocess.Popen(
        arguments,
        cwd=ROOT,
        env=environment,
        stdout=output,
        stderr=output,
    )
    p.boundary_path = marker
    output.close()
    return p


def restored(root):
    deps = replace(dependencies(root), model=DraftModel(root=root))
    register(deps)
    return deps


@pytest.mark.parametrize(
    "boundary",
    [
        "response_bytes",
        "response_saved",
        "revision_published",
        "review_interrupt",
        "unreturned_call",
    ],
)
def test_actual_draft_restart(analytical_seed, boundary):
    root, sid, deps, client, base, _, accepted = setup(analytical_seed)
    process = child(root, boundary)
    wait_boundary(root, process)
    if boundary != "review_interrupt":
        expire(deps, accepted["operation_id"])
    recovered = restored(root)
    recovered.executor.recover_pending()
    if boundary in {"unreturned_call", "response_bytes"}:
        assert (
            recovered.repository.read("operations", accepted["operation_id"])["status"]
            == "uncertain"
        )
        result = client.post(
            base + "/operations/" + accepted["operation_id"] + "/retry",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": client.get(base).json()["revision"],
                "expected_operation_attempt": 1,
            },
        )
        assert result.status_code == 202, result.text
    process = child(root)
    assert process.wait(30) == 0
    session, detail = current(client, base)
    assert session["status"] == "awaiting_review" and not session["active_operation_id"]
    calls = (root / "draft-model-calls.jsonl").read_text().splitlines()
    assert len(calls) == (2 if boundary in {"unreturned_call", "response_bytes"} else 1)
    saved = command(session, detail, "Working edits after restart – exact")
    assert (
        client.put(base + "/units/" + session["active_unit_id"] + "/draft", json=saved).status_code
        == 200
    )
    process = child(root)
    assert process.wait(30) == 0
    session, detail = current(client, base)
    assert "Working edits after restart" in detail["working_revision"]["plain_text"]
    body = command(session, detail, "CURRENT editor before debounce – exact")
    body.update(
        expected_evidence_version_id=session["evidence_version_id"],
        dependencies=detail["unit"]["dependencies"],
    )
    url = base + "/units/" + session["active_unit_id"] + "/confirm"
    accepted_confirm = client.post(url, json=body)
    assert accepted_confirm.status_code == 200, accepted_confirm.text
    # Exit the caller before successor dispatch; a new worker must consume durable intent.
    assert client.post(url, json=body).json()["replayed"]
    process = child(root, "revision_published")
    wait_boundary(root, process)
    expire(deps, accepted_confirm.json()["next_operation_id"])
    process = child(root)
    assert process.wait(30) == 0
    second = current(client, base)
    assert second[0]["status"] == "awaiting_review"
    calls = [
        json.loads(line) for line in (root / "draft-model-calls.jsonl").read_text().splitlines()
    ]
    assert len(calls) == (3 if boundary in {"unreturned_call", "response_bytes"} else 2)
    assert "CURRENT editor before debounce" in calls[-1]["input_text"]
    with deps.repository.transaction() as tx:
        assert len(tx.scan("confirmations", session_id=sid)) == 1
    assert not restored(root).executor.run_once()


def test_actual_api_restart_restores_working_review_and_commit(analytical_seed):
    import socket
    import time

    import httpx

    root, sid, deps, client, base, _, _ = setup(analytical_seed)
    process = child(root)
    assert process.wait(30) == 0
    session, detail = current(client, base)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    def api():
        output = (root / ("api-" + uuid4().hex + ".log")).open("w")
        arguments, environment = python_child(
            ["mfi_tests/core/qa_server.py", "api", str(root), "--port", str(port)],
            {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]), "PYTHONUTF8": "1"},
        )
        process = subprocess.Popen(
            arguments,
            cwd=ROOT,
            env=environment,
            stdout=output,
            stderr=output,
        )
        output.close()
        until = time.monotonic() + 40
        while True:
            try:
                if (
                    httpx.get(
                        f"http://127.0.0.1:{port}/api/v1/health", timeout=1, trust_env=False
                    ).status_code
                    == 200
                ):
                    return process
            except httpx.HTTPError:
                pass
            if process.poll() is not None or time.monotonic() > until:
                process.kill()
                process.wait(10)
                raise AssertionError(f"API startup failed; inspect {root}")
            time.sleep(0.1)

    process = api()
    http = httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=15, trust_env=False)
    try:
        saved = command(session, detail, "Persisted through an actual API restart")
        result = http.put(base + "/units/" + session["active_unit_id"] + "/draft", json=saved)
        assert result.status_code == 200, result.text
    finally:
        process.terminate()
        process.wait(10)
    process = api()
    try:
        session = http.get(base).json()
        detail = http.get(base + "/units/" + session["active_unit_id"]).json()
        assert "Persisted through an actual API restart" in detail["working_revision"]["plain_text"]
        assert len((root / "draft-model-calls.jsonl").read_text().splitlines()) == 1
        body = command(session, detail, "Exact unsaved acceptance after API restart")
        body.update(
            expected_evidence_version_id=session["evidence_version_id"],
            dependencies=detail["unit"]["dependencies"],
        )
        url = base + "/units/" + session["active_unit_id"] + "/confirm"
        accepted = http.post(url, json=body)
        assert accepted.status_code == 200, accepted.text
        assert http.post(url, json=body).json()["replayed"]
    finally:
        process.terminate()
        process.wait(10)
        http.close()
    process = child(root)
    assert process.wait(30) == 0
    with deps.repository.transaction() as tx:
        assert len(tx.scan("confirmations", session_id=sid)) == 1
    assert (
        "Exact unsaved acceptance after API restart"
        in (root / "draft-model-calls.jsonl").read_text()
    )
