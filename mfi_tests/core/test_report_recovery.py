# ruff: noqa: F811
"""Native interpreter deaths with a coherent domain/checkpoint/artifact bundle."""

import json
import os
import socket
import subprocess
import time
from uuid import uuid4

import httpx
import pytest
from subprocess_support import fault_marker, python_child
from test_full_review import reopen
from test_reports import ROOT, assembled, mutation, reviewed, reviewed_seed  # noqa: F401
from test_sources import analytical_seed, expire, wait_boundary  # noqa: F401


def child(root, boundary=""):
    marker, env = fault_marker(
        root, {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]), "PYTHONUTF8": "1"}
    )
    args, env = python_child(["mfi_tests/core/report_process.py", str(root), "--boundary", boundary], env)
    with (root / ("report-child-" + uuid4().hex + ".log")).open("w") as log:
        process = subprocess.Popen(args, cwd=ROOT, env=env, stdout=log, stderr=log)
    process.boundary_path = marker
    return process


@pytest.mark.parametrize(
    "boundary",
    ["blocks_written", "snapshot_published", "docx_written", "export_staged", "export_published"],
)
def test_native_output_recovery(reviewed, boundary):
    root, sid, deps, client, base = reviewed
    if boundary in {"blocks_written", "snapshot_published"}:
        op, body = mutation(client, base, "/reports/assemble")
    else:
        snapshot_id, _ = assembled(reviewed)
        op, body = mutation(client, base, "/exports", report_snapshot_id=snapshot_id)
    before_calls = len(deps.model.requests)
    before_events = []
    with deps.repository.transaction() as tx:
        before_events = tx.scan("confirmations", session_id=sid)
    process = child(root, boundary)
    wait_boundary(root, process)
    assert process.poll() is not None
    staged = deps.repository.read("report_export_bytes", body["request_id"])
    expire(deps, op["operation_id"])
    restarted = child(root)
    assert restarted.wait(60) == 0
    assert deps.repository.read("operations", op["operation_id"])["status"] == "succeeded"
    assert len(deps.model.requests) == before_calls
    assert not (root / "draft-model-calls.jsonl").exists()
    assert not deps.executor.run_once()
    with deps.repository.transaction() as tx:
        assert tx.scan("confirmations", session_id=sid) == before_events
        assert len(tx.scan("report_snapshots", session_id=sid)) == 1
        exports = tx.scan("report_exports", session_id=sid)
        assert len(exports) == (0 if boundary in {"blocks_written", "snapshot_published"} else 1)
        if staged:
            assert exports[0]["artifact"] == staged["artifact"]
    (root / "native-recovery.json").write_text(
        json.dumps(
            {
                "boundary": boundary,
                "killed_pid": process.pid,
                "exit_code": process.returncode,
                "restart_pid": restarted.pid,
                "operation_id": op["operation_id"],
            }
        ),
        encoding="utf-8",
    )


def test_native_reopen_while_output_is_staged(reviewed):
    root, sid, deps, client, base = reviewed
    snapshot_id, _ = assembled(reviewed)
    op, _ = mutation(client, base, "/exports", report_snapshot_id=snapshot_id)
    process = child(root, "export_staged")
    wait_boundary(root, process)
    assert process.poll() is not None
    target = deps.repository.read("sessions", sid)["ordered_unit_ids"][-2]
    reopen(client, base, target)
    assert deps.repository.read("operations", op["operation_id"])["status"] == "obsolete"
    assert not client.get(base + "/reports/" + snapshot_id).json()["output"]["current"]
    assert client.get(base + "/reports/" + snapshot_id).json()["output"]["exports"] == []
    # Reopen owns the slot; old deterministic publication cannot revive itself.
    from test_drafting_recovery import child as draft_child

    resumed = draft_child(root)
    assert resumed.wait(60) == 0
    assert client.get(base).json()["status"] == "awaiting_review"


def test_native_api_acceptance_before_dispatch_is_replayable(reviewed):
    root, sid, deps, client, base = reviewed
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    def api():
        args, env = python_child(
            ["mfi_tests/core/qa_server.py", "api", str(root), "--port", str(port)],
            {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]), "PYTHONUTF8": "1"},
        )
        with (root / ("report-api-" + uuid4().hex + ".log")).open("w") as log:
            process = subprocess.Popen(args, cwd=ROOT, env=env, stdout=log, stderr=log)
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
        raise AssertionError(f"API startup failed: {root}")

    with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30, trust_env=False) as http:
        for suffix in ("/reports/assemble", "/exports"):
            extra = (
                {}
                if suffix.endswith("assemble")
                else {"report_snapshot_id": client.get(base).json()["current_report_snapshot_id"]}
            )
            process = api()
            try:
                op, body = mutation(http, base, suffix, **extra)
            finally:
                process.kill()
                assert process.wait(10) is not None
                (root / f"api-{process.pid}.death.json").write_text(
                    json.dumps(
                        {
                            "pid": process.pid,
                            "boundary": suffix + "_intent_committed",
                            "exit_code": process.returncode,
                        }
                    ),
                    encoding="utf-8",
                )
            restarted = api()
            try:
                assert http.post(base + suffix, json=body).json()["replayed"]
                assert deps.repository.read("operations", op["operation_id"])["status"] == "pending"
            finally:
                restarted.kill()
                assert restarted.wait(10) is not None
                (root / f"api-{restarted.pid}.death.json").write_text(
                    json.dumps(
                        {
                            "pid": restarted.pid,
                            "boundary": suffix + "_intent_replayed",
                            "exit_code": restarted.returncode,
                        }
                    ),
                    encoding="utf-8",
                )
            worker = child(root)
            assert worker.wait(60) == 0
            assert deps.repository.read("operations", op["operation_id"])["status"] == "succeeded"
