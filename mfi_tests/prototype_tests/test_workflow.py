"""Real HTTP API process and two worker processes, all on PostgreSQL.

Object transport is the explicit durable controlled transport; model/retrieval
are synthetic. Graphs, commands, checkpoints, renderer and HTTP are production.
"""

import hashlib
import json
import multiprocessing as mp
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
from cloud_support import runtime
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_full_review import complete, confirm, reopen, visible
from test_preparation import start
from test_reports import assembled, exported, mutation

from app.services.mfi_drafter.worker import register

ROOT = Path(__file__).resolve().parents[2]


def worker(root, schema, pipe):
    deps, stores = runtime(root, schema)
    register(deps)
    pipe.send({"event": "ready", "pid": os.getpid()})
    try:
        while pipe.recv() == "run":
            pipe.send({"event": "ran", "pid": os.getpid(), "worked": deps.executor.run_once()})
    finally:
        stores.close()


class Workers:
    def __init__(self, root, schema):
        self.events, self.children, self.pipes = [], [], []
        ctx = mp.get_context("spawn")
        for _ in range(2):
            parent, child = ctx.Pipe()
            process = ctx.Process(target=worker, args=(str(root), schema, child))
            process.start()
            self.children.append(process)
            self.pipes.append(parent)
            assert parent.poll(30)
            self.events.append(parent.recv())
        assert len({event["pid"] for event in self.events}) == 2

    def run_once(self):
        for pipe in self.pipes:
            pipe.send("run")
        events = []
        for pipe in self.pipes:
            assert pipe.poll(180), "worker did not finish within test bound"
            events.append(pipe.recv())
        self.events.extend(events)
        assert sum(event["worked"] for event in events) <= 1
        return any(event["worked"] for event in events)

    def close(self):
        for pipe, process in zip(self.pipes, self.children, strict=True):
            if process.is_alive():
                pipe.send("stop")
            process.join(20)
            if process.is_alive():
                process.terminate()
                process.join(10)
            assert process.exitcode == 0


def test_separate_api_two_workers_complete_review_restart(stores, tmp_path):
    schema = stores.repository.database.config.schema
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    log = (tmp_path / "api.log").open("w")
    api = subprocess.Popen(
        [
            sys.executable,
            str(ROOT / "scripts/cloud_prototype.py"),
            "api",
            "--root",
            str(tmp_path),
            "--schema",
            schema,
            "--port",
            str(port),
        ],
        cwd=ROOT,
        stdout=log,
        stderr=subprocess.STDOUT,
        env={**os.environ, "PYTHON_DOTENV_DISABLED": "1"},
    )
    runners = None
    try:
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30) as client:
            for _ in range(150):
                if api.poll() is not None:
                    raise AssertionError((tmp_path / "api.log").read_text())
                try:
                    if client.get("/api/v1/health").status_code == 200:
                        break
                except httpx.TransportError:
                    pass
                time.sleep(0.1)
            else:
                raise AssertionError("API startup timeout")
            runners = Workers(tmp_path, schema)
            deps = SimpleNamespace(executor=runners)
            accepted, _, _ = start(
                client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=2))
            )
            sid = accepted["session_id"]
            base = "/api/v1/mfi/sessions/" + sid
            assert runners.run_once()
            assert client.get(base + "/preparation").json()["status"] == "ready"
            mutation(client, base, "/drafting/start", max_units=1)
            assert runners.run_once()
            session, detail, body = visible(client, base, "Exact saved human text")
            save = {
                k: v
                for k, v in body.items()
                if k not in ("expected_evidence_version_id", "dependencies")
            }
            assert (
                client.put(
                    base + "/units/" + session["active_unit_id"] + "/draft", json=save
                ).status_code
                == 200
            )
            assert not runners.run_once()
            first = session["active_unit_id"]
            confirm(client, base, "Exact separately confirmed text")
            assert runners.run_once()
            mutation(client, base, "/drafting/continue")
            assert runners.run_once()
            session, detail, body = visible(client, base, "Exact rewrite input", "Exact comment")
            rewrite = client.post(
                base + "/units/" + session["active_unit_id"] + "/rewrite", json=body
            )
            assert rewrite.status_code == 202, rewrite.text
            assert runners.run_once()
            assert client.get(base).json()["active_unit_id"] == session["active_unit_id"]
            assert (
                client.get(base + "/units/" + session["active_unit_id"]).json()["unit"]["status"]
                != "confirmed"
            )
            complete(deps, client, base)
            reviewed = (tmp_path, sid, deps, client, base)
            calls_before = (tmp_path / "draft-model-calls.jsonl").read_bytes()
            snapshot, _ = assembled(reviewed)
            docx, export = exported(reviewed, snapshot)
            assert (tmp_path / "draft-model-calls.jsonl").read_bytes() == calls_before
            reopen(client, base, first)
            assert runners.run_once()
            confirm(client, base, "Changed confirmed body")
            assert any(
                u["status"] == "needs_review"
                for u in client.get(base + "/unit-plan").json()["units"]
            )
            assert runners.run_once()
            complete(deps, client, base)
            second, _ = assembled(reviewed)
            assert second != snapshot
            events = runners.events
            runners.close()
            runners = Workers(tmp_path, schema)
            assert not runners.run_once()
            restored = client.get(base + "/exports/" + export["export_id"] + "/download")
            assert restored.content == docx
            assert hashlib.sha256(restored.content).hexdigest() == export["artifact"]["sha256"]
            with stores.repository.transaction() as tx:
                calls = tx.scan("draft_calls", session_id=sid)
                packages = tx.scan("draft_packages", session_id=sid)
                assert calls and packages
                assert all(
                    "mfi-prompt-4b-v1" in p["configuration"]["template_version"] for p in packages
                )
                assert len(tx.scan("report_snapshots", session_id=sid)) == 2
            (tmp_path / "workflow-receipt.json").write_text(
                json.dumps(
                    {
                        "api_pid": api.pid,
                        "events": [*events, *runners.events],
                        "session_id": sid,
                        "schema": schema,
                        "snapshot": snapshot,
                        "second_snapshot": second,
                        "export_sha256": export["artifact"]["sha256"],
                        "calls": len(calls),
                        "adapters": [
                            "postgres-repository",
                            "postgres-checkpoints",
                            "gcs-controlled-transport",
                        ],
                    },
                    indent=2,
                )
            )
    finally:
        if runners:
            runners.close()
        api.terminate()
        api.wait(20)
        log.close()
