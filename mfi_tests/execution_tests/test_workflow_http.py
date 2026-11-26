"""Real API, two private HTTP workers and private reconciler in four processes."""

import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import httpx
from execution_support import HTTPWorkers
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_full_review import complete, confirm, reopen, visible
from test_preparation import start
from test_reports import assembled, exported, mutation


def test_http_dispatch_full_workflow_all_producers_and_duplicate_delivery(executed, tmp_path):
    runners = HTTPWorkers(tmp_path, executed.outbox.db.config.schema)
    try:
        with httpx.Client(base_url=runners.api.url, timeout=30) as client:
            deps = SimpleNamespace(executor=runners)
            accepted, _, _ = start(
                client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=2))
            )
            sid = accepted["session_id"]
            base = "/api/v1/mfi/sessions/" + sid
            # Command committed, API dies before any dispatch. New API sees it.
            from execution_support import HTTPProcess, token

            old_api = runners.api.ready["pid"]
            runners.api.close()
            runners.api = HTTPProcess(tmp_path, executed.outbox.db.config.schema, "api")
        with httpx.Client(base_url=runners.api.url, timeout=30) as client:
            assert runners.api.ready["pid"] != old_api
            response = httpx.post(
                runners.reconciler.url + "/reconcile",
                content=b'{"version":1}',
                headers={
                    "Authorization": token(tmp_path, "reconciler"),
                    "Content-Type": "application/json",
                },
                timeout=30,
            )
            assert response.status_code == 200
            task = runners.queue.tasks()[0]
            with ThreadPoolExecutor(2) as pool:
                responses = list(
                    pool.map(
                        lambda w: runners.queue.deliver(task, w.url, tmp_path), runners.workers
                    )
                )
            assert all(r.status_code in {204, 503} for r in responses)
            assert any(r.status_code == 204 for r in responses)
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
            assert (
                client.post(
                    base + "/units/" + session["active_unit_id"] + "/rewrite", json=body
                ).status_code
                == 202
            )
            assert runners.run_once()
            assert client.get(base).json()["active_unit_id"] == session["active_unit_id"]
            complete(deps, client, base)
            reviewed = (tmp_path, sid, deps, client, base)
            calls_before = (tmp_path / "draft-model-calls.jsonl").read_bytes()
            snapshot, _ = assembled(reviewed)
            docx, export = exported(reviewed, snapshot)
            assert (tmp_path / "draft-model-calls.jsonl").read_bytes() == calls_before
            # Out-of-order, duplicate old task after terminal state: no model.
            assert runners.queue.deliver(task, runners.workers[1].url, tmp_path).status_code == 204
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
            assert (
                client.get(base + "/exports/" + export["export_id"] + "/download").content == docx
            )
            with executed.outbox.db.connection() as db:
                rows = db.execute(
                    "SELECT r.value->>'kind' AS kind,r.id,o.operation_id FROM records r "
                    "LEFT JOIN dispatch_outbox o ON o.operation_id=r.id "
                    "WHERE r.collection='operations'"
                ).fetchall()
                assert all(r["id"] == r["operation_id"] for r in rows)
                kinds = {r["kind"] for r in rows}
                assert {
                    "prepare",
                    "draft",
                    "confirm",
                    "rewrite",
                    "reopen",
                    "assemble",
                    "export",
                } <= kinds
                assert not db.execute(
                    "SELECT * FROM records WHERE collection='operations' AND value->>'status' IN ('pending','running')"
                ).fetchall()
            (tmp_path / "workflow-receipt.json").write_text(
                json.dumps(
                    {
                        "events": runners.events,
                        "kinds": sorted(kinds),
                        "operations": len(rows),
                        "calls": len(
                            (tmp_path / "draft-model-calls.jsonl").read_text().splitlines()
                        ),
                        "snapshot": snapshot,
                        "second_snapshot": second,
                        "export_sha256": export["artifact"]["sha256"],
                        "cloud": False,
                        "queue": "durable controlled SQLite transport",
                        "old_api_pid": old_api,
                        "new_api_pid": runners.api.ready["pid"],
                    },
                    indent=2,
                )
            )
    finally:
        runners.close()
