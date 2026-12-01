import json
import os
import shutil
import sqlite3
import subprocess
import time
from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from round03_support import calls, dependencies, scenario
from subprocess_support import fault_marker, python_child
from test_preparation import start

from app.api import create_app
from app.services.mfi_drafter import operation_runtime
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.source_policy import SOURCE_POLICY
from app.services.mfi_drafter.source_service import read_sources
from app.services.mfi_drafter.worker import register
from app.shared.context.articles.models import SourceFailure
from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.infrastructure.config import Settings
from app.shared.persistence.records import update

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def analytical_seed():
    root = ROOT / "qa/p05" / ("seed-" + uuid4().hex)
    root.mkdir(parents=True)
    scenario(root)
    deps = dependencies(root)
    settings = Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(root)})
    client = TestClient(create_app(settings, deps))
    accepted, _, _ = start(
        client, build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=2))
    )
    sid = accepted["session_id"]
    # Generate a genuine completed Round 2 namespace to test explicit continuation.
    with deps.repository.transaction() as tx:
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
    register(deps)
    assert deps.executor.run_once()
    assert client.get(f"/api/v1/mfi/sessions/{sid}/preparation").json()["status"] == "partial"
    return root, sid


def copy_seed(seed, phase="p05"):
    source, sid = seed
    root = ROOT / "qa" / phase / ("run-" + uuid4().hex)
    root.mkdir(parents=True)
    shutil.copytree(source / "artifacts", root / "artifacts")
    shutil.copytree(source / "checkpoints", root / "checkpoints")
    with (
        sqlite3.connect(source / "domain.sqlite") as old,
        sqlite3.connect(root / "domain.sqlite") as new,
    ):
        old.backup(new)
    scenario(root)
    deps = dependencies(root)
    settings = Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(root)})
    client = TestClient(create_app(settings, deps))
    base = f"/api/v1/mfi/sessions/{sid}"
    before = client.get(base).json()
    body = {"request_id": str(uuid4()), "expected_session_revision": before["revision"]}
    result = client.post(base + "/preparation/continue", json=body)
    assert result.status_code == 202, result.text
    assert client.post(base + "/preparation/continue", json=body).json()["replayed"]
    register(deps)
    return root, sid, deps, client, base, result.json()


def decision(client, base, action):
    state = client.get(base + "/sources").json()
    return {
        "request_id": str(uuid4()),
        "expected_session_revision": client.get(base).json()["revision"],
        "decision": action,
        "failed_sources": [
            {"outcome_id": o["outcome_id"], "revision": o["revision"]}
            for o in state["outcomes"]
            if o["status"] == "failed"
        ],
    }


@pytest.mark.parametrize("remaining_seconds", [100, 4, -1])
def test_source_requests_use_remaining_budget_and_preserve_partial_results(
    analytical_seed, monkeypatch, remaining_seconds
):
    root, sid, deps, client, base, accepted = copy_seed(analytical_seed)
    started = now()
    elapsed = {"seconds": 0}
    monkeypatch.setattr(
        operation_runtime, "now", lambda: started + timedelta(seconds=elapsed["seconds"])
    )
    timeouts = []

    def transport(request):
        timeouts.append(request.extensions["timeout"]["read"])
        elapsed["seconds"] = 300 - remaining_seconds
        rows = (
            [
                {
                    "id": "budget-article",
                    "type": "Analysis",
                    "title": "Recovered article",
                    "body": "An article returned before the operation budget ran low.",
                }
            ]
            if len(timeouts) == 1
            else []
        )
        return httpx.Response(
            200,
            json={
                "data": rows,
                "meta": {"total": len(rows), "page": 1, "perPage": 8, "hasMore": False},
            },
        )

    original = deps.sources["seerist"]
    deps.sources["seerist"] = SeeristRetriever(
        "synthetic", transport=httpx.MockTransport(transport), policy=SOURCE_POLICY
    )
    assert deps.executor.run_once(lease_seconds=300)
    oid = accepted["operation_id"]
    state = client.get(base + "/sources").json()
    good = state["outcomes"][0]
    assert good["provider"] == "reliefweb" and good["status"] == "succeeded"
    if remaining_seconds < 0:
        deps.executor.recover_pending()
        assert deps.repository.read("operations", oid)["status"] == "uncertain"
        assert len(state["outcomes"]) == 1
        assert timeouts == [30]
        return
    outcome = next(o for o in state["outcomes"] if o["provider"] == "seerist")
    operation = deps.repository.read("operations", oid)
    assert not operation["external_started"]
    with deps.repository.transaction() as tx:
        attempt = next(
            a for a in tx.scan("source_attempts", session_id=sid) if a["provider"] == "seerist"
        )
    assert attempt["completed_at"]
    if remaining_seconds == 100:
        assert timeouts == [30, 23.75, 23.75]
        assert outcome["status"] == "succeeded"
        assert len(outcome["sources"]) == 1
        assert client.get(base + "/preparation").json()["retrieval"] == "succeeded"
        return
    assert timeouts == [30]
    assert outcome["diagnostic_code"] == "execution_budget_exhausted"
    assert outcome["status"] == "failed"
    assert outcome["sources"] == []
    assert len(attempt["recoverable_sources"]) == 1
    assert client.get(base).json()["status"] == "awaiting_context_decision"
    # The existing retry command gets a fresh budget and reuses saved ReliefWeb.
    elapsed["seconds"] = 0
    deps.sources["seerist"] = original
    response = client.post(base + "/context-decision", json=decision(client, base, "retry_failed"))
    assert response.status_code == 202
    assert deps.executor.run_once()
    retried = client.get(base + "/sources").json()["outcomes"]
    assert retried[0] == good
    assert retried[1]["status"] == "succeeded"
    assert len(calls(root, "reliefweb")) == 1


@pytest.mark.parametrize(
    "rw,sr",
    [
        ("ok", "ok"),
        ("failed", "ok"),
        ("ok", "failed"),
        ("failed", "failed"),
        ("empty", "empty"),
        ("metadata", "metadata"),
    ],
)
def test_source_outcomes_interrupt_reads_and_continue(analytical_seed, rw, sr):
    root, sid, deps, client, base, _ = copy_seed(analytical_seed)
    scenario(root, reliefweb=rw, seerist=sr)
    assert deps.executor.run_once()
    state = client.get(base + "/sources").json()
    assert [o["status"] for o in state["outcomes"]] == [
        "failed" if v == "failed" else "no_results" if v == "empty" else "succeeded"
        for v in (rw, sr)
    ]
    assert "configuration" not in state["outcomes"][1]
    assert client.get(base + "/articles").status_code == 404
    internal_state = read_sources(deps, UUID(sid))
    configuration = internal_state.outcomes[1].configuration
    assert configuration["api_contract"] == "seerist-content-search-v2"
    assert configuration["content_type"] == "Analysis"
    assert configuration["authentication"] == "bearer"
    assert "synthetic-key" not in json.dumps(configuration)
    for outcome in internal_state.outcomes:
        for source in outcome.sources:
            assert (source.article is not None) == (source.quality == "full_text")
            assert client.get(base + f"/articles/{source.source_id}").status_code == 404
    if "failed" in (rw, sr):
        session = client.get(base).json()
        assert (
            session["status"] == "awaiting_context_decision"
            and session["active_operation_id"] is None
        )
        with deps.checkpoints.open("mfi-preparation-v3") as saver:
            assert saver.get_tuple({"configurable": {"thread_id": sid, "checkpoint_ns": ""}})
        command = decision(client, base, "continue_available")
        result = client.post(base + "/context-decision", json=command)
        assert result.status_code == 202, result.text
        assert client.post(base + "/context-decision", json=command).json()["replayed"]
        assert deps.executor.run_once()
        state = client.get(base + "/sources").json()
        assert len(state["acknowledged_failures"]) == (rw, sr).count("failed")
        assert state["assessment_only"] == (rw == sr == "failed")
    assert len(calls(root, "reliefweb")) == 1 and len(calls(root, "seerist")) == (
        1 if sr == "failed" else 3
    )
    assert client.get(base).json()["evidence_version_id"]
    assert deps.model is None


def test_selective_retry_and_stale_duplicate_decisions(analytical_seed):
    root, sid, deps, client, base, _ = copy_seed(analytical_seed)
    scenario(root, seerist="failed")
    deps.executor.run_once()
    good = client.get(base + "/sources").json()["outcomes"][0]
    command = decision(client, base, "retry_failed")
    accepted = client.post(base + "/context-decision", json=command)
    assert accepted.status_code == 202
    assert (
        client.post(base + "/context-decision", json=command).json()["operation_id"]
        == accepted.json()["operation_id"]
    )
    deps.executor.run_once()
    fresh = decision(client, base, "continue_available")
    stale = {**fresh, "failed_sources": command["failed_sources"]}
    assert client.post(base + "/context-decision", json=stale).status_code == 409
    assert client.get(base + "/sources").json()["outcomes"][0] == good
    command2 = decision(client, base, "retry_failed")
    scenario(root, seerist="ok")
    assert client.post(base + "/context-decision", json=command2).status_code == 202
    deps.executor.run_once()
    assert len(calls(root, "reliefweb")) == 1
    from app.services.mfi_drafter.source_schemas import to_public_source_state

    state = read_sources(deps, UUID(sid))
    assert to_public_source_state(state).outcomes[0].model_dump(mode="json") == good
    assert state.outcomes[1].attempt == 3
    assert len({a.source_id for o in state.outcomes for a in o.sources}) == 2


def child(root, boundary=""):
    output = (root / ("child-" + uuid4().hex + ".log")).open("w")
    marker, environment = fault_marker(
        root, {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]), "PYTHONUTF8": "1"}
    )
    arguments, environment = python_child(
        ["mfi_tests/core/preparation_process.py", str(root), "--boundary", boundary],
        environment,
    )
    process = subprocess.Popen(
        arguments,
        cwd=ROOT,
        env=environment,
        stdout=output,
        stderr=output,
    )
    process.boundary_path = marker
    output.close()
    return process


def wait_boundary(root, process):
    until = time.monotonic() + 45
    marker = process.boundary_path
    while not marker.with_suffix(".json").exists():
        if process.poll() is not None or time.monotonic() > until:
            raise AssertionError(f"Child did not reach boundary; inspect {root}")
        time.sleep(0.05)
    receipt = json.loads(marker.with_suffix(".json").read_text())
    assert receipt["pid"] == process.pid, "Must kill the native interpreter, not a launcher"
    process.kill()
    process.wait(10)
    assert process.poll() is not None
    marker.with_suffix(".death.json").write_text(
        json.dumps({**receipt, "exit_code": process.returncode}), encoding="utf-8"
    )


def expire(deps, oid):
    with deps.repository.transaction() as tx:
        op = tx.get("operations", oid)
        update(tx, "operations", oid, op, deadline=(now() - timedelta(seconds=1)).isoformat())


@pytest.mark.parametrize("boundary", ["provider_saved", "source_interrupt", "article_written"])
def test_actual_source_restart_boundaries(analytical_seed, boundary):
    root, sid, deps, client, base, accepted = copy_seed(analytical_seed)
    scenario(root, seerist="failed")
    process = child(root, boundary)
    wait_boundary(root, process)
    oid = accepted["operation_id"]
    if boundary != "source_interrupt":
        expire(deps, oid)
    restarted = dependencies(root)
    restarted.executor.recover_pending()
    if boundary == "article_written":
        assert restarted.repository.read("operations", oid)["status"] == "uncertain"
        assert not read_sources(restarted, UUID(sid)).outcomes
        retry_body = {
            "request_id": str(uuid4()),
            "expected_session_revision": restarted.repository.read("sessions", sid)["revision"],
            "expected_operation_attempt": 1,
        }
        assert client.post(base + f"/operations/{oid}/retry", json=retry_body).status_code == 202
    if boundary != "source_interrupt":
        process2 = child(root)
        assert process2.wait(45) == 0
    assert restarted.repository.read("sessions", sid)["status"] == "awaiting_context_decision"
    assert restarted.repository.read("sessions", sid)["active_operation_id"] is None
    command = decision(client, base, "continue_available")
    result = client.post(base + "/context-decision", json=command)
    assert result.status_code == 202
    # Kill boundary is already reached; this successor resumes in another process.
    process3 = child(root)
    assert process3.wait(45) == 0
    assert client.post(base + "/context-decision", json=command).json()["replayed"]
    assert len(calls(root, "reliefweb")) == (2 if boundary == "article_written" else 1)
    assert any(o["sources"] for o in client.get(base + "/sources").json()["outcomes"])


@pytest.mark.parametrize("provider", ["reliefweb", "seerist"])
@pytest.mark.parametrize(
    "failure,code",
    [
        (401, "authentication_failed"),
        (429, "rate_limited"),
        (500, "http_failure"),
        (200, "malformed_response"),
    ],
)
def test_normalized_http_failures(provider, failure, code):
    cls = ReliefWebRetriever if provider == "reliefweb" else SeeristRetriever
    client = cls(
        "synthetic",
        policy=SOURCE_POLICY,
        transport=httpx.MockTransport(
            lambda request: httpx.Response(failure, text="PRIVATE provider body")
        ),
    )
    with pytest.raises(SourceFailure) as caught:
        client.fetch(country="South Sudan", start_date="2026-01-01", end_date="2026-01-31")
    assert caught.value.code == code and "PRIVATE" not in str(caught.value)


def test_query_pagination_duplicates_and_partial_failure():
    seen = []

    def transport(request):
        body = json.loads(request.content)
        seen.append(body)
        if body["offset"] == 2:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": n,
                        "fields": {
                            "title": "Synthetic",
                            "url": "https://test.invalid/duplicate",
                            "body": "body",
                        },
                    }
                    for n in ("a", "b")
                ],
                "totalCount": 8,
            },
        )

    client = ReliefWebRetriever(
        "synthetic", page_size=2, transport=httpx.MockTransport(transport), policy=SOURCE_POLICY
    )
    with pytest.raises(SourceFailure) as caught:
        client.fetch(country="South Sudan", start_date="2026-01-01", end_date="2026-01-31")
    assert caught.value.code == "http_failure" and len(caught.value.partial) == 1
    assert [p["offset"] for p in seen] == [0, 2]
    assert seen[0]["sort"] == ["date.created:desc"]
    assert '"food prices"' in seen[0]["query"]["value"]
    assert SeeristRetriever.country_scope("gaza") == "PS"
    assert SeeristRetriever.country_scope("southsudan") == "SS"
    with pytest.raises(SourceFailure, match="unsupported_geography"):
        SeeristRetriever.country_scope("West Bank")


@pytest.mark.parametrize("provider", ["reliefweb", "seerist"])
def test_successful_pagination_cap_and_metadata_quality(provider):
    seen = []

    def transport(request):
        params = (
            json.loads(request.content) if provider == "reliefweb" else dict(request.url.params)
        )
        size = int(params["limit"] if provider == "reliefweb" else params["perPage"])
        offset = (
            int(params["offset"]) if provider == "reliefweb" else (int(params["page"]) - 1) * size
        )
        seen.append((offset, size))
        if provider == "reliefweb":
            data = {
                "data": [
                    {"id": str(i), "fields": {"title": "Metadata", "date": {}}}
                    for i in range(offset, offset + size)
                ],
                "totalCount": 100,
            }
        else:
            data = {
                "data": [
                    {"id": str(i + 1), "type": "Analysis", "title": "Metadata"}
                    for i in range(offset, offset + size)
                ],
                "meta": {
                    "total": 100,
                    "page": int(params["page"]),
                    "perPage": size,
                    "hasMore": True,
                },
            }
        return httpx.Response(200, json=data)

    cls = ReliefWebRetriever if provider == "reliefweb" else SeeristRetriever
    client = cls(
        "synthetic", policy=SOURCE_POLICY, page_size=3, transport=httpx.MockTransport(transport)
    )
    result = client.fetch(country="South Sudan", start_date="2026-01-01", end_date="2026-01-31")
    assert len(result) == 8 and all(not a.content and a.published_date is None for a in result)
    assert seen == (
        [(0, 3), (3, 3), (6, 2)] if provider == "reliefweb" else [(0, 3), (3, 3), (6, 3)] * 3
    )


def test_article_corruption_is_not_a_waivable_source_failure(analytical_seed):
    root, sid, deps, client, base, _ = copy_seed(analytical_seed)
    scenario(root, seerist="failed")
    deps.executor.run_once()
    command = decision(client, base, "continue_available")
    article = read_sources(deps, UUID(sid)).outcomes[0].sources[0].article
    deps.artifacts.path(article.artifact_id).write_bytes(b"corrupt")
    assert client.get(base + "/sources").status_code == 503
    assert client.post(base + "/context-decision", json=command).status_code == 503
    assert client.get(base).json()["status"] == "awaiting_context_decision"
