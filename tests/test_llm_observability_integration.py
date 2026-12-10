import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import app as unified_app
from app.services.market_monitor import router as market_router
from app.shared.llm import LLMCallError
from app.shared.runs import report_runs


@pytest.fixture(autouse=True)
def background_work_runs_at_once(immediate_launch):
    return immediate_launch


def _prefixed_market_app() -> FastAPI:
    host = FastAPI()
    host.include_router(market_router.router, prefix="/market-monitor")
    return host


def _trace(service, run_id, status, total_calls=0):
    return {
        "trace_schema_version": "1.0",
        "service": service,
        "run_id": run_id,
        "status": status,
        "current_call_id": None,
        "total_calls": total_calls,
        "succeeded_calls": 0,
        "failed_calls": 0,
        "contract_failed_calls": 0,
        "payload_capture_enabled": False,
        "payload_storage_configured": False,
        "payload_persistence_failures": 0,
        "calls": [],
    }


def test_market_http_uses_public_run_id_for_graph(monkeypatch):
    captured = {}

    def fake_generation(*, run_id, llm_trace_sink, country, time_period, **_kwargs):
        captured["run_id"] = run_id
        llm_trace_sink(_trace("market-monitor", run_id, "not_started"))
        return {
            "run_id": run_id,
            "country": country,
            "time_period": time_period,
            "warnings": [],
            "visualizations": {},
            "report_draft_sections": {},
        }

    monkeypatch.setattr(market_router, "run_report_generation", fake_generation)
    assert TestClient(unified_app).post("/market-monitor/generate-async", json={}).status_code == 410
    response = TestClient(_prefixed_market_app()).post(
        "/market-monitor/generate-async",
        json={
            "country": "Testland",
            "time_period": "2026-01",
            "use_mock_data": True,
        },
    )
    public_run_id = response.json()["run_id"]
    run = report_runs.get_run(public_run_id)

    assert captured["run_id"] == public_run_id
    assert run is not None and run.status == "completed"
    assert run.metadata["llm_diagnostics"]["run_id"] == public_run_id


def test_fastapi_market_monitor_synchronous_path_maps_llm_failures_to_502(monkeypatch):
    def fail(**_kwargs):
        raise LLMCallError(
            failure_code="llm_response_contract_error",
            call_id="llm-0001-api",
            node="narrative_drafter",
            operation="market_monitor.narrative_drafting.v1",
            stage="contract_validation",
        )

    monkeypatch.setattr(market_router, "run_report_generation", fail)
    market_app = FastAPI()
    market_app.include_router(market_router.router)
    market_response = TestClient(market_app).post(
        "/generate",
        json={
            "country": "Testland",
            "time_period": "2026-01",
            "use_mock_data": True,
        },
    )
    assert market_response.status_code == 502
    assert market_response.json()["detail"]["code"] == "llm_call_failed"


def test_fastapi_async_market_public_and_graph_run_ids_match(monkeypatch):
    captured = {}

    def fake_generation(*, run_id, llm_trace_sink, country, time_period, **_kwargs):
        captured["run_id"] = run_id
        llm_trace_sink(_trace("market-monitor", run_id, "not_started"))
        return {
            "run_id": run_id,
            "country": country,
            "time_period": time_period,
            "warnings": [],
            "visualizations": {},
            "report_draft_sections": {},
        }

    monkeypatch.setattr(market_router, "run_report_generation", fake_generation)
    app = FastAPI()
    app.include_router(market_router.router)
    response = TestClient(app).post(
        "/generate-async",
        json={
            "country": "Testland",
            "time_period": "2026-01",
            "use_mock_data": True,
        },
    )
    public_run_id = response.json()["run_id"]
    assert response.status_code == 200
    assert captured["run_id"] == public_run_id
    run = report_runs.get_run(public_run_id)
    assert run is not None and run.status == "completed"


def test_market_info_and_health_expose_sanitized_configuration(monkeypatch):
    monkeypatch.setenv("LLM_TRACE_PAYLOADS", "true")
    monkeypatch.setenv("LLM_TRACE_GCS_URI", "gs://private-secret-bucket/traces")
    assert TestClient(unified_app).get("/market-monitor/info").status_code == 410
    client = TestClient(_prefixed_market_app())
    for path in ("/market-monitor/info", "/market-monitor/health"):
        payload = client.get(path).json()
        config = payload["llm_observability"]
        assert config["payload_capture_enabled"] is True
        assert config["payload_storage_configured"] is True
        assert config["retention_days"] == 30
        assert "private-secret-bucket" not in json.dumps(payload)
