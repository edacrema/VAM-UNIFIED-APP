"""HTTP contract checks across the unified VAM FastAPI host."""
import io

import pytest
from docx import Document
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import app
from app.services.market_monitor.router import router as legacy_market_monitor_router
from app.shared.runs import report_runs

HTTP = TestClient(app, raise_server_exceptions=False)


def _isolated_legacy_market_client() -> TestClient:
    host = FastAPI()
    host.include_router(legacy_market_monitor_router, prefix="/market-monitor")
    return TestClient(host, raise_server_exceptions=False)


@pytest.mark.parametrize(
    "path,expected",
    [
        ("/", 200),
        ("/health", 200),
        ("/seasonal-outlook", 410),
        ("/seasonal-outlook/info", 410),
        ("/market-monitor", 410),
        ("/market-monitor/info", 410),
        ("/market-monitor/health", 410),
        ("/market-monitor/status/no-such-run", 410),
        ("/market-monitor/no-such-endpoint", 410),
        ("/mfi-drafter/info", 410),
        ("/api/v1/market-bulletin/sessions", 503),
        ("/api/v1/seasonal-outlook/sessions", 503),
    ],
)
def test_read_only_endpoints_status_codes(path, expected):
    reply = HTTP.get(path)
    assert reply.status_code == expected
    if expected == 410 and path.startswith("/market-monitor"):
        assert reply.json()["code"] == "legacy_market_monitor_retired"
    if expected == 410 and path.startswith("/seasonal-outlook"):
        assert reply.json()["code"] == "legacy_seasonal_outlook_retired"


def test_legacy_market_monitor_mutations_return_410_on_host_and_422_on_isolated_router():
    retired = HTTP.post("/market-monitor/generate-async", json={"country": 5})
    assert retired.status_code == 410
    assert retired.json()["code"] == "legacy_market_monitor_retired"

    reply = _isolated_legacy_market_client().post(
        "/market-monitor/generate-async", json={"country": 5}
    )
    assert reply.status_code == 422


def test_market_monitor_docx_download_retired_on_host_and_preserved_on_isolated_router():
    report_runs.create_run("export-run", service="market-monitor")
    report_runs.set_run_completed(
        "export-run",
        result={
            "country": "Testland",
            "time_period": "2025-01",
            "language": "en",
            "report_draft_sections": {"HIGHLIGHTS": "Text."},
            "visualizations": {},
        },
    )
    retired = HTTP.post("/market-monitor/export-docx/export-run", json={})
    assert retired.status_code == 410
    assert retired.json()["code"] == "legacy_market_monitor_retired"

    reply = _isolated_legacy_market_client().post(
        "/market-monitor/export-docx/export-run", json={}
    )
    assert reply.status_code == 200
    assert "officedocument.wordprocessingml.document" in reply.headers["content-type"]
    texts = [p.text for p in Document(io.BytesIO(reply.content)).paragraphs]
    assert texts
