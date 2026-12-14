"""HTTP contract checks across the unified VAM FastAPI host."""
import pytest
from fastapi.testclient import TestClient

from app.api import app

HTTP = TestClient(app, raise_server_exceptions=False)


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


def test_legacy_market_monitor_mutations_return_410_on_host():
    retired = HTTP.post("/market-monitor/generate-async", json={"country": 5})
    assert retired.status_code == 410
    assert retired.json()["code"] == "legacy_market_monitor_retired"

    retired_docx = HTTP.post("/market-monitor/export-docx/export-run", json={})
    assert retired_docx.status_code == 410
    assert retired_docx.json()["code"] == "legacy_market_monitor_retired"
