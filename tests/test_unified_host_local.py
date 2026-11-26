"""Verify unified VAM host insulation with MFI_ENABLED=false and LOCAL_MODE=true."""

from fastapi.testclient import TestClient

from app.api import app


def test_disabled_mfi_leaves_sibling_drafters_healthy_and_returns_503_with_cors(monkeypatch):
    monkeypatch.setenv("MFI_ENABLED", "false")
    monkeypatch.setenv("FRONTEND_ORIGIN", "http://127.0.0.1:5173")
    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "healthy"}
        assert client.get("/market-monitor/health").status_code == 200
        assert client.get("/seasonal-outlook/info").status_code == 200
        assert client.get("/mfi-drafter/generate").status_code == 410
        res = client.get("/api/v1/health", headers={"Origin": "http://127.0.0.1:5173"})
        assert res.status_code == 503
        assert res.json()["error"]["code"] == "mfi_unavailable"
        assert res.headers.get("access-control-allow-origin") == "http://127.0.0.1:5173"


def test_enabled_local_mfi_mounts_cleanly_beside_market_monitor_and_seasonal(monkeypatch, tmp_path):
    monkeypatch.setenv("MFI_ENABLED", "true")
    monkeypatch.setenv("LOCAL_MODE", "true")
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path / "mfi-data"))
    monkeypatch.setenv("FRONTEND_ORIGIN", "http://127.0.0.1:5173")
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "")
    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "healthy"}
        mfi_health = client.get("/api/v1/health", headers={"Origin": "http://127.0.0.1:5173"})
        assert mfi_health.status_code == 200
        assert mfi_health.json()["runtime_mode"] == "local"
        assert mfi_health.json()["durable_persistence_available"] is True
        assert mfi_health.headers.get("access-control-allow-origin") == "http://127.0.0.1:5173"
        sessions = client.get("/api/v1/mfi/sessions")
        assert sessions.status_code == 200
        assert sessions.json()["sessions"] == []
        # MFI 422 envelope does not leak to Market Monitor 422 envelope
        mfi_422 = client.post("/api/v1/mfi/sessions", json={})
        mm_422 = client.post("/market-monitor/generate-async", json={"country": 5})
        assert mfi_422.status_code == 422 and "error" in mfi_422.json()
        assert mm_422.status_code == 422 and "detail" in mm_422.json()
