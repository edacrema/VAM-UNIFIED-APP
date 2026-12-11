"""Verify unified VAM host insulation across MFI Drafter 2.0, Market Bulletin 2.0, and legacy retirement."""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import app
from app.mfi_host import configure_optional_market_bulletin, configure_optional_mfi


def test_disabled_hitl_services_retire_legacy_routes_and_return_503_with_cors(monkeypatch):
    monkeypatch.setenv("MFI_ENABLED", "false")
    monkeypatch.setenv("MB_ENABLED", "false")
    monkeypatch.setenv("SO_ENABLED", "false")
    monkeypatch.setenv("FRONTEND_ORIGIN", "http://127.0.0.1:5173")
    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "healthy"}
        so_retired = client.get("/seasonal-outlook/info")
        assert so_retired.status_code == 410
        assert so_retired.json()["code"] == "legacy_seasonal_outlook_retired"

        mm_health = client.get("/market-monitor/health")
        assert mm_health.status_code == 410
        assert mm_health.json()["code"] == "legacy_market_monitor_retired"

        mm_gen = client.post("/market-monitor/generate", json={})
        assert mm_gen.status_code == 410
        assert mm_gen.json()["code"] == "legacy_market_monitor_retired"

        mfi_gen = client.get("/mfi-drafter/generate")
        assert mfi_gen.status_code == 410
        assert mfi_gen.json()["code"] == "legacy_mfi_retired"

        res = client.get("/api/v1/health", headers={"Origin": "http://127.0.0.1:5173"})
        assert res.status_code == 503
        assert res.json()["error"]["code"] == "mfi_unavailable"
        assert res.headers.get("access-control-allow-origin") == "http://127.0.0.1:5173"

        mb_res = client.get(
            "/api/v1/market-bulletin/sessions",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert mb_res.status_code == 503
        assert mb_res.json()["error"]["code"] == "market_bulletin_unavailable"
        assert mb_res.headers.get("access-control-allow-origin") == "http://127.0.0.1:5173"

        so_res = client.get(
            "/api/v1/seasonal-outlook/sessions",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert so_res.status_code == 503
        assert so_res.json()["error"]["code"] == "seasonal_outlook_unavailable"
        assert so_res.headers.get("access-control-allow-origin") == "http://127.0.0.1:5173"


def test_enabled_local_mfi_preserves_host_422_detail_envelope_isolation(monkeypatch, tmp_path):
    monkeypatch.setenv("MFI_ENABLED", "true")
    monkeypatch.setenv("MB_ENABLED", "false")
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

        retired = client.post("/market-monitor/generate-async", json={"country": 5})
        assert retired.status_code == 410
        assert retired.json()["code"] == "legacy_market_monitor_retired"

    # Verify HITL `error` 422 envelope does not leak onto standard FastAPI `detail` 422 host routes
    isolated_host = FastAPI()
    configure_optional_mfi(isolated_host, None)
    configure_optional_market_bulletin(isolated_host, None)

    @isolated_host.post("/host-validation")
    def host_validation(value: int) -> int:
        return value

    with TestClient(isolated_host) as host_client:
        mfi_422 = host_client.post("/api/v1/mfi/sessions", json={})
        host_422 = host_client.post("/host-validation?value=not-an-int")
        assert mfi_422.status_code == 422 and "error" in mfi_422.json()
        assert host_422.status_code == 422 and "detail" in host_422.json()


def test_enabled_local_mfi_and_market_bulletin_mount_simultaneously_with_isolated_sqlite(
    monkeypatch, tmp_path
):
    data_dir = tmp_path / "dual-hitl-data"
    monkeypatch.setenv("LOCAL_MODE", "true")
    monkeypatch.setenv("MFI_ENABLED", "true")
    monkeypatch.setenv("MB_ENABLED", "true")
    monkeypatch.setenv("SO_ENABLED", "true")
    monkeypatch.setenv("LOCAL_DATA_DIR", str(data_dir))
    monkeypatch.setenv("FRONTEND_ORIGIN", "http://127.0.0.1:5173")
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "")
    monkeypatch.setenv("MB_MODEL_PROVIDER", "")
    monkeypatch.setenv("SO_MODEL_PROVIDER", "")
    with TestClient(app) as client:
        mfi_sessions = client.get("/api/v1/mfi/sessions")
        mb_sessions = client.get("/api/v1/market-bulletin/sessions")
        mb_health = client.get("/api/v1/market-bulletin/health")
        so_sessions = client.get("/api/v1/seasonal-outlook/sessions")
        so_health = client.get("/api/v1/seasonal-outlook/health")
        assert mfi_sessions.status_code == 200
        assert mfi_sessions.json()["sessions"] == []
        assert mb_sessions.status_code == 200
        assert mb_sessions.json()["sessions"] == []
        assert mb_health.status_code == 200
        assert mb_health.json()["service"] == "market_bulletin"
        assert mb_health.json()["durable_persistence_available"] is True
        assert so_sessions.status_code == 200
        assert so_sessions.json()["sessions"] == []
        assert so_health.status_code == 200
        assert so_health.json()["service"] == "seasonal_outlook"

    assert (data_dir / "domain.sqlite").is_file()
    assert (data_dir / "market_bulletin" / "domain.sqlite").is_file()
    assert (data_dir / "seasonal_outlook" / "domain.sqlite").is_file()
