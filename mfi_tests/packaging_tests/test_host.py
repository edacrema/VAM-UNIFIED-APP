import pytest
from fastapi.testclient import TestClient
from support import assembled_host, builders, user_token

from app.mfi_access import configured_policy


@pytest.mark.parametrize("mode", ["absent", "false", "invalid", "bad_configuration"])
def test_optional_mfi_preserves_host(mode):
    env = (
        {} if mode == "absent" else {"MFI_ENABLED": mode if mode != "bad_configuration" else "true"}
    )
    from app.mfi_host import build_packaged_app

    app = assembled_host(env, build_packaged_app)
    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "healthy"}
        assert client.get("/seasonal-outlook/info").status_code == 200
        assert client.get("/api/v1/mfi/sessions").status_code == 503
        assert client.post("/mfi-drafter/generate-from-csv").status_code == 410


def test_configured_host_boundary_and_lifecycle(executed, tmp_path):
    schema = executed.outbox.db.config.schema
    with builders(tmp_path, schema) as control:
        app = assembled_host(control.environment, control.build)

        @app.post("/host-validation")
        def validation(value: int):
            return value

        with TestClient(app) as client:
            assert client.get("/health").json() == {"status": "healthy"}
            assert client.get("/api/v1/health").status_code == 401
            client.headers["Authorization"] = user_token(tmp_path)
            assert client.get("/api/v1/health").json()["runtime_mode"] == "gcp"
            assert client.get("/api/v1/mfi/sessions").status_code == 200
            assert (
                client.post("/api/v1/mfi/sessions", json={}).json()["error"]["code"]
                == "validation_error"
            )
            assert "detail" in client.post("/host-validation?value=bad").json()
            schema = client.get("/api/v1/openapi.json").json()
            assert "/mfi/sessions" in schema["paths"]
            assert "/health" in client.get("/openapi.json").json()["paths"]
            assert "/api/v1/mfi/sessions" not in client.get("/openapi.json").json()["paths"]
            assert client.get("/api/v1/mfi/sessions/", follow_redirects=False).status_code == 307
            response = client.options(
                "/api/v1/mfi/sessions",
                headers={
                    "Origin": "https://frontend.synthetic",
                    "Access-Control-Request-Method": "POST",
                    "Access-Control-Request-Headers": "Authorization,Content-Type",
                },
            )
            assert response.status_code == 200
            assert response.headers["access-control-allow-origin"] == "https://frontend.synthetic"
            response = client.options(
                "/api/v1/mfi/sessions",
                headers={
                    "Origin": "https://evil.synthetic",
                    "Access-Control-Request-Method": "POST",
                },
            )
            assert response.status_code == 400
            assert (
                client.get("/health", headers={"Origin": "https://evil.synthetic"}).headers[
                    "access-control-allow-origin"
                ]
                == "*"
            )
            assert app.state.mfi_http.state.mfi.dependencies is control.executions[0].runtime
        assert control.providers[0].closes == 1
        assert control.executions[0].closed
        assert app.state.mfi_gateway.status == "stopped"


@pytest.mark.parametrize(
    "path",
    [
        "/health",
        "/openapi.json",
        "/mfi/sessions",
        "/mfi/sessions/not-an-id",
        "/mfi/sessions/not-an-id/exports/id/download",
        "/mfi/sessions/not-an-id/snapshots/id",
        "/mfi/validate-csv",
        "/proof/round-trip",
    ],
)
def test_access_precedes_every_mfi_resource(executed, tmp_path, path):
    with builders(tmp_path, executed.outbox.db.config.schema) as control:
        app = assembled_host(control.environment, control.build)
        with TestClient(app) as client:
            assert client.get("/api/v1" + path).status_code == 401
            assert client.post("/api/v1" + path, headers={"X-User-ID": "777777"}).status_code == 401


def test_missing_policy_is_closed_before_provider_construction():
    with pytest.raises(ValueError):
        configured_policy({})
    with pytest.raises(ValueError):
        configured_policy({"MFI_ACCESS_POLICY": "allow-all"})


def test_proxy_root_and_download_prefix(executed, tmp_path):
    with builders(tmp_path, executed.outbox.db.config.schema) as control:
        app = assembled_host(control.environment, control.build)
        with TestClient(app, root_path="/proxy") as client:
            client.headers["Authorization"] = user_token(tmp_path)
            schema = client.get("/proxy/api/v1/openapi.json").json()
            assert schema["servers"] == [{"url": "/proxy/api/v1"}]
            response = client.get("/proxy/api/v1/mfi/sessions/", follow_redirects=False)
            assert "/proxy/api/v1/mfi/sessions" in response.headers["location"]
