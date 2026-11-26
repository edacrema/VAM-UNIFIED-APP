"""Shared access regressions, run in the packaged integration runtime (OIDC)."""

# Imported pytest fixtures intentionally share their names with test parameters.
# ruff: noqa: F811
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from test_drafting import command, current, setup
from test_sources import analytical_seed  # noqa: F401

from app.api import create_app
from app.execution_http import create_private_app
from app.mfi_access import AccessBoundary, configured_policy
from app.mfi_host import prepare_service
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.gcp.identity import CertificateRequest, GoogleIdentity


def shared(app):
    return AccessBoundary(app, policy=configured_policy({"MFI_ACCESS_POLICY": "public-shared-v1"}))


@pytest.mark.parametrize("name", [None, "", "allow-all", "public-shared", "PUBLIC-SHARED-V1"])
def test_unknown_or_missing_policy_fails_closed(name):
    with pytest.raises(ValueError, match="explicit reviewed"):
        configured_policy({"MFI_ACCESS_POLICY": name})


@pytest.mark.parametrize("mode,status", [("deny-all-v1", 403), ("public-shared-v1", 200)])
@pytest.mark.parametrize("method", ["GET", "POST", "PUT"])
def test_explicit_policy_controls_reads_and_writes_without_trusting_headers(mode, status, method):
    app = FastAPI()

    @app.api_route("/resource", methods=["GET", "POST", "PUT"])
    def resource(request: Request):
        return {"principal": request.scope["mfi_principal"]}

    with TestClient(
        AccessBoundary(app, policy=configured_policy({"MFI_ACCESS_POLICY": mode}))
    ) as client:
        response = client.request(
            method,
            "/resource",
            headers={
                "X-User-ID": "administrator",
                "Authorization": "Bearer invented",
                "Cookie": "owner=someone-else",
            },
        )
        assert response.status_code == status
        if status == 200:
            assert response.json() == {"principal": "public:shared-workspace"}
            assert "set-cookie" not in response.headers


def test_packaged_boundary_exposes_product_routes_but_no_machine_routes(tmp_path):
    app = create_app(
        Settings.from_environment(
            {
                "LOCAL_MODE": "true",
                "LOCAL_DATA_DIR": str(tmp_path),
                "FRONTEND_ORIGIN": "https://test.example",
            }
        )
    )
    prepare_service(
        app, configured_policy({"MFI_ACCESS_POLICY": "public-shared-v1"}), "https://test.example"
    )
    with TestClient(app) as client:
        assert client.get("/api/v1/mfi/sessions").status_code == 200
        assert client.get("/api/v1/health").status_code == 200
        assert client.post("/api/v1/execute", json={}).status_code == 404
        assert client.post("/api/v1/reconcile", json={}).status_code == 404
        assert client.post("/api/v1/mfi/sessions", json={}).status_code == 422
        assert (
            client.options(
                "/api/v1/mfi/sessions",
                headers={
                    "Origin": "https://test.example",
                    "Access-Control-Request-Method": "POST",
                },
            ).status_code
            == 200
        )
        assert (
            client.options(
                "/api/v1/mfi/sessions",
                headers={
                    "Origin": "https://different.example",
                    "Access-Control-Request-Method": "POST",
                },
            ).status_code
            == 400
        )


def test_two_anonymous_browsers_share_session_and_stale_edit_cannot_overwrite(analytical_seed):
    _, _, deps, original, base, model, _ = setup(analytical_seed, max_units=1)
    assert deps.executor.run_once()
    with TestClient(shared(original.app)) as first, TestClient(shared(original.app)) as second:
        assert first.get("/api/v1/mfi/sessions").json() == second.get("/api/v1/mfi/sessions").json()
        assert first.get(base).json() == second.get(base).json()
        session, detail = current(first, base)
        url = base + "/units/" + session["active_unit_id"] + "/draft"
        stale = command(session, detail, "Older edit from second browser")
        assert (
            first.put(
                url, json=command(session, detail, "Shared edit from first browser")
            ).status_code
            == 200
        )
        assert second.put(url, json=stale).status_code == 409
        latest = current(second, base)
        assert "Shared edit from first browser" in str(latest[1])
        assert (
            second.put(url, json=command(*latest, "Shared edit from second browser")).status_code
            == 200
        )
        assert "Shared edit from second browser" in str(current(first, base)[1])
        assert not first.cookies and not second.cookies
        assert len(model.requests) == 1


@pytest.mark.parametrize("role,path", [("delivery", "/execute"), ("reconciler", "/reconcile")])
def test_shared_product_setting_does_not_open_machine_endpoints(monkeypatch, role, path):
    monkeypatch.setenv("MFI_ACCESS_POLICY", "public-shared-v1")

    def unexpected_call(*args, **kwargs):
        pytest.fail("Unauthenticated request reached a dependency")

    # google-auth fetches certificates before parsing a supplied bearer token.
    # Keep that lookup synthetic while exercising the real verifier.
    request = CertificateRequest(
        httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})))
    )
    identity = GoogleIdentity(
        "https://machine.example",
        "machine@synthetic.iam.gserviceaccount.com",
        "123456",
        request=request,
    )
    handler = SimpleNamespace(deliver=unexpected_call, run_batch=unexpected_call)
    try:
        with TestClient(create_private_app(identity=identity, **{role: handler})) as client:
            for headers in (
                {},
                {"X-User-ID": "public:shared-workspace"},
                {"Authorization": "Bearer invented"},
            ):
                assert client.post(path, json={"version": 1}, headers=headers).status_code == 401
                assert client.post("/dependencies", headers=headers).status_code == 401
    finally:
        identity.close()
