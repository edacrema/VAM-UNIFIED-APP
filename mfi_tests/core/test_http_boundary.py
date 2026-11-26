# ruff: noqa: F811
"""Real ASGI boundary with synthetic ports/host, never a combined VAM runtime."""

import json
import os
import subprocess
import sys
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from unittest.mock import create_autospec
from uuid import UUID, uuid4

import pytest
from fastapi import APIRouter, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from fixtures.http_contracts import characterize
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_reports import assembled, exported, reviewed, reviewed_seed  # noqa: F401
from test_sources import analytical_seed  # noqa: F401

from app.api import create_app
from app.bootstrap import compose
from app.services.mfi_drafter.http import (
    MfiHttpConfig,
    canonical_openapi,
    create_mfi_app,
    mount_mfi,
)
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.storage_policy import SessionRepository
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.execution import OperationExecutor
from app.shared.persistence.ports import ArtifactStore, CheckpointFactory, StorageError
from scripts.check_architecture import inspect_python

ROOT = Path(__file__).resolve().parents[2]
ORIGIN = "http://127.0.0.1:5173"


@pytest.fixture
def inert():
    ports = {}
    for name, port in {
        "repository": SessionRepository,
        "artifacts": ArtifactStore,
        "checkpoints": CheckpointFactory,
        "executor": OperationExecutor,
    }.items():
        value = create_autospec(port, instance=True, spec_set=True)
        for method in dir(port):
            if not method.startswith("_") and callable(getattr(port, method)):
                getattr(value, method).side_effect = AssertionError(
                    "Unexpected port use: " + method
                )
        ports[name] = value
    return MfiRuntime(sources={}, **ports)


def host_app(*, cors=False, lifespan=None):
    app = FastAPI(title="Synthetic host", lifespan=lifespan)
    app.state.application = {"owner": "host"}

    @app.get("/")
    def root():
        return {"host": True}

    @app.get("/health")
    def health():
        return {"status": "healthy"}

    @app.get("/sentinel/{number}")
    def sentinel(number: int):
        return {"number": number}

    @app.get("/failure")
    def failure():
        raise StorageError("host-specific")

    @app.exception_handler(StorageError)
    async def storage_error(request, error):
        return JSONResponse({"host_error": str(error)}, status_code=418)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, error):
        return JSONResponse({"host_validation": True}, status_code=422)

    if cors:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["https://host.example"],
            allow_credentials=True,
            allow_methods=["GET"],
            allow_headers=["X-Host"],
        )
    return app


def mounted(deps, *, path="/api/v1", root_path="", cors=ORIGIN):
    host = host_app()
    service = create_mfi_app(deps, MfiHttpConfig("local", cors))
    mount_mfi(host, service, path=path)
    return TestClient(host, root_path=root_path), service


def test_characterization_and_canonical_contract_remain_exact(inert, tmp_path):
    inert.repository.read.side_effect = None
    inert.repository.read.return_value = None
    app = create_app(Settings("local", ORIGIN, tmp_path), inert)
    observed = characterize(app, app.state.mfi_http, "/api/v1")
    assert observed == json.loads((ROOT / "contracts/http-session-03.json").read_text())
    assert app.openapi() == json.loads((ROOT / "contracts/openapi-v1.json").read_text())
    assert app.state.mfi_http.state.mfi.dependencies is inert
    assert not hasattr(app.state, "application")


@pytest.mark.parametrize(
    "outer,root", [("", ""), ("/team", ""), ("", "/proxy"), ("/team", "/proxy")]
)
def test_mount_root_path_docs_slash_query_and_instance_schema(inert, outer, root):
    inert.repository.list_sessions.side_effect = None
    inert.repository.list_sessions.return_value = ([], None)
    client, service = mounted(inert, path=outer + "/api/v1", root_path=root)
    canonical = canonical_openapi(service)
    base = root + outer + "/api/v1"
    with client:
        assert client.get(base + "/health").json()["status"] == "ok"
        response = client.get(base + "/mfi/sessions/?limit=1", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["location"] == "http://testserver" + base + "/mfi/sessions?limit=1"
        assert client.get(response.headers["location"]).status_code == 200
        inert.repository.list_sessions.assert_called_once_with(None, 1)
        assert client.get(base + "/api/v1/health").status_code == 404
        assert client.get(base + "/docs/oauth2-redirect").status_code == 200
        for path in ("/docs", "/redoc", "/docs/oauth2-redirect", "/openapi.json"):
            assert client.head(base + path).status_code == 200
        assert base + "/openapi.json" in client.get(base + "/docs").text
        assert base + "/docs/oauth2-redirect" in client.get(base + "/docs").text
        assert base + "/openapi.json" in client.get(base + "/redoc").text
        for _ in range(2):
            schema = client.get(base + "/openapi.json").json()
            assert schema["servers"] == [{"url": base}]
            assert schema["paths"]["/health"]["get"]["operationId"] == "health"
            assert {"ContractCatalog", "ContextCall", "ContextPlan"} <= schema["components"][
                "schemas"
            ].keys()
            for path, operation in schema["paths"].items():
                assert canonical["paths"]["/api/v1" + path] == operation
        assert canonical_openapi(service) == canonical
        assert "servers" not in service.openapi()
        assert client.get(root + "/openapi.json").json()["info"]["title"] == "Synthetic host"
    inert.executor.submit.assert_not_called()


def test_nested_asgi_mount_lifespan_and_urls(inert):
    events = []

    @asynccontextmanager
    async def lifetime(app):
        events.append("start")
        yield
        events.append("stop")

    service = create_mfi_app(inert, MfiHttpConfig("local", None), lifespan=lifetime)
    inner, outer = host_app(), FastAPI()
    mount_mfi(inner, service)
    mount_mfi(outer, inner, path="/team")
    with TestClient(outer, root_path="/proxy") as client:
        assert events == ["start"]
        assert client.get("/proxy/team/api/v1/health").status_code == 200
        assert client.get("/proxy/team/api/v1/openapi.json").json()["servers"] == [
            {"url": "/proxy/team/api/v1"}
        ]
    assert events == ["start", "stop"]


def test_host_state_errors_health_schema_and_cors_are_unchanged(inert):
    host = host_app(cors=True)
    headers = {"Origin": "https://host.example"}
    paths = (
        "/",
        "/health",
        "/sentinel/7",
        "/sentinel/invalid",
        "/failure",
        "/openapi.json",
        "/docs",
    )

    def observations():
        with TestClient(host) as client:
            return [
                (r.status_code, r.content, dict(r.headers))
                for r in [client.get(path, headers=headers) for path in paths]
            ]

    before = observations()
    state = dict(host.state._state)
    handlers = dict(host.exception_handlers)
    middleware = list(host.user_middleware)
    service = create_mfi_app(inert, MfiHttpConfig("local", ORIGIN))
    mount_mfi(host, service)
    assert observations() == before
    host.openapi_schema = None
    assert observations() == before
    assert host.state._state == state
    assert host.exception_handlers == handlers
    assert host.user_middleware == middleware
    with TestClient(host) as client:
        assert (
            client.get("/api/v1/mfi/sessions/invalid").json()["error"]["code"] == "validation_error"
        )
        response = client.options(
            "/api/v1/health", headers={"Origin": ORIGIN, "Access-Control-Request-Method": "GET"}
        )
        assert response.status_code == 400  # outer CORS intercepts even a child-allowed origin
        assert "access-control-allow-origin" not in response.headers
        response = client.options(
            "/api/v1/health", headers={**headers, "Access-Control-Request-Method": "GET"}
        )
        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "https://host.example"


@pytest.mark.parametrize("kind", ["success", "validation", "storage"])
def test_mounted_service_cors_covers_success_errors_and_preflight(inert, kind):
    client, service = mounted(inert)

    @service.get("/error", include_in_schema=False)
    def error():
        raise StorageError("private")

    path = {"success": "/health", "validation": "/mfi/sessions/bad", "storage": "/error"}[kind]
    response = client.get("/api/v1" + path, headers={"Origin": ORIGIN})
    assert response.status_code == {"success": 200, "validation": 422, "storage": 503}[kind]
    assert response.headers["access-control-allow-origin"] == ORIGIN
    assert "access-control-allow-credentials" not in response.headers
    for origin, method, status in [
        (ORIGIN, "PUT", 200),
        ("https://wrong.example", "PUT", 400),
        (ORIGIN, "DELETE", 400),
    ]:
        response = client.options(
            "/api/v1" + path, headers={"Origin": origin, "Access-Control-Request-Method": method}
        )
        assert response.status_code == status


def test_runtime_replacement_and_two_instances_do_not_diverge(inert, tmp_path):
    first = create_app(Settings("local", ORIGIN, tmp_path), inert)
    client, second = mounted(replace(inert, model=object()), path="/other")
    frozen = deepcopy(first.openapi())
    with TestClient(first) as a, client as b:
        assert not a.get("/api/v1/health").json()["model_provider_configured"]
        assert b.get("/other/health").json()["model_provider_configured"]
        updated = replace(inert, model=object())
        first.state.mfi_http.state.mfi.dependencies = updated
        assert a.get("/api/v1/health").json()["model_provider_configured"]
        a.get("/api/v1/openapi.json")
        b.get("/other/openapi.json")
        assert first.openapi() == frozen
        assert first.openapi() == canonical_openapi(second)
        first.openapi()["info"]["title"] = "only first"
        assert second.openapi()["info"]["title"] != "only first"


def test_single_eager_composition_recovery_and_no_implicit_worker(monkeypatch, tmp_path):
    import app.bootstrap as bootstrap
    from app.services.mfi_drafter.operation_runtime import MfiOperationQueue
    from app.shared.infrastructure.local.executor import LocalExecutor

    events = []
    original = MfiOperationQueue.recover

    def recover(queue):
        events.append(queue.repository)
        return original(queue)

    def forbidden(*args, **kwargs):
        raise AssertionError("Unexpected worker/environment access")

    monkeypatch.setattr(MfiOperationQueue, "recover", recover)
    monkeypatch.setattr(LocalExecutor, "run", forbidden)
    monkeypatch.setattr(LocalExecutor, "run_once", forbidden)
    monkeypatch.setattr(bootstrap, "load_environment", forbidden)
    app = create_app(Settings("local", ORIGIN, tmp_path))
    deps = app.state.mfi_http.state.mfi.dependencies
    assert events == [deps.repository]
    assert deps.executor.handlers == {}
    for _ in range(2):
        with TestClient(app) as client:
            for path in ("/api/v1/health", "/docs", "/openapi.json", "/api/v1/openapi.json"):
                assert client.get(path).status_code == 200
    assert events == [deps.repository]


@pytest.mark.parametrize("fail", [False, True])
def test_lifespan_order_resource_ownership_and_failed_startup(inert, fail):
    events = []

    @asynccontextmanager
    async def parent(app):
        events.append("host-start")
        try:
            yield {"owner": "host"}
        finally:
            events.append("host-stop")

    @asynccontextmanager
    async def child(app):
        assert app.state.mfi.dependencies is inert
        events.append("mfi-start")
        try:
            if fail:
                raise ValueError("explicit startup failure")
            yield {"owner": "child"}
        finally:
            events.append("mfi-stop")

    host = host_app(lifespan=parent)

    @host.get("/state")
    def state(request: Request):
        return {"owner": request.state.owner}

    service = create_mfi_app(inert, MfiHttpConfig("local", None), lifespan=child)
    mount_mfi(host, service)
    assert events == []
    if fail:
        with pytest.raises(ValueError, match="explicit startup failure"), TestClient(host):
            pass
    else:
        with TestClient(host) as client:
            assert client.get("/state").json() == {"owner": "host"}
            assert events == ["host-start", "mfi-start"]
    assert events == ["host-start", "mfi-start", "mfi-stop", "host-stop"]
    for port in (inert.repository, inert.artifacts, inert.checkpoints, inert.executor):
        assert port.mock_calls == []


def test_disabled_or_invalid_configuration_leaves_host_operational(inert, monkeypatch, tmp_path):
    host = host_app()
    monkeypatch.delenv("LOCAL_MODE", raising=False)
    with TestClient(host) as client:
        assert client.get("/health").status_code == 200
    before = list(host.routes)
    with pytest.raises(ValueError, match="frontend_origin"):
        create_mfi_app(inert, MfiHttpConfig("local", "*"))
    assert host.routes == before
    with TestClient(host) as client:
        assert client.get("/health").json() == {"status": "healthy"}
        assert client.get("/api/v1/health").status_code == 404
    # Standalone configuration failures are still fatal, never a partial runtime.
    with pytest.raises(RuntimeError, match="GCP infrastructure adapters are not implemented"):
        create_app(Settings("gcp", ORIGIN, tmp_path))


@pytest.mark.parametrize(
    "path", ["/api/v1", "/api/v1/health", "/api", "/", "/{rest:path}", "/api/{version}/health"]
)
def test_mount_rejects_overlapping_host_routes_without_partial_mutation(inert, path):
    host = host_app()
    if path in {"/api", "/"}:
        host.mount(path, FastAPI())
    else:
        host.add_api_route(path, lambda: {"host": True})
    before, lifespan = list(host.routes), host.router.lifespan_context
    with pytest.raises(ValueError, match="overlaps"):
        mount_mfi(host, create_mfi_app(inert, MfiHttpConfig("local", None)))
    assert host.routes == before and host.router.lifespan_context is lifespan


def test_unexpected_exception_is_not_translated_to_application_error(inert):
    client, service = mounted(inert)

    @service.get("/unexpected")
    def unexpected():
        raise RuntimeError("private unexpected failure")

    with pytest.raises(RuntimeError, match="unexpected failure"):
        client.get("/api/v1/unexpected")
    with TestClient(client.app, raise_server_exceptions=False) as unchecked:
        response = unchecked.get("/api/v1/unexpected")
        assert response.status_code == 500
        assert response.text == "Internal Server Error"


def test_collision_detection_resolves_included_host_router(inert):
    host = host_app()
    routes = APIRouter()
    routes.add_api_route("/health", lambda: {"host": True}, include_in_schema=False)
    host.include_router(routes, prefix="/api/v1")
    before = list(host.routes)
    with pytest.raises(ValueError, match="overlaps"):
        mount_mfi(host, create_mfi_app(inert, MfiHttpConfig("local", None)))
    assert host.routes == before


def test_unmounted_service_and_caller_owned_ports(inert):
    service = create_mfi_app(inert, MfiHttpConfig("local", None))
    with TestClient(service) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/api/v1/health").status_code == 404
        assert client.get("/openapi.json").json() == service.openapi()
        assert "servers" not in service.openapi()
    for port in (inert.repository, inert.artifacts, inert.checkpoints, inert.executor):
        assert port.mock_calls == []


@pytest.mark.parametrize("mode", ["standalone", "mounted"])
def test_csv_commands_replay_conflicts_and_reads_without_dispatch(tmp_path, mode):
    settings = Settings("local", ORIGIN, tmp_path)
    deps = compose(settings)
    dispatch = create_autospec(OperationExecutor, instance=True, spec_set=True)
    deps = replace(deps, executor=dispatch, sources={}, model=None)
    client = TestClient(create_app(settings, deps)) if mode == "standalone" else mounted(deps)[0]
    csv = build_csv_bytes(SyntheticSpec(market_count=2))
    response = client.post(
        "/api/v1/mfi/validate-csv",
        data={"request_id": str(uuid4())},
        files={"file": ("synthetic.csv", csv, "text/csv")},
    )
    assert response.status_code == 200 and response.json()["valid"]
    preview = response.json()
    body = {
        "request_id": str(uuid4()),
        "validated_input_id": preview["validation_id"],
        "input_sha256": preview["input_sha256"],
    }
    response = client.post("/api/v1/mfi/sessions", json=body)
    assert response.status_code == 202
    accepted = response.json()
    assert client.post("/api/v1/mfi/sessions", json=body).json() == {**accepted, "replayed": True}
    assert (
        client.post("/api/v1/mfi/sessions", json={**body, "input_sha256": "f" * 64}).status_code
        == 409
    )
    dispatch.reset_mock()
    base = "/api/v1/mfi/sessions/" + accepted["session_id"]
    assert client.get(base).status_code == 200
    assert client.get(base + "/operations?limit=1").status_code == 200
    assert (
        client.get(
            f"/api/v1/mfi/sessions/{uuid4()}/operations/{accepted['operation_id']}"
        ).status_code
        == 404
    )
    dispatch.submit.assert_not_called()
    response = client.post(
        "/api/v1/mfi/validate-csv",
        data={"request_id": str(uuid4())},
        files={"file": ("too-large.csv", b"x" * (10 * 1024 * 1024 + 1), "text/csv")},
    )
    assert response.status_code == 413


def test_mounted_report_snapshot_download_headers_corruption_and_stale_revision(reviewed):
    root, sid, deps, _, base = reviewed
    client, _ = mounted(deps)
    data = root, sid, deps, client, base
    snapshot, preview = assembled(data)
    content, export = exported(data, snapshot)
    response = client.get(base + "/exports/" + export["export_id"] + "/download")
    assert response.content == content and content.startswith(b"PK")
    assert export["filename"] in response.headers["content-disposition"]
    assert "wordprocessingml.document" in response.headers["content-type"]
    assert preview["output"]["snapshot"]["snapshot_id"] == snapshot
    assert (
        client.get(
            f"/api/v1/mfi/sessions/{uuid4()}/exports/{export['export_id']}/download"
        ).status_code
        == 404
    )
    assert (
        client.post(
            base + "/exports",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": 0,
                "report_snapshot_id": snapshot,
                "format": "docx",
            },
        ).status_code
        == 409
    )
    artifact = deps.artifacts.path(UUID(export["artifact"]["artifact_id"]))
    artifact.write_bytes(b"corrupt")
    assert client.get(base + "/exports/" + export["export_id"] + "/download").status_code == 503
    artifact.unlink()
    assert client.get(base + "/exports/" + export["export_id"] + "/download").status_code == 503


def test_import_and_export_from_foreign_cwd_use_no_infrastructure(tmp_path):
    script = """
import runpy, socket, sqlite3, sys, threading
from pathlib import Path
from unittest.mock import patch
import dotenv
def forbidden(*args, **kwargs):
    raise AssertionError('Unexpected initialization')
with patch.object(sqlite3, 'connect', forbidden), patch.object(Path, 'mkdir', forbidden), \\
     patch.object(socket, 'getaddrinfo', forbidden), patch.object(threading.Thread, 'start', forbidden), \\
     patch.object(dotenv, 'load_dotenv', forbidden):
    import app.services.mfi_drafter.http
    import app.api
    sys.argv = [sys.argv[1], '--check']
    runpy.run_path(sys.argv[0], run_name='__main__')
"""
    from subprocess_support import python_child

    arguments, child_env = python_child(
        ["-c", script, str(ROOT / "scripts/export_contracts.py")],
        {
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]),
            "PYTHON_DOTENV_DISABLED": "1",
        },
    )
    result = subprocess.run(
        arguments,
        cwd=tmp_path,
        env=child_env,
        capture_output=True,
        text=True,
        timeout=45,
    )
    assert result.returncode == 0, result.stderr
    assert list(tmp_path.iterdir()) == []


def test_mounted_proof_roundtrip_and_docx(inert, proof_request):
    client, _ = mounted(inert)
    body = proof_request.model_dump(mode="json")
    assert (
        client.post("/api/v1/proof/round-trip", json=body).json()["scope"]
        == "stateless_editor_proof"
    )
    word = client.post("/api/v1/proof/docx", json=body)
    assert word.status_code == 200 and word.content.startswith(b"PK")
    assert "wordprocessingml.document" in word.headers["content-type"]
    assert "content-disposition" in word.headers
    for port in (inert.repository, inert.artifacts, inert.checkpoints, inert.executor):
        assert port.mock_calls == []


def test_standalone_explicitly_enters_child_lifespan(inert, monkeypatch, tmp_path):
    import app.api as api

    events = []

    @asynccontextmanager
    async def owned(app):
        events.append("start")
        yield
        events.append("stop")

    def factory(dependencies, config):
        return create_mfi_app(dependencies, config, lifespan=owned)

    monkeypatch.setattr(api, "create_mfi_app", factory)
    app = api.create_app(Settings("local", ORIGIN, tmp_path), inert)
    assert events == []
    with TestClient(app):
        assert events == ["start"]
    assert events == ["start", "stop"]


def test_docs_and_qa_do_not_contaminate_contract_before_or_after_cache(inert, tmp_path):
    app = create_app(Settings("local", ORIGIN, tmp_path), inert)
    app.add_api_route("/qa/before", lambda: {"qa": True})
    app.state.mfi_http.add_api_route("/qa/inside", lambda: {"qa": True})
    expected = json.loads((ROOT / "contracts/openapi-v1.json").read_text())
    assert app.openapi() == expected
    app.add_api_route("/qa/after", lambda: {"qa": True})
    with TestClient(app, root_path="/proxy") as client:
        schema = client.get("/proxy/openapi.json").json()
        assert schema == {**expected, "servers": [{"url": "/proxy"}]}
        assert "/proxy/openapi.json" in client.get("/proxy/docs").text
    assert app.openapi() == expected
    app.openapi_schema = None
    app.state.mfi_http.openapi_schema = None
    assert app.openapi() == expected


@pytest.mark.parametrize(
    "source",
    [
        "from app import bootstrap",
        "from app.api import create_app",
        "from app.shared.infrastructure.factory import compose_infrastructure",
    ],
)
def test_http_boundary_cannot_select_adapters_or_cycle_to_bootstrap(source):
    assert inspect_python("backend/app/services/mfi_drafter/http.py", source)
    if "factory" not in source:
        assert inspect_python("backend/app/shared/persistence/ports.py", source)


@pytest.mark.parametrize(
    "path",
    [
        "service.py",
        "runtime.py",
        "contracts.py",
        "nodes/draft.py",
        "other/http.py",
        "other/router.py",
    ],
)
def test_fastapi_exception_is_limited_to_exact_boundaries(path):
    assert inspect_python("backend/app/services/mfi_drafter/" + path, "from fastapi import Request")
    assert not inspect_python(
        "backend/app/services/mfi_drafter/http.py", "from fastapi import FastAPI"
    )
    assert inspect_python(
        "backend/app/services/mfi_drafter/nodes/draft.py", "from ..http import create_mfi_app"
    )
