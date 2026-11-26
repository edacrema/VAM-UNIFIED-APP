"""Optional MFI composition, shared by the dedicated API and isolated VAM host."""

from contextlib import asynccontextmanager
from dataclasses import replace
import os
from urllib.parse import urlparse

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette._utils import get_route_path
from starlette.responses import JSONResponse, Response

from app.execution_server import ServerConfig, create_server
from app.mfi_access import AccessBoundary, configured_policy
from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
from app.services.mfi_drafter.source_policy import SOURCE_POLICY
from app.shared.infrastructure.factory import packaged_providers
from app.shared.persistence.ports import StorageError


def _valid_origin(value: str | None) -> str | None:
    if not value:
        return None
    parsed = urlparse(value)
    if (
        parsed.scheme in {"http", "https"}
        and parsed.netloc
        and not parsed.path
        and not parsed.query
        and not parsed.fragment
    ):
        return value
    return None


class PartitionedCors(CORSMiddleware):
    """Preserve the host's exact CORS options outside the reserved MFI subtree."""

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        path = get_route_path(scope)
        if path == "/api/v1" or path.startswith("/api/v1/"):
            return await self.app(scope, receive, send)
        return await super().__call__(scope, receive, send)


def prepare_service(application, policy, origin):
    service = application.state.mfi_http
    service.add_middleware(AccessBoundary, policy=policy)
    # Origin and access headers belong to MFI only; historical v1 schema unchanged.
    service.add_middleware(
        CORSMiddleware,
        allow_origins=[origin],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT"],
        allow_headers=["Content-Type", "X-Request-ID", "Authorization"],
    )
    return service


def build_local_app(environment):
    """Compose local SQLite + filesystem MFI runtime inside the unified host."""
    from app.bootstrap import compose
    from app.environment import BACKEND_DIRECTORY
    from app.services.mfi_drafter.http import MfiHttpConfig, create_mfi_app
    from app.shared.infrastructure.config import Settings

    settings = Settings.from_environment(environment)
    if settings.mode != "local":
        raise ValueError("build_local_app requires LOCAL_MODE=true")
    if not settings.local_data_dir.is_absolute():
        settings = replace(
            settings,
            local_data_dir=(BACKEND_DIRECTORY / settings.local_data_dir).resolve(),
        )
    runtime = compose(settings)
    service = create_mfi_app(
        runtime,
        MfiHttpConfig("local", settings.frontend_origin),
    )
    host = FastAPI()
    host.state.mfi_http = service
    return host


def build_packaged_app(
    role, environment, *, provider_factory=packaged_providers, policy_factory=configured_policy
):
    config = ServerConfig.from_environment(environment)
    policy = policy_factory(environment) if role == "api" else None
    providers = provider_factory(environment, profiles=MODEL_PROFILES, source_policy=SOURCE_POLICY)
    try:
        app = create_server(
            config,
            role=role,
            storage_token=providers.token,
            tasks_token=providers.token,
            model=providers.model,
            sources=providers.sources,
        )
        if role == "api":
            prepare_service(app, policy, config.frontend_origin)
        previous = app.router.lifespan_context

        @asynccontextmanager
        async def lifespan(application):
            try:
                async with previous(application) as state:
                    yield state
            finally:
                providers.close()

        app.router.lifespan_context = lifespan
        return app
    except BaseException:
        providers.close()
        raise


class OptionalMfi:
    def __init__(self):
        self.service = None
        self.status = "disabled"
        self.origin = None

    async def __call__(self, scope, receive, send):
        if self.service is None:
            headers = {}
            if scope.get("type") == "http" and self.origin:
                req_headers = dict(scope.get("headers") or ())
                req_origin = req_headers.get(b"origin", b"").decode("latin1")
                if req_origin == self.origin:
                    headers["Access-Control-Allow-Origin"] = self.origin
                    headers["Vary"] = "Origin"
                    if scope.get("method") == "OPTIONS":
                        headers["Access-Control-Allow-Methods"] = "GET, POST, PUT"
                        headers["Access-Control-Allow-Headers"] = "Content-Type, X-Request-ID, Authorization"
                        response = Response(status_code=200, headers=headers)
                        return await response(scope, receive, send)
            response = JSONResponse(
                {
                    "error": {
                        "code": "mfi_unavailable",
                        "message": "MFI is not available",
                        "retryable": True,
                    }
                },
                status_code=503,
                headers=headers,
            )
            return await response(scope, receive, send)
        return await self.service(scope, receive, send)


def configure_optional_mfi(
    host,
    environment=None,
    *,
    builder=build_packaged_app,
    local_builder=build_local_app,
):
    """Import is inert. Parent startup owns and closes the child lifespan explicitly."""
    gateway = OptionalMfi()
    host.state.mfi_gateway = gateway
    for middleware in host.user_middleware:
        if middleware.cls is CORSMiddleware:
            middleware.cls = PartitionedCors
    parent = host.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        active_env = dict(os.environ) if environment is None else environment
        gateway.origin = _valid_origin(active_env.get("FRONTEND_ORIGIN"))
        async with parent(application) as state:
            child = None
            gateway.status = "disabled"
            if active_env.get("MFI_ENABLED") == "true":
                try:
                    if active_env.get("LOCAL_MODE") == "true":
                        child = local_builder(active_env)
                    else:
                        child = builder("api", active_env)
                except (ValueError, StorageError):
                    gateway.status = "unavailable"
            elif active_env.get("MFI_ENABLED", "false") != "false":
                gateway.status = "invalid_configuration"
            if child is None:
                yield state
            else:
                async with child.router.lifespan_context(child):
                    gateway.service = child.state.mfi_http
                    host.state.mfi_http = gateway.service
                    gateway.status = "ready"
                    try:
                        yield state
                    finally:
                        gateway.status = "stopped"
                        gateway.service = None

    host.router.lifespan_context = lifespan
    host.mount("/api/v1", gateway, name="mfi")

    @host.api_route(
        "/mfi-drafter/{legacy_path:path}",
        methods=["GET", "POST", "PUT", "DELETE"],
        include_in_schema=False,
    )
    async def retired_mfi(legacy_path: str):
        return JSONResponse(
            {
                "code": "legacy_mfi_retired",
                "message": "The legacy synchronous MFI workflow is retired in this isolated candidate",
            },
            status_code=410,
        )

    return gateway


def create_api(environment):
    host = FastAPI()
    configure_optional_mfi(host, {**environment, "MFI_ENABLED": "true"})
    return host
