"""Optional HITL service composition, shared by dedicated APIs and the unified VAM host."""

import os
from contextlib import asynccontextmanager
from dataclasses import replace
from functools import partial
from urllib.parse import urlparse

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette._utils import get_route_path
from starlette.responses import JSONResponse, Response

from app.execution_server import ServerConfig, create_server
from app.hitl_runtime import (
    HitlServiceSpec,
    market_bulletin_service_spec,
    mfi_service_spec,
    seasonal_outlook_service_spec,
)
from app.mfi_access import AccessBoundary, configured_policy
from app.shared.infrastructure.env import service_env
from app.shared.infrastructure.factory import runtime_providers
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
    """Preserve the host's exact CORS options outside the reserved /api/v1 HITL subtree."""

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        path = get_route_path(scope)
        if path == "/api/v1" or path.startswith("/api/v1/"):
            return await self.app(scope, receive, send)
        return await super().__call__(scope, receive, send)


def prepare_service(application, policy, origin, *, spec: HitlServiceSpec | None = None):
    active_spec = spec or mfi_service_spec()
    service = getattr(application.state, active_spec.state_attr)
    service.add_middleware(
        AccessBoundary,
        policy=policy,
        service_label=active_spec.service_label,
        scope_key=active_spec.principal_scope_key,
    )
    service.add_middleware(
        CORSMiddleware,
        allow_origins=[origin],
        allow_credentials=False,
        allow_methods=list(active_spec.allowed_http_methods),
        allow_headers=["Content-Type", "X-Request-ID", "Authorization"],
    )
    return service


def build_local_app(environment, *, spec: HitlServiceSpec | None = None):
    """Compose local SQLite + filesystem HITL runtime inside the unified host."""
    from app.bootstrap import compose
    from app.environment import BACKEND_DIRECTORY
    from app.shared.infrastructure.config import Settings

    active_spec = spec or mfi_service_spec()
    settings = Settings.from_environment(environment, env_prefix=active_spec.env_prefix)
    if settings.mode != "local":
        raise ValueError("build_local_app requires LOCAL_MODE=true")
    if not settings.local_data_dir.is_absolute():
        settings = replace(
            settings,
            local_data_dir=(BACKEND_DIRECTORY / settings.local_data_dir).resolve(),
        )
    runtime = compose(settings, spec=active_spec)
    service = active_spec.create_http_service(runtime, "local", settings.frontend_origin)
    host = FastAPI()
    setattr(host.state, active_spec.state_attr, service)
    return host


def build_packaged_app(
    role,
    environment,
    *,
    provider_factory=runtime_providers,
    policy_factory=configured_policy,
    spec: HitlServiceSpec | None = None,
):
    active_spec = spec or mfi_service_spec()
    config_kwargs: dict = {"env_prefix": active_spec.env_prefix}
    if (
        active_spec.host_timeout_seconds != 295
        or active_spec.task_dispatch_deadline_seconds != 300
    ):
        config_kwargs["host_timeout"] = active_spec.host_timeout_seconds
        config_kwargs["dispatch_deadline"] = active_spec.task_dispatch_deadline_seconds
    config = ServerConfig.from_environment(environment, **config_kwargs)
    if role == "api":
        policy = (
            policy_factory(environment)
            if active_spec.env_prefix == "MFI"
            else policy_factory(environment, env_prefix=active_spec.env_prefix)
        )
    else:
        policy = None
    provider_kwargs: dict = {
        "profiles": active_spec.model_profiles,
        "source_policy": active_spec.source_policy,
    }
    if active_spec.model_profile_defaults:
        provider_kwargs["profile_defaults"] = active_spec.model_profile_defaults
    if active_spec.env_prefix != "MFI" or active_spec.schema_name != "mfi_structured_output":
        provider_kwargs["env_prefix"] = active_spec.env_prefix
        provider_kwargs["schema_name"] = active_spec.schema_name
    providers = provider_factory(environment, **provider_kwargs)
    provider_token = getattr(providers, "token", None)
    try:
        app = create_server(
            config,
            role=role,
            storage_token=provider_token,
            tasks_token=provider_token,
            model=providers.model,
            sources=providers.sources,
            spec=active_spec,
        )
        if role == "api":
            prepare_service(app, policy, config.frontend_origin, spec=active_spec)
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


class OptionalHitlService:
    def __init__(self, spec: HitlServiceSpec):
        self.spec = spec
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
                        headers["Access-Control-Allow-Methods"] = ", ".join(
                            self.spec.allowed_http_methods
                        )
                        headers["Access-Control-Allow-Headers"] = (
                            "Content-Type, X-Request-ID, Authorization"
                        )
                        response = Response(status_code=200, headers=headers)
                        return await response(scope, receive, send)
            response = JSONResponse(
                {
                    "error": {
                        "code": self.spec.unavailable_code,
                        "message": self.spec.unavailable_message,
                        "retryable": True,
                    }
                },
                status_code=503,
                headers=headers,
            )
            return await response(scope, receive, send)
        return await self.service(scope, receive, send)


class OptionalMfi(OptionalHitlService):
    def __init__(self):
        super().__init__(mfi_service_spec())


class HitlApiGateway:
    """Composite /api/v1 ASGI dispatcher across independently toggleable HITL services."""

    def __init__(self):
        self.services: dict[str, OptionalHitlService] = {}
        self.default_service: OptionalHitlService | None = None

    def register(self, gateway: OptionalHitlService, *, is_default: bool = False) -> None:
        self.services[gateway.spec.api_prefix] = gateway
        if is_default or self.default_service is None:
            self.default_service = gateway

    def resolve(self, sub_path: str) -> OptionalHitlService | None:
        for prefix in sorted(self.services, key=len, reverse=True):
            if sub_path == prefix or sub_path.startswith(prefix + "/"):
                return self.services[prefix]
        return self.default_service

    async def __call__(self, scope, receive, send):
        sub_path = get_route_path(scope) if scope.get("type") in {"http", "websocket"} else "/"
        target = self.resolve(sub_path)
        if target is None:
            response = JSONResponse(
                {
                    "error": {
                        "code": "hitl_unavailable",
                        "message": "HITL service is not available",
                        "retryable": True,
                    }
                },
                status_code=503,
            )
            return await response(scope, receive, send)
        return await target(scope, receive, send)


def _ensure_api_v1_gateway(host) -> HitlApiGateway:
    existing = getattr(host.state, "hitl_gateway", None)
    if existing is not None:
        return existing
    for middleware in host.user_middleware:
        if middleware.cls is CORSMiddleware:
            middleware.cls = PartitionedCors
    router_gateway = HitlApiGateway()
    host.state.hitl_gateway = router_gateway
    host.mount("/api/v1", router_gateway, name="mfi")
    return router_gateway


def configure_optional_hitl_service(
    host,
    spec: HitlServiceSpec,
    environment=None,
    *,
    builder=None,
    local_builder=None,
    is_default: bool = False,
):
    """Import is inert. Parent startup owns and closes each child lifespan explicitly."""
    effective_builder = builder or (
        build_packaged_app
        if spec.service_id == "mfi"
        else partial(build_packaged_app, spec=spec)
    )
    effective_local_builder = local_builder or (
        build_local_app
        if spec.service_id == "mfi"
        else partial(build_local_app, spec=spec)
    )
    gateway = OptionalMfi() if spec.service_id == "mfi" else OptionalHitlService(spec)
    setattr(host.state, spec.gateway_attr, gateway)
    router_gateway = _ensure_api_v1_gateway(host)
    router_gateway.register(gateway, is_default=is_default)
    parent = host.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        active_env = dict(os.environ) if environment is None else environment
        gateway.origin = _valid_origin(active_env.get("FRONTEND_ORIGIN"))
        async with parent(application) as state:
            child = None
            gateway.status = "disabled"
            enabled_flag = service_env(active_env, spec.env_prefix, "ENABLED", "false")
            if enabled_flag == "true":
                try:
                    if active_env.get("LOCAL_MODE") == "true":
                        child = effective_local_builder(active_env)
                    else:
                        child = effective_builder("api", active_env)
                except (ValueError, StorageError):
                    gateway.status = "unavailable"
            elif enabled_flag != "false":
                gateway.status = "invalid_configuration"
            if child is None:
                yield state
            else:
                async with child.router.lifespan_context(child):
                    gateway.service = getattr(child.state, spec.state_attr)
                    setattr(host.state, spec.state_attr, gateway.service)
                    gateway.status = "ready"
                    try:
                        yield state
                    finally:
                        gateway.status = "stopped"
                        gateway.service = None

    host.router.lifespan_context = lifespan
    return gateway


def configure_optional_mfi(
    host,
    environment=None,
    *,
    builder=build_packaged_app,
    local_builder=build_local_app,
):
    """Backward-compatible MFI host registration plus legacy /mfi-drafter/* retirement."""
    gateway = configure_optional_hitl_service(
        host,
        mfi_service_spec(),
        environment,
        builder=builder,
        local_builder=local_builder,
        is_default=True,
    )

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


def _retired_market_monitor_response() -> JSONResponse:
    return JSONResponse(
        {
            "code": "legacy_market_monitor_retired",
            "message": (
                "The legacy Market Monitor HTTP workflow (/market-monitor/*) "
                "is retired; use /api/v1/market-bulletin/*"
            ),
        },
        status_code=410,
    )


def configure_optional_market_bulletin(
    host,
    environment=None,
    *,
    builder=None,
    local_builder=None,
    is_default: bool = False,
):
    """Market Bulletin HITL host registration plus legacy /market-monitor/* retirement."""
    gateway = configure_optional_hitl_service(
        host,
        market_bulletin_service_spec(),
        environment,
        builder=builder,
        local_builder=local_builder,
        is_default=is_default,
    )

    @host.api_route(
        "/market-monitor",
        methods=["GET", "POST", "PUT", "DELETE"],
        include_in_schema=False,
    )
    async def retired_market_monitor_root():
        return _retired_market_monitor_response()

    @host.api_route(
        "/market-monitor/{legacy_path:path}",
        methods=["GET", "POST", "PUT", "DELETE"],
        include_in_schema=False,
    )
    async def retired_market_monitor(legacy_path: str):
        _ = legacy_path
        return _retired_market_monitor_response()

    return gateway


def _retired_seasonal_outlook_response() -> JSONResponse:
    return JSONResponse(
        {
            "code": "legacy_seasonal_outlook_retired",
            "message": (
                "The legacy Seasonal Outlook HTTP workflow (/seasonal-outlook/*) "
                "is retired; use /api/v1/seasonal-outlook/*"
            ),
        },
        status_code=410,
    )


def configure_optional_seasonal_outlook(
    host,
    environment=None,
    *,
    builder=None,
    local_builder=None,
    is_default: bool = False,
):
    """Seasonal Outlook HITL host registration plus legacy /seasonal-outlook/* retirement."""
    gateway = configure_optional_hitl_service(
        host,
        seasonal_outlook_service_spec(),
        environment,
        builder=builder,
        local_builder=local_builder,
        is_default=is_default,
    )

    @host.api_route(
        "/seasonal-outlook",
        methods=["GET", "POST", "PUT", "DELETE"],
        include_in_schema=False,
    )
    async def retired_seasonal_outlook_root():
        return _retired_seasonal_outlook_response()

    @host.api_route(
        "/seasonal-outlook/{legacy_path:path}",
        methods=["GET", "POST", "PUT", "DELETE"],
        include_in_schema=False,
    )
    async def retired_seasonal_outlook(legacy_path: str):
        _ = legacy_path
        return _retired_seasonal_outlook_response()

    return gateway


def create_api(environment, *, spec: HitlServiceSpec | None = None):
    active_spec = spec or mfi_service_spec()
    host = FastAPI()
    enabled_env = {**environment, f"{active_spec.env_prefix}_ENABLED": "true"}
    if active_spec.service_id == "mfi":
        configure_optional_mfi(host, enabled_env)
    elif active_spec.service_id == "market_bulletin":
        configure_optional_market_bulletin(host, enabled_env, is_default=True)
    elif active_spec.service_id == "seasonal_outlook":
        configure_optional_seasonal_outlook(host, enabled_env, is_default=True)
    else:
        configure_optional_hitl_service(host, active_spec, enabled_env, is_default=True)
    return host
