"""Isolated MFI ASGI boundary. Composition and resource ownership are explicit."""

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
from urllib.parse import urlparse

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import (
    get_redoc_html,
    get_swagger_ui_html,
    get_swagger_ui_oauth2_redirect_html,
)
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from fastapi.routing import iter_route_contexts
from pydantic import BaseModel
from starlette.routing import Mount

from app.services.mfi_drafter.context_schemas import ContextCall, ContextPlan
from app.services.mfi_drafter.contracts import ContractError
from app.services.mfi_drafter.router import Deps, proof, router
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.schemas import ApiError, ContractCatalog, ErrorResponse, Issue
from app.shared.persistence.ports import StorageConflict, StorageError

TITLE = "MFI Drafter 2.0"
VERSION = "1.0.0"
DESCRIPTION = "Durable preparation, sequential review and dependency re-review; versioned report preview and faithful DOCX from immutable confirmed snapshots."
type HttpLifespan = Callable[[FastAPI], AbstractAsyncContextManager]


@dataclass(frozen=True)
class MfiHttpConfig:
    runtime_mode: str
    # None delegates CORS to the enclosing composition (standalone uses this).
    frontend_origin: str | None

    def __post_init__(self):
        if self.runtime_mode not in {"local", "gcp", "cloud"}:
            raise ValueError("MFI HTTP runtime_mode must be local, gcp, or cloud")
        if self.frontend_origin is not None:
            parsed = urlparse(self.frontend_origin)
            if (
                parsed.scheme not in {"http", "https"}
                or not parsed.netloc
                or parsed.path
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError("MFI HTTP frontend_origin must be one explicit HTTP(S) origin")


@dataclass
class MfiHttpState:
    # The only replaceable runtime reference; requests and health read it afresh.
    dependencies: MfiRuntime


class Health(BaseModel):
    status: str = "ok"
    api_version: str = "1"
    runtime_mode: str
    scope: str = "Full sequential review, immutable report preview and snapshot-bound DOCX export"
    report_output_available: bool = True
    report_generation_available: bool = False
    durable_persistence_available: bool = False
    analytical_preparation_available: bool = True
    frozen_evidence_available: bool = True
    source_retrieval_available: bool = True
    context_analysis_available: bool = True
    model_provider_configured: bool = False


def configure_cors(app: FastAPI, origin: str) -> None:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[origin],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT"],
        allow_headers=["Content-Type", "X-Request-ID"],
    )


def install_documentation(app: FastAPI) -> None:
    """Request-local server URLs; never mutate the cached schema on first access."""

    @app.api_route("/openapi.json", methods=["GET", "HEAD"], include_in_schema=False)
    async def openapi(request: Request):
        schema = deepcopy(app.openapi())
        root = request.scope.get("root_path", "").rstrip("/")
        if root:
            schema["servers"] = [{"url": root}]
        return JSONResponse(schema)

    @app.api_route("/docs", methods=["GET", "HEAD"], include_in_schema=False)
    async def swagger(request: Request):
        root = request.scope.get("root_path", "").rstrip("/")
        return get_swagger_ui_html(
            openapi_url=root + "/openapi.json",
            title=app.title + " - Swagger UI",
            oauth2_redirect_url=root + "/docs/oauth2-redirect",
        )

    @app.api_route("/docs/oauth2-redirect", methods=["GET", "HEAD"], include_in_schema=False)
    async def oauth_redirect():
        return get_swagger_ui_oauth2_redirect_html()

    @app.api_route("/redoc", methods=["GET", "HEAD"], include_in_schema=False)
    async def redoc(request: Request):
        root = request.scope.get("root_path", "").rstrip("/")
        return get_redoc_html(openapi_url=root + "/openapi.json", title=app.title + " - ReDoc")


def create_mfi_app(
    dependencies: MfiRuntime, config: MfiHttpConfig, *, lifespan: HttpLifespan | None = None
) -> FastAPI:
    """Accept a composed runtime; never bootstrap, recover, poll or close injected ports.

    A caller may supply its own resource lifespan. When mounted, use mount_mfi
    to enter it explicitly with the host lifespan. Initialization errors propagate.
    """
    app = FastAPI(
        title=TITLE, version=VERSION, description=DESCRIPTION, openapi_url=None, lifespan=lifespan
    )
    app.state.mfi = MfiHttpState(dependencies)
    app.include_router(router)
    app.include_router(proof)

    @app.exception_handler(StorageError)
    async def storage_error(request: Request, error: StorageError):
        status = (
            404
            if isinstance(error, StorageConflict) and error.code == "record_not_found"
            else 409
            if isinstance(error, StorageConflict)
            else 503
        )
        payload = ErrorResponse(
            error=ApiError(
                code=error.code if isinstance(error, StorageConflict) else "storage_unavailable",
                message="Record not found"
                if status == 404
                else "The command conflicts with current state"
                if status == 409
                else "Durable storage could not be verified; retry after resolving the storage error",
                retryable=status == 503,
            )
        )
        return JSONResponse(status_code=status, content=payload.model_dump(mode="json"))

    @app.exception_handler(ContractError)
    async def contract_error(request: Request, error: ContractError):
        return JSONResponse(
            status_code=error.status,
            content=ErrorResponse(error=error.error).model_dump(mode="json"),
        )

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, error: RequestValidationError):
        # Do not echo rejected input or raw Pydantic contexts (which may contain private text).
        issues = tuple(
            Issue(
                code=str(item["type"]),
                message="Invalid value or document structure",
                field=".".join(str(p) for p in item["loc"]),
            )
            for item in error.errors()
        )
        result = ErrorResponse(
            error=ApiError(
                code="validation_error",
                message="Request does not match the versioned contract",
                issues=issues,
            )
        )
        return JSONResponse(status_code=422, content=result.model_dump(mode="json"))

    if config.frontend_origin is not None:
        configure_cors(app, config.frontend_origin)

    @app.get("/health", response_model=Health, operation_id="health")
    def health(deps: Deps) -> Health:
        return Health(
            runtime_mode=config.runtime_mode,
            durable_persistence_available=deps.repository is not None,
            model_provider_configured=deps.model is not None,
        )

    # Capture production routes before adding docs or any harness-only routes.
    production_routes = tuple(app.routes)

    def complete_openapi():
        if app.openapi_schema is None:
            schema = get_openapi(
                title=app.title,
                version=app.version,
                description=app.description,
                routes=production_routes,
            )
            for model in (ContractCatalog, ContextCall, ContextPlan):
                definition = model.model_json_schema(ref_template="#/components/schemas/{model}")
                for name, child in definition.pop("$defs", {}).items():
                    schema["components"]["schemas"].setdefault(name, child)
                schema["components"]["schemas"][model.__name__] = definition
            app.openapi_schema = schema
        return app.openapi_schema

    app.openapi = complete_openapi
    install_documentation(app)
    return app


def canonical_openapi(service: FastAPI, *, prefix: str = "/api/v1") -> dict:
    """Public v1 contract projected from effective service routes, not a saved JSON."""
    schema = deepcopy(service.openapi())
    schema["paths"] = {prefix + path: value for path, value in schema["paths"].items()}
    return schema


def mount_mfi(host: FastAPI, service: FastAPI, *, path: str = "/api/v1") -> None:
    """Reserve one subtree and explicitly enter the child's lifespan after the host's.

    Compose before serving. Failure of an explicit lifecycle hook fails startup;
    configuration failure should be handled before calling this function so an
    optional host service can stay disabled. External ports are never auto-closed.
    """
    if not path.startswith("/") or path == "/" or path.endswith("/") or "{" in path:
        raise ValueError("MFI mount requires a non-root literal path without a trailing slash")
    candidates = [
        path,
        *(path + child.path for child in iter_route_contexts(service.routes) if child.path),
    ]
    for route in iter_route_contexts(host.routes):
        other = route.path or ""
        # Parameter/catch-all routes may own this subtree without a literal prefix.
        dynamic_overlap = "{" in other and any(
            route.path_regex.fullmatch(candidate) for candidate in candidates
        )
        if (
            other == path
            or other.startswith(path + "/")
            or dynamic_overlap
            or isinstance(route.original_route, Mount)
            and (not other or path.startswith(other + "/"))
        ):
            raise ValueError("MFI mount overlaps an existing host route: " + other)
    parent_lifespan = host.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app):
        async with parent_lifespan(app) as state:
            async with service.router.lifespan_context(service):
                # Do not merge child lifespan state into the host request state.
                yield state

    host.mount(path, service, name="mfi")
    host.router.lifespan_context = lifespan
