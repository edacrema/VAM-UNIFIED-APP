"""Isolated HITL Market Bulletin ASGI boundary (`/api/v1/market-bulletin/*`).

Composition and resource ownership are explicit and 100% inert on import.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
from typing import Annotated, Literal
from urllib.parse import urlparse
from uuid import UUID

from fastapi import APIRouter, Body, Depends, FastAPI, Query, Request, Response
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

from app.services.market_monitor import schemas as s
from app.services.market_monitor import service
from app.services.market_monitor.analytical_schemas import (
    BasketDefinitionsTable,
    MarketBulletinAnalysisProfile,
)
from app.services.market_monitor.contracts import ContractError
from app.services.market_monitor.report_service import DOCX_MIME
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.source_schemas import PublicSourceState
from app.services.market_monitor.workspace import RelevanceView, UnitPlan
from app.shared.persistence.ports import StorageConflict, StorageError

TITLE = "Market Bulletin Drafter 2.0"
VERSION = "1.0.0"
DESCRIPTION = (
    "Durable zero-LLM market preparation, sequential multilingual human review, "
    "dependency invalidation, versioned report preview, and faithful DOCX export "
    "from immutable confirmed snapshots."
)
type HttpLifespan = Callable[[FastAPI], AbstractAsyncContextManager]

ERRORS = {
    status: {"model": s.ErrorResponse}
    for status in (404, 409, 413, 422, 501, 503)
}
IMPLEMENTED = {"x-implementation-status": "implemented", "x-phase": "4"}


@dataclass(frozen=True)
class MarketBulletinHttpConfig:
    runtime_mode: str
    frontend_origin: str | None

    def __post_init__(self) -> None:
        if self.runtime_mode not in {"local", "gcp", "cloud"}:
            raise ValueError(
                "Market Bulletin HTTP runtime_mode must be local, gcp, or cloud"
            )
        if self.frontend_origin is not None:
            parsed = urlparse(self.frontend_origin)
            if (
                parsed.scheme not in {"http", "https"}
                or not parsed.netloc
                or parsed.path
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError(
                    "Market Bulletin HTTP frontend_origin must be one explicit HTTP(S) origin"
                )


@dataclass
class MarketBulletinHttpState:
    dependencies: MarketBulletinRuntime


class Health(BaseModel):
    status: str = "ok"
    api_version: str = "1"
    service: str = "market_bulletin"
    runtime_mode: str
    scope: str = (
        "Multilingual HITL preparation, sequential review, immutable report preview, "
        "and snapshot-bound DOCX export"
    )
    report_output_available: bool = True
    durable_persistence_available: bool = False
    analytical_preparation_available: bool = True
    frozen_evidence_available: bool = True
    source_retrieval_available: bool = True
    market_data_available: bool = False
    basket_store_available: bool = False
    model_provider_configured: bool = False


def dependencies(request: Request) -> MarketBulletinRuntime:
    return request.app.state.market_bulletin.dependencies


Deps = Annotated[MarketBulletinRuntime, Depends(dependencies)]

router = APIRouter(
    prefix="/market-bulletin",
    tags=["Market Bulletin"],
    responses=ERRORS,
)


# ---------------------------------------------------------------------------
# Catalog, Baskets & Reportability
# ---------------------------------------------------------------------------


@router.get(
    "/cache/status",
    response_model=s.CacheStatusResponse,
    operation_id="getCacheStatus",
    openapi_extra=IMPLEMENTED,
)
def get_cache_status(deps: Deps):
    return service.get_cache_status(deps)


@router.get(
    "/countries",
    response_model=s.CountryListResponse,
    operation_id="listCountries",
    openapi_extra=IMPLEMENTED,
)
def list_countries(deps: Deps):
    return service.list_supported_countries(deps)


@router.get(
    "/countries/{country}/metadata",
    response_model=s.CountryMetadataResponse,
    operation_id="getCountryMetadata",
    openapi_extra=IMPLEMENTED,
)
def get_country_metadata(country: str, deps: Deps):
    return service.get_country_metadata(deps, country)


@router.get(
    "/countries/{country}/commodities",
    response_model=s.CountryCommoditiesResponse,
    operation_id="listCountryCommodities",
    openapi_extra=IMPLEMENTED,
)
def list_country_commodities(country: str, deps: Deps):
    return service.list_country_commodities(deps, country)


@router.get(
    "/countries/{country}/baskets",
    response_model=s.CountryBasketsResponse,
    operation_id="getCountryBaskets",
    openapi_extra=IMPLEMENTED,
)
def get_country_baskets(country: str, deps: Deps):
    return service.get_country_baskets(deps, country)


@router.post(
    "/countries/{country}/baskets/{role}",
    response_model=s.CountryBasketsResponse,
    operation_id="saveCountryBasket",
    openapi_extra=IMPLEMENTED,
)
def save_country_basket(
    country: str,
    role: Literal["primary", "secondary"],
    payload: s.BasketSavePayload,
    deps: Deps,
):
    return service.save_country_basket(deps, country, role, payload)


@router.get(
    "/countries/{country}/baskets/{role}/history",
    response_model=s.BasketHistoryResponse,
    operation_id="listCountryBasketHistory",
    openapi_extra=IMPLEMENTED,
)
def list_country_basket_history(
    country: str,
    role: Literal["primary", "secondary"],
    deps: Deps,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.list_country_basket_history(deps, country, role, limit=limit)


@router.delete(
    "/countries/{country}/baskets/secondary",
    response_model=s.ArchiveSecondaryBasketResponse,
    operation_id="archiveSecondaryBasket",
    openapi_extra=IMPLEMENTED,
)
def archive_secondary_basket(country: str, deps: Deps):
    return service.archive_secondary_basket(deps, country)


@router.post(
    "/countries/{country}/reportable-months",
    response_model=s.ReportableMonthsResponse,
    operation_id="getReportableMonths",
    openapi_extra=IMPLEMENTED,
)
def get_reportable_months(
    country: str,
    deps: Deps,
    body: Annotated[s.ReportableMonthsRequest | None, Body()] = None,
):
    req = body or s.ReportableMonthsRequest()
    include_secondary = (
        req.include_secondary_basket
        if body is not None and "include_secondary_basket" in req.model_fields_set
        else None
    )
    return service.get_reportable_months(
        deps,
        country,
        basket_version_id=req.basket_version_id,
        primary_basket_version_id=req.primary_basket_version_id,
        include_secondary_basket=include_secondary,
        secondary_basket_version_id=req.secondary_basket_version_id,
        admin1_list=req.admin1_list,
    )


@router.post(
    "/countries/{country}/reportable-months/refresh",
    response_model=s.RefreshReportableMonthsResponse,
    operation_id="refreshReportableMonths",
    openapi_extra=IMPLEMENTED,
)
def refresh_reportable_months(
    country: str,
    deps: Deps,
    body: Annotated[s.RefreshReportableMonthsRequest | None, Body()] = None,
):
    req = body or s.RefreshReportableMonthsRequest()
    include_secondary = (
        req.include_secondary_basket
        if body is not None and "include_secondary_basket" in req.model_fields_set
        else None
    )
    return service.refresh_reportable_months(
        deps,
        country,
        basket_version_id=req.basket_version_id,
        primary_basket_version_id=req.primary_basket_version_id,
        include_secondary_basket=include_secondary,
        secondary_basket_version_id=req.secondary_basket_version_id,
        admin1_list=req.admin1_list,
    )


# ---------------------------------------------------------------------------
# Scope Validation & Session Reads
# ---------------------------------------------------------------------------


@router.post(
    "/validate-scope",
    response_model=s.ScopeValidationPreview,
    operation_id="validateScope",
    openapi_extra=IMPLEMENTED,
)
def validate_scope(command: s.ValidateScopeCommand, deps: Deps):
    return service.validate_scope(deps, command)


@router.post(
    "/sessions",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="createSession",
    openapi_extra=IMPLEMENTED,
)
def create_session(command: s.CreateSessionCommand, deps: Deps):
    return service.create_session(deps, command)


@router.get(
    "/sessions",
    response_model=s.SessionList,
    operation_id="listSessions",
    openapi_extra=IMPLEMENTED,
)
def list_sessions(
    deps: Deps,
    cursor: Annotated[str | None, Query(max_length=36)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.list_sessions(deps, cursor, limit)


@router.get(
    "/sessions/{session_id}",
    response_model=s.ReportSession,
    operation_id="getSession",
    openapi_extra=IMPLEMENTED,
)
def get_session(session_id: UUID, deps: Deps):
    return service.read_session(deps, session_id)


@router.get(
    "/sessions/{session_id}/preparation",
    response_model=s.AnalyticalPreparation,
    operation_id="getPreparation",
    openapi_extra=IMPLEMENTED,
)
def get_preparation(session_id: UUID, deps: Deps):
    return service.read_preparation(deps, session_id)


@router.get(
    "/sessions/{session_id}/analysis",
    response_model=MarketBulletinAnalysisProfile,
    operation_id="getAnalysis",
    openapi_extra=IMPLEMENTED,
)
def get_analysis(session_id: UUID, deps: Deps):
    return service.read_analysis_profile(deps, session_id)


@router.get(
    "/sessions/{session_id}/basket-table",
    response_model=BasketDefinitionsTable,
    operation_id="getBasketDefinitionsTable",
    openapi_extra=IMPLEMENTED,
)
def get_basket_definitions_table(session_id: UUID, deps: Deps):
    return service.read_basket_definitions_table(deps, session_id)


@router.get(
    "/sessions/{session_id}/figures",
    response_model=s.FigureList,
    operation_id="listFigures",
    openapi_extra=IMPLEMENTED,
)
def list_figures(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.list_figures(deps, session_id, cursor, limit)


@router.get(
    "/sessions/{session_id}/sources",
    response_model=PublicSourceState,
    operation_id="getSources",
    openapi_extra=IMPLEMENTED,
)
def get_sources(session_id: UUID, deps: Deps):
    return service.read_public_sources(deps, session_id)


@router.get(
    "/sessions/{session_id}/evidence",
    response_model=s.PublicEvidenceManifest,
    operation_id="getEvidence",
    openapi_extra=IMPLEMENTED,
)
def get_evidence(session_id: UUID, deps: Deps):
    return service.read_evidence(deps, session_id)


@router.get(
    "/sessions/{session_id}/unit-plan",
    response_model=UnitPlan,
    operation_id="getUnitPlan",
    openapi_extra=IMPLEMENTED,
)
def get_unit_plan(session_id: UUID, deps: Deps):
    return service.read_unit_plan(deps, session_id)


@router.get(
    "/sessions/{session_id}/evidence/relevance",
    response_model=RelevanceView,
    operation_id="getRelevance",
    openapi_extra=IMPLEMENTED,
)
def get_relevance(
    session_id: UUID,
    deps: Deps,
    unit_id: UUID | None = None,
    section_id: Annotated[str | None, Query(max_length=256)] = None,
):
    return service.read_public_relevance(
        deps, session_id, unit_id=unit_id, section_id=section_id
    )


# ---------------------------------------------------------------------------
# Preparation & Sequential Drafting Commands
# ---------------------------------------------------------------------------


@router.post(
    "/sessions/{session_id}/context-decision",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="decideContextSources",
    openapi_extra=IMPLEMENTED,
)
def decide_context_sources(
    session_id: UUID,
    command: s.SourceDecisionCommand,
    deps: Deps,
):
    return service.decide_context_sources(deps, session_id, command)


@router.post(
    "/sessions/{session_id}/drafting/start",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="startDrafting",
    openapi_extra=IMPLEMENTED,
)
def start_drafting(
    session_id: UUID,
    command: s.StartDraftCommand,
    deps: Deps,
):
    return service.start_drafting(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/units/{unit_id}",
    response_model=s.UnitDetail,
    operation_id="getUnit",
    openapi_extra=IMPLEMENTED,
)
def get_unit(session_id: UUID, unit_id: UUID, deps: Deps):
    return service.read_unit(deps, session_id, unit_id)


@router.put(
    "/sessions/{session_id}/units/{unit_id}/draft",
    response_model=s.SavedDraft,
    operation_id="saveDraft",
    openapi_extra=IMPLEMENTED,
)
def save_draft(
    session_id: UUID,
    unit_id: UUID,
    command: s.SaveDraftCommand,
    deps: Deps,
):
    return service.save_draft(deps, session_id, unit_id, command)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/confirm",
    response_model=s.ConfirmedUnit,
    operation_id="confirmUnit",
    openapi_extra=IMPLEMENTED,
)
def confirm_unit(
    session_id: UUID,
    unit_id: UUID,
    command: s.ConfirmUnitCommand,
    deps: Deps,
):
    return service.confirm_unit(deps, session_id, unit_id, command)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/rewrite",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="rewriteUnit",
    openapi_extra=IMPLEMENTED,
)
def rewrite_unit(
    session_id: UUID,
    unit_id: UUID,
    command: s.RewriteUnitCommand,
    deps: Deps,
):
    return service.rewrite_unit(deps, session_id, unit_id, command)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/reopen",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="reopenUnit",
    openapi_extra=IMPLEMENTED,
)
def reopen_unit(
    session_id: UUID,
    unit_id: UUID,
    command: s.ReopenUnitCommand,
    deps: Deps,
):
    return service.reopen_unit(deps, session_id, unit_id, command)


# ---------------------------------------------------------------------------
# Operations, Artifacts, Reports & Exports
# ---------------------------------------------------------------------------


@router.get(
    "/sessions/{session_id}/operations",
    response_model=s.SessionOperations,
    operation_id="listOperations",
    openapi_extra=IMPLEMENTED,
)
def list_operations(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[str, Query(max_length=36)] = "",
    limit: Annotated[int, Query(ge=1, le=100)] = 100,
):
    return service.list_operations(deps, session_id, cursor, limit)


@router.get(
    "/sessions/{session_id}/operations/{operation_id}",
    response_model=s.PublicOperation,
    operation_id="getOperation",
    openapi_extra=IMPLEMENTED,
)
def get_operation(session_id: UUID, operation_id: UUID, deps: Deps):
    return service.read_operation(deps, session_id, operation_id)


@router.post(
    "/sessions/{session_id}/operations/{operation_id}/retry",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="retryOperation",
    openapi_extra=IMPLEMENTED,
)
def retry_operation(
    session_id: UUID,
    operation_id: UUID,
    command: s.RetryOperationCommand,
    deps: Deps,
):
    return service.retry_operation(deps, session_id, operation_id, command)


@router.get(
    "/sessions/{session_id}/artifacts/{artifact_id}",
    operation_id="getArtifact",
    openapi_extra=IMPLEMENTED,
    responses={
        200: {
            "description": "Verified session-scoped artifact bytes",
            "content": {
                "application/octet-stream": {
                    "schema": {"type": "string", "format": "binary"}
                }
            },
        }
    },
)
def get_artifact(session_id: UUID, artifact_id: UUID, deps: Deps):
    value = service.read_session_artifact(deps, session_id, artifact_id)
    headers = {
        "X-Content-SHA256": value.sha256,
        "X-Content-Type-Options": "nosniff",
    }
    if value.filename:
        headers["Content-Disposition"] = f'attachment; filename="{value.filename}"'
    return Response(value.content, media_type=value.mime_type, headers=headers)


@router.post(
    "/sessions/{session_id}/reports/assemble",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="assembleReport",
    openapi_extra=IMPLEMENTED,
)
def assemble_report(session_id: UUID, command: s.Command, deps: Deps):
    return service.assemble_report(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/reports",
    response_model=s.ReportStatus,
    operation_id="getReports",
    openapi_extra=IMPLEMENTED,
)
def get_reports(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[str, Query(max_length=36)] = "",
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.get_reports(deps, session_id, cursor, limit)


@router.get(
    "/sessions/{session_id}/reports/{snapshot_id}",
    response_model=s.ReportPreview,
    operation_id="getReportPreview",
    openapi_extra=IMPLEMENTED,
)
def get_report_preview(session_id: UUID, snapshot_id: UUID, deps: Deps):
    return service.get_report_preview(deps, session_id, snapshot_id)


@router.get(
    "/sessions/{session_id}/reports/{snapshot_id}/preview",
    response_model=s.ReportPreview,
    include_in_schema=False,
)
def get_report_preview_alias(session_id: UUID, snapshot_id: UUID, deps: Deps):
    return service.get_report_preview(deps, session_id, snapshot_id)


@router.post(
    "/sessions/{session_id}/exports",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="exportReport",
    openapi_extra=IMPLEMENTED,
)
def export_report(
    session_id: UUID,
    command: s.ExportRequestCommand,
    deps: Deps,
):
    return service.export_report(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/exports/{export_id}/download",
    operation_id="downloadReport",
    openapi_extra=IMPLEMENTED,
    responses={
        200: {
            "description": "Verified snapshot-bound DOCX report export",
            "content": {
                DOCX_MIME: {
                    "schema": {"type": "string", "format": "binary"}
                }
            },
        }
    },
)
def download_report(session_id: UUID, export_id: UUID, deps: Deps):
    value = service.download_report(deps, session_id, export_id)
    return Response(
        value.content,
        media_type=value.mime_type,
        headers={
            "Content-Disposition": f'attachment; filename="{value.filename}"',
            "X-Content-SHA256": value.sha256,
            "X-Content-Type-Options": "nosniff",
        },
    )


def configure_cors(app: FastAPI, origin: str) -> None:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[origin],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "DELETE"],
        allow_headers=["Content-Type", "X-Request-ID", "Authorization"],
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

    @app.api_route(
        "/docs/oauth2-redirect", methods=["GET", "HEAD"], include_in_schema=False
    )
    async def oauth_redirect():
        return get_swagger_ui_oauth2_redirect_html()

    @app.api_route("/redoc", methods=["GET", "HEAD"], include_in_schema=False)
    async def redoc(request: Request):
        root = request.scope.get("root_path", "").rstrip("/")
        return get_redoc_html(
            openapi_url=root + "/openapi.json", title=app.title + " - ReDoc"
        )


def create_market_bulletin_app(
    dependencies: MarketBulletinRuntime,
    config: MarketBulletinHttpConfig,
    *,
    lifespan: HttpLifespan | None = None,
) -> FastAPI:
    """Create the isolated Market Bulletin FastAPI sub-app without touching injected ports."""
    app = FastAPI(
        title=TITLE,
        version=VERSION,
        description=DESCRIPTION,
        openapi_url=None,
        lifespan=lifespan,
    )
    app.state.market_bulletin = MarketBulletinHttpState(dependencies)

    def _health_payload(deps: MarketBulletinRuntime) -> Health:
        return Health(
            runtime_mode=config.runtime_mode,
            durable_persistence_available=deps.repository is not None,
            market_data_available=deps.price_data is not None,
            basket_store_available=deps.baskets is not None,
            model_provider_configured=deps.model is not None,
        )

    @app.get("/health", response_model=Health, operation_id="health")
    def health(deps: Deps) -> Health:
        return _health_payload(deps)

    @app.get("/market-bulletin/health", response_model=Health, include_in_schema=False)
    def prefixed_health(deps: Deps) -> Health:
        return _health_payload(deps)

    app.include_router(router)

    @app.exception_handler(StorageError)
    async def storage_error(request: Request, error: StorageError):
        status = (
            404
            if isinstance(error, StorageConflict) and error.code == "record_not_found"
            else 409
            if isinstance(error, StorageConflict)
            else 503
        )
        payload = s.ErrorResponse(
            error=s.ApiError(
                code=(
                    error.code
                    if isinstance(error, StorageConflict)
                    else "storage_unavailable"
                ),
                message=(
                    "Record not found"
                    if status == 404
                    else "The command conflicts with current state"
                    if status == 409
                    else "Durable storage could not be verified; retry after resolving the storage error"
                ),
                retryable=status == 503,
            )
        )
        return JSONResponse(status_code=status, content=payload.model_dump(mode="json"))

    @app.exception_handler(ContractError)
    async def contract_error(request: Request, error: ContractError):
        return JSONResponse(
            status_code=error.status,
            content=s.ErrorResponse(error=error.error).model_dump(mode="json"),
        )

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, error: RequestValidationError):
        # Never echo rejected input or raw Pydantic contexts (which may hold private text).
        issues = tuple(
            s.Issue(
                code=str(item["type"]),
                message="Invalid value or document structure",
                field=".".join(str(p) for p in item["loc"]),
                severity="error",
            )
            for item in error.errors()
        )
        result = s.ErrorResponse(
            error=s.ApiError(
                code="validation_error",
                message="Request does not match the versioned contract",
                issues=issues,
            )
        )
        return JSONResponse(status_code=422, content=result.model_dump(mode="json"))

    if config.frontend_origin is not None:
        configure_cors(app, config.frontend_origin)

    production_routes = tuple(app.routes)

    def complete_openapi() -> dict:
        if app.openapi_schema is None:
            schema = get_openapi(
                title=app.title,
                version=app.version,
                description=app.description,
                routes=production_routes,
            )
            for model in (s.ContractCatalog,):
                definition = model.model_json_schema(
                    ref_template="#/components/schemas/{model}"
                )
                for name, child in definition.pop("$defs", {}).items():
                    schema["components"]["schemas"].setdefault(name, child)
                schema["components"]["schemas"][model.__name__] = definition
            app.openapi_schema = schema
        return app.openapi_schema

    app.openapi = complete_openapi
    install_documentation(app)
    return app


def canonical_openapi(service: FastAPI, *, prefix: str = "/api/v1") -> dict:
    """Project public `/api/v1` OpenAPI schema from effective Market Bulletin routes."""
    schema = deepcopy(service.openapi())
    schema["paths"] = {
        prefix + path: value for path, value in schema["paths"].items()
    }
    return schema


def mount_market_bulletin(
    host: FastAPI,
    service: FastAPI,
    *,
    path: str = "/api/v1",
) -> None:
    """Mount Market Bulletin onto a host application and wrap its child lifespan."""
    if not path.startswith("/") or path == "/" or path.endswith("/") or "{" in path:
        raise ValueError(
            "Market Bulletin mount requires a non-root literal path without a trailing slash"
        )
    candidates = [
        path,
        *(
            path + child.path
            for child in iter_route_contexts(service.routes)
            if child.path
        ),
    ]
    for route in iter_route_contexts(host.routes):
        other = route.path or ""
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
            raise ValueError(
                "Market Bulletin mount overlaps an existing host route: " + other
            )
    parent_lifespan = host.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with parent_lifespan(app) as state, service.router.lifespan_context(service):
            yield state

    host.mount(path, service, name="market_bulletin")
    host.router.lifespan_context = lifespan
