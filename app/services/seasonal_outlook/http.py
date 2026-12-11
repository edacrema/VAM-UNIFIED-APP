"""Isolated HITL 2.0 Seasonal Outlook ASGI boundary (`/api/v1/seasonal-outlook/*`).

Composition and resource ownership are explicit and 100% inert on import.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
from typing import Annotated
from urllib.parse import urlparse
from uuid import UUID

from fastapi import APIRouter, Body, Depends, FastAPI, File, Form, Query, Request, Response, UploadFile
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
from starlette.routing import Mount

from app.services.seasonal_outlook import preparation_service, report_service, review_flow, revisions, service
from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.contracts import ContractError
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.persistence.ports import StorageConflict, StorageError

TITLE = "Seasonal Outlook Drafter 2.0"
VERSION = "1.0.0"
DESCRIPTION = (
    "Durable multimodal map extraction and iterative analyst evidence review, "
    "isolated 3-stage scientific prose generation, rich-text human editing, AI rewrite, "
    "and snapshot-bound DOCX / audit ZIP exports."
)
type HttpLifespan = Callable[[FastAPI], AbstractAsyncContextManager]

ERRORS = {
    status: {"model": s.ErrorResponse}
    for status in (404, 409, 413, 422, 503)
}


@dataclass(frozen=True)
class SeasonalHttpConfig:
    runtime_mode: str
    frontend_origin: str | None

    def __post_init__(self) -> None:
        if self.runtime_mode not in {"local", "gcp", "cloud"}:
            raise ValueError("Seasonal HTTP runtime_mode must be local, gcp, or cloud")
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
                    "Seasonal HTTP frontend_origin must be one explicit HTTP(S) origin"
                )


@dataclass
class SeasonalHttpState:
    dependencies: SeasonalRuntime


def get_runtime(request: Request) -> SeasonalRuntime:
    return request.app.state.so.dependencies


Deps = Annotated[SeasonalRuntime, Depends(get_runtime)]


def configure_cors(app: FastAPI, origin: str) -> None:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[origin],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "DELETE"],
        allow_headers=["Content-Type", "X-Request-ID", "Authorization"],
    )


def install_documentation(app: FastAPI) -> None:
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


router = APIRouter(prefix="/seasonal-outlook", tags=["Seasonal Outlook"], responses=ERRORS)


@router.get("/health", response_model=s.HealthResponse, operation_id="getSeasonalHealth")
def get_health(request: Request, deps: Deps) -> s.HealthResponse:
    return s.HealthResponse(
        runtime_mode=request.app.state.runtime_mode,
        model_provider_configured=deps.model is not None,
    )


@router.get("/info", response_model=s.ServiceInfo, operation_id="getSeasonalInfo")
def get_info() -> s.ServiceInfo:
    return service.get_service_info()


@router.get("/calendar-preview", operation_id="previewSeasonalCalendar")
def get_calendar_preview(
    region_id: str = Query(..., min_length=1),
    report_date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    return service.preview_calendar(region_id, report_date)


@router.post(
    "/sessions",
    response_model=s.ReportSession,
    status_code=201,
    operation_id="createSeasonalSession",
)
def create_session(
    deps: Deps,
    command: s.CreateSessionCommand = Body(...),
) -> s.ReportSession:
    return preparation_service.create_session(deps, command)


@router.get("/sessions", response_model=s.SessionList, operation_id="listSeasonalSessions")
def list_sessions(
    deps: Deps,
    cursor: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=100),
) -> s.SessionList:
    return service.list_sessions(deps, cursor=cursor, limit=limit)


@router.get(
    "/sessions/{session_id}",
    response_model=s.ReportSession,
    operation_id="getSeasonalSession",
)
def get_session(session_id: UUID, deps: Deps) -> s.ReportSession:
    return service.get_session(deps, session_id)


@router.post(
    "/sessions/{session_id}/maps",
    response_model=s.AnalyticalPreparation,
    operation_id="uploadSeasonalMap",
)
async def upload_map(
    session_id: UUID,
    deps: Deps,
    file: UploadFile = File(...),
    product: str | None = Form(default=None),
    note: str = Form(default=""),
    issue_date: str | None = Form(default=None),
) -> s.AnalyticalPreparation:
    raw_bytes = await file.read()
    return preparation_service.upload_map(
        deps,
        session_id,
        filename=file.filename or "map.png",
        data=raw_bytes,
        product=product,
        note=note,
        issue_date=issue_date,
    )


@router.delete(
    "/sessions/{session_id}/maps/{figure_id}",
    response_model=s.AnalyticalPreparation,
    operation_id="deleteSeasonalMap",
)
def delete_map(
    session_id: UUID,
    figure_id: str,
    deps: Deps,
) -> s.AnalyticalPreparation:
    return preparation_service.delete_map(deps, session_id, figure_id)


@router.get(
    "/sessions/{session_id}/preparation",
    response_model=s.AnalyticalPreparation,
    operation_id="getSeasonalPreparation",
)
def get_preparation(session_id: UUID, deps: Deps) -> s.AnalyticalPreparation:
    return service.get_preparation(deps, session_id)


@router.post(
    "/sessions/{session_id}/extract",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="startSeasonalExtraction",
)
def start_extraction(
    session_id: UUID,
    deps: Deps,
    command: s.StartExtractCommand = Body(...),
) -> s.AcceptedOperation:
    return preparation_service.start_extraction(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/evidence-versions",
    response_model=tuple[s.EvidenceVersionSummary, ...],
    operation_id="listSeasonalEvidenceVersions",
)
def list_evidence_versions(
    session_id: UUID,
    deps: Deps,
) -> tuple[s.EvidenceVersionSummary, ...]:
    return service.list_evidence_versions(deps, session_id)


@router.get(
    "/sessions/{session_id}/evidence-versions/{version_number}",
    response_model=s.EvidenceVersionRecord,
    operation_id="getSeasonalEvidenceVersion",
)
def get_evidence_version(
    session_id: UUID,
    version_number: int,
    deps: Deps,
) -> s.EvidenceVersionRecord:
    return service.get_evidence_version(deps, session_id, version_number)


@router.post(
    "/sessions/{session_id}/evidence/feedback",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="submitSeasonalEvidenceFeedback",
)
def submit_evidence_feedback(
    session_id: UUID,
    deps: Deps,
    command: s.EvidenceFeedbackCommand = Body(...),
) -> s.AcceptedOperation:
    return preparation_service.submit_evidence_feedback(deps, session_id, command)


@router.post(
    "/sessions/{session_id}/evidence/confirm",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="confirmSeasonalEvidence",
)
def confirm_evidence(
    session_id: UUID,
    deps: Deps,
    command: s.ConfirmEvidenceCommand = Body(...),
) -> s.AcceptedOperation:
    return preparation_service.confirm_evidence(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/sources",
    response_model=s.PublicSourceState,
    operation_id="getSeasonalSources",
)
def get_sources(session_id: UUID, deps: Deps) -> s.PublicSourceState:
    return service.get_sources(deps, session_id)


@router.get(
    "/sessions/{session_id}/figures",
    response_model=tuple[s.PreparedFigure, ...],
    operation_id="getSeasonalFigures",
)
def get_figures(session_id: UUID, deps: Deps) -> tuple[s.PreparedFigure, ...]:
    return service.get_figures(deps, session_id)


@router.get(
    "/sessions/{session_id}/evidence",
    response_model=s.EvidenceManifest,
    operation_id="getSeasonalEvidenceManifest",
)
def get_evidence(session_id: UUID, deps: Deps) -> s.EvidenceManifest:
    return service.get_evidence_manifest(deps, session_id)


@router.get(
    "/sessions/{session_id}/evidence/relevance",
    response_model=s.RelevanceView,
    operation_id="getSeasonalRelevance",
)
def get_relevance(session_id: UUID, deps: Deps) -> s.RelevanceView:
    return service.get_relevance(deps, session_id)


@router.get(
    "/sessions/{session_id}/unit-plan",
    response_model=s.UnitPlan,
    operation_id="getSeasonalUnitPlan",
)
def get_unit_plan(session_id: UUID, deps: Deps) -> s.UnitPlan:
    return service.get_unit_plan(deps, session_id)


@router.post(
    "/sessions/{session_id}/drafting/start",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="startSeasonalDrafting",
)
def start_drafting(
    session_id: UUID,
    deps: Deps,
    command: s.StartDraftCommand = Body(...),
) -> s.AcceptedOperation:
    return review_flow.start_drafting(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/units/{unit_id}",
    response_model=s.UnitDetail,
    operation_id="getSeasonalUnitDetail",
)
def get_unit_detail(
    session_id: UUID,
    unit_id: UUID,
    deps: Deps,
) -> s.UnitDetail:
    return service.get_unit_detail(deps, session_id, unit_id)


@router.put(
    "/sessions/{session_id}/units/{unit_id}/draft",
    response_model=s.SavedDraft,
    operation_id="saveSeasonalUnitDraft",
)
def save_unit_draft(
    session_id: UUID,
    unit_id: UUID,
    deps: Deps,
    command: s.SaveDraftCommand = Body(...),
) -> s.SavedDraft:
    return revisions.save_draft(deps, session_id, unit_id, command)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/confirm",
    response_model=s.ConfirmedUnit,
    operation_id="confirmSeasonalUnit",
)
def confirm_unit(
    session_id: UUID,
    unit_id: UUID,
    deps: Deps,
    command: s.ConfirmUnitCommand = Body(...),
) -> s.ConfirmedUnit:
    return review_flow.submit_confirm_unit(deps, session_id, unit_id, command)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/rewrite",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="rewriteSeasonalUnit",
)
def rewrite_unit(
    session_id: UUID,
    unit_id: UUID,
    deps: Deps,
    command: s.RewriteUnitCommand = Body(...),
) -> s.AcceptedOperation:
    return review_flow.submit_rewrite_unit(deps, session_id, unit_id, command)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/reopen",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="reopenSeasonalUnit",
)
def reopen_unit(
    session_id: UUID,
    unit_id: UUID,
    deps: Deps,
    command: s.ReopenUnitCommand = Body(...),
) -> s.AcceptedOperation:
    return review_flow.submit_reopen_unit(deps, session_id, unit_id, command)


@router.get(
    "/sessions/{session_id}/operations",
    response_model=s.SessionOperations,
    operation_id="listSeasonalOperations",
)
def list_operations(session_id: UUID, deps: Deps) -> s.SessionOperations:
    return service.list_operations(deps, session_id)


@router.get(
    "/sessions/{session_id}/operations/{operation_id}",
    response_model=s.PublicOperation,
    operation_id="getSeasonalOperation",
)
def get_operation(
    session_id: UUID,
    operation_id: UUID,
    deps: Deps,
) -> s.PublicOperation:
    return service.get_operation(deps, session_id, operation_id)


@router.post(
    "/sessions/{session_id}/operations/{operation_id}/retry",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="retrySeasonalOperation",
)
def retry_operation(
    session_id: UUID,
    operation_id: UUID,
    deps: Deps,
    command: s.RetryOperationCommand = Body(...),
) -> s.AcceptedOperation:
    return preparation_service.retry_operation(deps, session_id, operation_id, command)


@router.get(
    "/sessions/{session_id}/artifacts/{artifact_id}",
    operation_id="downloadSeasonalArtifact",
)
def download_artifact(
    session_id: UUID,
    artifact_id: str,
    deps: Deps,
) -> Response:
    data, mime_type, filename = service.read_authorized_artifact(deps, session_id, artifact_id)
    headers: dict[str, str] = {"Cache-Control": "private, max-age=3600, immutable"}
    if filename:
        safe_name = filename.replace('"', "")
        disp = "inline" if mime_type.startswith("image/") else "attachment"
        headers["Content-Disposition"] = f'{disp}; filename="{safe_name}"'
    return Response(content=data, media_type=mime_type, headers=headers)


@router.post(
    "/sessions/{session_id}/reports/assemble",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="assembleSeasonalReport",
)
def assemble_report(
    session_id: UUID,
    deps: Deps,
    command: s.AssembleReportCommand = Body(...),
) -> s.AcceptedOperation:
    return report_service.enqueue_assemble(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/reports",
    response_model=s.ReportStatus,
    operation_id="getSeasonalReportStatus",
)
def get_reports(session_id: UUID, deps: Deps) -> s.ReportStatus:
    return report_service.get_report_status(deps, session_id)


@router.get(
    "/sessions/{session_id}/reports/{snapshot_id}",
    response_model=s.ReportPreview,
    operation_id="getSeasonalReportPreview",
)
def get_report_preview(
    session_id: UUID,
    snapshot_id: UUID,
    deps: Deps,
) -> s.ReportPreview:
    return report_service.get_report_preview(deps, session_id, snapshot_id)


@router.post(
    "/sessions/{session_id}/exports",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="createSeasonalExport",
)
def create_export(
    session_id: UUID,
    deps: Deps,
    command: s.CreateExportCommand = Body(...),
) -> s.AcceptedOperation:
    return report_service.enqueue_export(deps, session_id, command)


@router.get(
    "/sessions/{session_id}/exports/{export_id}/download",
    operation_id="downloadSeasonalExport",
)
def download_export(
    session_id: UUID,
    export_id: UUID,
    deps: Deps,
) -> Response:
    data, mime_type, filename = report_service.read_export_download(deps, session_id, export_id)
    safe_name = filename.replace('"', "")
    return Response(
        content=data,
        media_type=mime_type,
        headers={
            "Content-Disposition": f'attachment; filename="{safe_name}"',
            "Cache-Control": "private, no-store",
        },
    )


def create_seasonal_outlook_app(
    dependencies: SeasonalRuntime,
    config: SeasonalHttpConfig,
    *,
    lifespan: HttpLifespan | None = None,
) -> FastAPI:
    app = FastAPI(
        title=TITLE,
        version=VERSION,
        description=DESCRIPTION,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.so = SeasonalHttpState(dependencies=dependencies)
    app.state.runtime_mode = config.runtime_mode
    app.include_router(router)

    @app.exception_handler(ContractError)
    async def handle_contract_error(_request: Request, error: ContractError) -> JSONResponse:
        return JSONResponse(
            status_code=error.status,
            content=s.ErrorResponse(error=error.error).model_dump(mode="json"),
        )

    @app.exception_handler(StorageConflict)
    async def handle_storage_conflict(_request: Request, error: StorageConflict) -> JSONResponse:
        return JSONResponse(
            status_code=409,
            content=s.ErrorResponse(
                error=s.ApiError(
                    code=error.code,
                    message=f"Concurrent state conflict ({error.code}); refresh and retry.",
                )
            ).model_dump(mode="json"),
        )

    @app.exception_handler(StorageError)
    async def handle_storage_error(_request: Request, _error: StorageError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content=s.ErrorResponse(
                error=s.ApiError(
                    code="storage_unavailable",
                    message="Seasonal Outlook storage is temporarily unavailable.",
                    retryable=True,
                )
            ).model_dump(mode="json"),
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        _request: Request, error: RequestValidationError
    ) -> JSONResponse:
        issues = tuple(
            s.Issue(
                code=item["type"],
                message=item.get("msg", "Invalid value or document structure"),
                field=".".join(str(p) for p in item["loc"]),
                severity="error",
            )
            for item in error.errors()
        )
        result = s.ErrorResponse(
            error=s.ApiError(
                code="validation_error",
                message="Request does not match the versioned Seasonal Outlook contract",
                issues=issues,
            )
        )
        return JSONResponse(status_code=422, content=result.model_dump(mode="json"))

    if config.frontend_origin is not None:
        configure_cors(app, config.frontend_origin)

    production_routes = tuple(app.routes)

    def complete_openapi() -> dict:
        if app.openapi_schema is None:
            app.openapi_schema = get_openapi(
                title=app.title,
                version=app.version,
                description=app.description,
                routes=production_routes,
            )
        return app.openapi_schema

    app.openapi = complete_openapi
    install_documentation(app)
    return app


def canonical_openapi(service_app: FastAPI, *, prefix: str = "/api/v1") -> dict:
    schema = deepcopy(service_app.openapi())
    schema["paths"] = {
        prefix + path: value for path, value in schema["paths"].items()
    }
    return schema


def mount_seasonal_outlook(
    host: FastAPI,
    service_app: FastAPI,
    *,
    path: str = "/api/v1",
) -> None:
    if not path.startswith("/") or path == "/" or path.endswith("/") or "{" in path:
        raise ValueError(
            "Seasonal Outlook mount requires a non-root literal path without a trailing slash"
        )
    candidates = [
        path,
        *(
            path + child.path
            for child in iter_route_contexts(service_app.routes)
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
                "Seasonal Outlook mount overlaps an existing host route: " + other
            )
    parent_lifespan = host.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with parent_lifespan(app) as state, service_app.router.lifespan_context(service_app):
            yield state

    host.mount(path, service_app, name="seasonal_outlook")
    host.router.lifespan_context = lifespan
