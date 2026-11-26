"""Versioned HTTP contracts. Future routes return explicit structured 501 responses."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, File, Form, Query, Request, Response, UploadFile

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter import service
from app.services.mfi_drafter.analytical_schemas import MFIAssessmentProfile
from app.services.mfi_drafter.context_schemas import ContextStatus
from app.services.mfi_drafter.preparation import AnalyticalPreparation, FigureList
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.source_schemas import ArticleDetail, ArticleList, SourceState
from app.services.mfi_drafter.workspace import RelevanceView, UnitPlan

ERRORS = {status: {"model": s.ErrorResponse} for status in (404, 409, 413, 422, 501, 503)}
router = APIRouter(prefix="/mfi", tags=["MFI"], responses=ERRORS)
proof = APIRouter(prefix="/proof", tags=["Stateless editor proof"], responses=ERRORS)
FUTURE = {"x-implementation-status": "not_implemented", "x-round": "future"}
IMPLEMENTED = {"x-implementation-status": "implemented", "x-round": "2"}
ROUND4 = {"x-implementation-status": "implemented", "x-round": "4"}
ROUND3 = {"x-implementation-status": "implemented", "x-round": "3"}
ROUND5 = {"x-implementation-status": "implemented", "x-round": "5"}
ROUND6 = {"x-implementation-status": "implemented", "x-round": "6"}


def dependencies(request: Request):
    return request.app.state.mfi.dependencies


Deps = Annotated[MfiRuntime, Depends(dependencies)]


@router.post(
    "/validate-csv",
    response_model=s.ValidationPreview,
    operation_id="validateCsv",
    openapi_extra=IMPLEMENTED,
)
def validate_csv(
    deps: Deps,
    file: Annotated[
        UploadFile, File(description="Processed MFI CSV. Analytical validation is P04.")
    ],
    request_id: Annotated[
        UUID, Form(description="Idempotency identity for retaining this input validation")
    ],
):
    content = file.file.read(service.MAX_CSV_BYTES + 1)
    return service.validate_csv(deps, content, request_id)


@router.post(
    "/sessions",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="createSession",
    openapi_extra=IMPLEMENTED,
)
def create_session(command: s.CreateSession, deps: Deps):
    return service.create_session(command, deps)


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
    return service.get_session(session_id, deps)


@router.get(
    "/sessions/{session_id}/preparation",
    response_model=AnalyticalPreparation,
    operation_id="getPreparation",
    openapi_extra=IMPLEMENTED,
)
def get_preparation(session_id: UUID, deps: Deps):
    return service.get_preparation(session_id, deps)


@router.get(
    "/sessions/{session_id}/analysis",
    response_model=MFIAssessmentProfile,
    operation_id="getAnalysis",
    openapi_extra=IMPLEMENTED,
)
def get_analysis(session_id: UUID, deps: Deps):
    return service.get_analysis(session_id, deps)


@router.get(
    "/sessions/{session_id}/figures",
    response_model=FigureList,
    operation_id="listFigures",
    openapi_extra=IMPLEMENTED,
)
def list_figures(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.list_figures(session_id, deps, cursor, limit)


@router.get(
    "/sessions/{session_id}/evidence",
    response_model=s.EvidenceManifest,
    operation_id="getEvidence",
    openapi_extra=ROUND3,
)
def get_evidence(session_id: UUID, deps: Deps):
    return service.get_evidence(session_id, deps)


@router.get(
    "/sessions/{session_id}/context",
    response_model=ContextStatus,
    operation_id="getContext",
    openapi_extra=ROUND3,
)
def get_context(session_id: UUID, deps: Deps):
    return service.get_context(session_id, deps)


@router.get(
    "/sessions/{session_id}/unit-plan",
    response_model=UnitPlan,
    operation_id="getUnitPlan",
    openapi_extra=ROUND3,
)
def get_unit_plan(session_id: UUID, deps: Deps):
    return service.get_unit_plan(session_id, deps)


@router.get(
    "/sessions/{session_id}/evidence/relevance",
    response_model=RelevanceView,
    operation_id="getRelevance",
    openapi_extra=ROUND3,
)
def get_relevance(
    session_id: UUID,
    deps: Deps,
    dimension_id: Annotated[str | None, Query(max_length=256)] = None,
    market_key: Annotated[str | None, Query(max_length=256)] = None,
    unit_id: UUID | None = None,
):
    return service.get_relevance(session_id, deps, dimension_id, market_key, unit_id)


@router.get(
    "/sessions/{session_id}/units/{unit_id}",
    response_model=s.UnitDetail,
    operation_id="getUnit",
    openapi_extra=ROUND4,
)
def get_unit(session_id: UUID, unit_id: UUID, deps: Deps):
    return service.get_unit(session_id, unit_id, deps)


@router.put(
    "/sessions/{session_id}/units/{unit_id}/draft",
    response_model=s.SavedDraft,
    operation_id="saveDraft",
    openapi_extra=ROUND4,
)
def save_draft(session_id: UUID, unit_id: UUID, command: s.SaveDraft, deps: Deps):
    return service.save_draft(session_id, unit_id, command, deps)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/confirm",
    response_model=s.ConfirmedUnit,
    operation_id="confirmUnit",
    openapi_extra=ROUND4,
)
def confirm(session_id: UUID, unit_id: UUID, command: s.ConfirmUnit, deps: Deps):
    return service.confirm(session_id, unit_id, command, deps)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/rewrite",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="rewriteUnit",
    openapi_extra=ROUND5,
)
def rewrite(session_id: UUID, unit_id: UUID, command: s.RewriteUnit, deps: Deps):
    return service.rewrite(session_id, unit_id, command, deps)


@router.post(
    "/sessions/{session_id}/units/{unit_id}/reopen",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="reopenUnit",
    openapi_extra=ROUND5,
)
def reopen(session_id: UUID, unit_id: UUID, command: s.ReopenUnit, deps: Deps):
    return service.reopen(session_id, unit_id, command, deps)


@router.post(
    "/sessions/{session_id}/drafting/continue",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="continueFullReview",
    openapi_extra=ROUND5,
)
def continue_full_review(session_id: UUID, command: s.Command, deps: Deps):
    return service.continue_full_review(session_id, command, deps)


@router.post(
    "/sessions/{session_id}/context-decision",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="sourceDecision",
    openapi_extra=ROUND3,
)
def source_decision(session_id: UUID, command: s.SourceDecision, deps: Deps):
    return service.source_decision(session_id, command, deps)


@router.post(
    "/sessions/{session_id}/preparation/continue",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="continuePreparation",
    openapi_extra=ROUND3,
)
def continue_preparation(session_id: UUID, command: s.Command, deps: Deps):
    return service.continue_preparation(session_id, command, deps)


@router.get(
    "/sessions/{session_id}/sources",
    response_model=SourceState,
    operation_id="getSources",
    openapi_extra=ROUND3,
)
def get_sources(session_id: UUID, deps: Deps):
    return service.get_sources(session_id, deps)


@router.get(
    "/sessions/{session_id}/articles",
    response_model=ArticleList,
    operation_id="listArticles",
    openapi_extra=ROUND3,
)
def list_articles(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.list_articles(session_id, deps, cursor, limit)


@router.get(
    "/sessions/{session_id}/articles/{source_id}",
    response_model=ArticleDetail,
    operation_id="getArticle",
    openapi_extra=ROUND3,
)
def get_article(session_id: UUID, source_id: UUID, deps: Deps):
    return service.get_article(session_id, source_id, deps)


@router.get(
    "/sessions/{session_id}/operations/{operation_id}",
    response_model=s.Operation,
    operation_id="getOperation",
    openapi_extra=IMPLEMENTED,
)
def get_operation(session_id: UUID, operation_id: UUID, deps: Deps):
    return service.get_operation(session_id, operation_id, deps)


@router.post(
    "/sessions/{session_id}/operations/{operation_id}/retry",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="retryOperation",
    openapi_extra=IMPLEMENTED,
)
def retry_operation(session_id: UUID, operation_id: UUID, command: s.RetryOperation, deps: Deps):
    return service.retry_operation(session_id, operation_id, command, deps)


@router.post(
    "/sessions/{session_id}/exports",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="exportReport",
    openapi_extra=ROUND6,
)
def export_report(session_id: UUID, command: s.ExportRequest, deps: Deps):
    return service.export_report(session_id, command, deps)


@router.post(
    "/sessions/{session_id}/reports/assemble",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="assembleReport",
    openapi_extra=ROUND6,
)
def assemble_report(session_id: UUID, command: s.Command, deps: Deps):
    return service.assemble_report(session_id, command, deps)


@router.get(
    "/sessions/{session_id}/reports",
    response_model=s.ReportStatus,
    operation_id="getReports",
    openapi_extra=ROUND6,
)
def get_reports(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[str, Query(max_length=36)] = "",
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return service.get_reports(session_id, deps, cursor, limit)


@router.get(
    "/sessions/{session_id}/reports/{snapshot_id}",
    response_model=s.ReportPreview,
    operation_id="getReportPreview",
    openapi_extra=ROUND6,
)
def get_report_preview(session_id: UUID, snapshot_id: UUID, deps: Deps):
    return service.get_report_preview(session_id, snapshot_id, deps)


@router.get(
    "/sessions/{session_id}/exports/{export_id}/download",
    operation_id="downloadReport",
    openapi_extra=ROUND6,
)
def download_report(session_id: UUID, export_id: UUID, deps: Deps):
    value = service.download_report(session_id, export_id, deps)
    return Response(
        value.content,
        media_type=value.mime_type,
        headers={
            "Content-Disposition": f'attachment; filename="{value.filename}"',
            "X-Content-SHA256": value.sha256,
            "X-Content-Type-Options": "nosniff",
        },
    )


@router.get(
    "/sessions/{session_id}/artifacts/{artifact_id}",
    operation_id="getArtifact",
    openapi_extra=IMPLEMENTED,
    responses={
        200: {
            "description": "Verified artifact bytes",
            "content": {
                "application/octet-stream": {"schema": {"type": "string", "format": "binary"}}
            },
        }
    },
)
def get_artifact(session_id: UUID, artifact_id: UUID, deps: Deps):
    value = service.get_artifact(session_id, artifact_id, deps)
    return Response(
        value.content,
        media_type=value.mime_type,
        headers={
            "X-Content-SHA256": value.sha256,
            "X-Content-Type-Options": "nosniff",
        },
    )


@proof.post("/round-trip", response_model=s.ProofResult, operation_id="proofRoundTrip")
def proof_round_trip(command: s.ProofRequest):
    return service.proof_round_trip(command)


@proof.post(
    "/docx",
    operation_id="proofDocx",
    response_class=Response,
    responses={
        200: {
            "description": "DOCX conversion proof, not a report export",
            "content": {
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document": {
                    "schema": {"type": "string", "format": "binary"}
                }
            },
        }
    },
)
def proof_docx(command: s.ProofRequest):
    return Response(
        service.proof_docx(command),
        media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        headers={"Content-Disposition": 'attachment; filename="mfi-editor-proof.docx"'},
    )


@router.post(
    "/sessions/{session_id}/drafting/start",
    response_model=s.AcceptedOperation,
    status_code=202,
    operation_id="startDrafting",
    openapi_extra=ROUND4,
)
def start_drafting(session_id: UUID, command: s.StartDraft, deps: Deps):
    return service.start_drafting(session_id, command, deps)


@router.get(
    "/sessions/{session_id}/operations",
    response_model=s.SessionOperations,
    operation_id="listOperations",
    openapi_extra=ROUND4,
)
def list_operations(
    session_id: UUID,
    deps: Deps,
    cursor: Annotated[str, Query(max_length=36)] = "",
    limit: Annotated[int, Query(ge=1, le=100)] = 100,
):
    return service.list_operations(session_id, deps, cursor, limit)
