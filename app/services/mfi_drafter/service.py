"""Transport-independent MFI application facade; reads never dispatch work."""

from dataclasses import dataclass
from uuid import UUID

from app.services.mfi_drafter import (
    editor_proof,
    preparation_service,
    report_service,
    source_service,
)
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.context_service import read_public_context
from app.services.mfi_drafter.operations import retry
from app.services.mfi_drafter.preparation import FigureList
from app.services.mfi_drafter.preparation_service import MAX_CSV_BYTES as MAX_CSV_BYTES
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.workspace import RelevanceView, UnitPlan, read_evidence
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record
from app.shared.types import ArtifactRef


@dataclass(frozen=True)
class Download:
    content: bytes
    mime_type: str
    sha256: str
    filename: str | None = None


def read_record(deps, collection, identity, session_id=None):
    value = deps.repository.read(collection, identity)
    if value is None or (session_id is not None and value.get("session_id") != str(session_id)):
        raise StorageConflict("record_not_found")
    return value


def validate_csv(deps: MfiRuntime, content: bytes, request_id: UUID):
    return preparation_service.validate_input(deps, content, request_id)


def create_session(command: s.CreateSession, deps: MfiRuntime):
    return preparation_service.create_session(deps, command)


def list_sessions(deps: MfiRuntime, cursor: str | None = None, limit: int = 20):
    sessions, next_cursor = deps.repository.list_sessions(cursor, limit)
    for session in sessions:
        deps.artifacts.read_verified(ArtifactRef.model_validate(session["input"]))
        if session.get("evidence_version_id"):
            read_evidence(deps, UUID(session["session_id"]))
    return s.SessionList(
        sessions=tuple(s.ReportSession.model_validate(x) for x in sessions), next_cursor=next_cursor
    )


def get_session(session_id: UUID, deps: MfiRuntime):
    session = s.ReportSession.model_validate(read_record(deps, "sessions", session_id))
    deps.artifacts.read_verified(session.input)
    if session.evidence_version_id:
        read_evidence(deps, session_id)
    return session


def get_preparation(session_id: UUID, deps: MfiRuntime):
    return preparation_service.read_preparation(deps, session_id)


def get_analysis(session_id: UUID, deps: MfiRuntime):
    preparation = preparation_service.read_preparation(deps, session_id)
    if preparation.profile is None:
        raise StorageConflict("analysis_not_complete")
    return preparation_service.read_json(deps.artifacts, preparation.profile)


def list_figures(session_id: UUID, deps: MfiRuntime, cursor: int = 0, limit: int = 20):
    figures = preparation_service.read_preparation(deps, session_id).figures
    return FigureList(
        figures=figures[cursor : cursor + limit],
        next_cursor=cursor + limit if cursor + limit < len(figures) else None,
    )


def get_evidence(session_id: UUID, deps: MfiRuntime):
    return s.to_public_evidence_manifest(read_evidence(deps, session_id))


def get_context(session_id: UUID, deps: MfiRuntime):
    return read_public_context(deps, session_id)


def get_unit_plan(session_id: UUID, deps: MfiRuntime):
    evidence = read_evidence(deps, session_id)
    return UnitPlan(
        evidence_version_id=evidence.evidence_version_id,
        units=tuple(
            s.ReviewUnit.model_validate(read_record(deps, "units", u.unit_id, session_id))
            for u in evidence.unit_plan
        ),
    )


def get_relevance(
    session_id: UUID,
    deps: MfiRuntime,
    dimension_id: str | None = None,
    market_key: str | None = None,
    unit_id: UUID | None = None,
):
    evidence = read_evidence(deps, session_id)
    units = {
        u.unit_id
        for u in evidence.unit_plan
        if (dimension_id is None or u.dimension_id == dimension_id)
        and (market_key is None or u.market_key == market_key)
        and (unit_id is None or u.unit_id == unit_id)
    }
    return RelevanceView(
        evidence_version_id=evidence.evidence_version_id,
        mappings=tuple(
            s.PublicRelevanceMapping(
                unit_id=m.unit_id,
                source_ids=m.source_ids,
                figure_ids=m.figure_ids,
                artifact_ids=m.artifact_ids,
            )
            for m in evidence.relevance
            if m.unit_id in units
        ),
    )


def get_unit(session_id: UUID, unit_id: UUID, deps: MfiRuntime):
    from app.services.mfi_drafter.drafting import read_unit

    return read_unit(deps, session_id, unit_id)


def save_draft(session_id: UUID, unit_id: UUID, command: s.SaveDraft, deps: MfiRuntime):
    from app.services.mfi_drafter.reviewer_warnings import detect_mfi_reviewer_warnings
    from app.services.mfi_drafter.revisions import commit_editor

    outcome = commit_editor(deps.repository, session_id, unit_id, command, deps=deps)
    unit_row = deps.repository.read("units", unit_id) or {}
    working_doc = s.TextRevision.model_validate(outcome["working_revision"]).document
    warnings = detect_mfi_reviewer_warnings(
        working_doc,
        unit_kind=str(unit_row.get("kind") or ""),
        unit_title=str(unit_row.get("title") or ""),
    )
    return {
        **outcome,
        "reviewer_warnings": [record(w) for w in warnings],
    }


def confirm(session_id: UUID, unit_id: UUID, command: s.ConfirmUnit, deps: MfiRuntime):
    from app.services.mfi_drafter.revisions import commit_editor

    return commit_editor(deps.repository, session_id, unit_id, command, confirm=True, deps=deps)


def rewrite(session_id: UUID, unit_id: UUID, command: s.RewriteUnit, deps: MfiRuntime):
    from app.services.mfi_drafter.review_flow import act

    return act(deps, session_id, unit_id, command, "rewrite")


def reopen(session_id: UUID, unit_id: UUID, command: s.ReopenUnit, deps: MfiRuntime):
    from app.services.mfi_drafter.review_flow import act

    return act(deps, session_id, unit_id, command, "reopen")


def continue_full_review(session_id: UUID, command: s.Command, deps: MfiRuntime):
    from app.services.mfi_drafter.review_flow import continue_full

    return continue_full(deps, session_id, command)


def source_decision(session_id: UUID, command: s.SourceDecision, deps: MfiRuntime):
    return source_service.decide(deps, session_id, command)


def continue_preparation(session_id: UUID, command: s.Command, deps: MfiRuntime):
    return source_service.continue_preparation(deps, session_id, command)


def get_sources(session_id: UUID, deps: MfiRuntime):
    return source_service.read_public_sources(deps, session_id)


def get_operation(session_id: UUID, operation_id: UUID, deps: MfiRuntime):
    operation = s.Operation.model_validate(
        read_record(deps, "operations", operation_id, session_id)
    )
    for artifact in operation.output_artifacts:
        deps.artifacts.read_verified(artifact)
    return s.to_public_operation(operation)


def retry_operation(
    session_id: UUID, operation_id: UUID, command: s.RetryOperation, deps: MfiRuntime
):
    result = retry(deps.repository, session_id, operation_id, command, artifacts=deps.artifacts)
    op = read_record(deps, "operations", result["operation_id"], session_id)
    if op["kind"] in {"assemble", "export"}:
        report_service.verify_accepted(deps, result["operation_id"])
    deps.executor.submit(session_id, UUID(str(result["operation_id"])))
    return result


def export_report(session_id: UUID, command: s.ExportRequest, deps: MfiRuntime):
    return report_service.export(deps, session_id, command)


def assemble_report(session_id: UUID, command: s.Command, deps: MfiRuntime):
    return report_service.assemble(deps, session_id, command)


def get_reports(session_id: UUID, deps: MfiRuntime, cursor: str = "", limit: int = 20):
    return report_service.status(deps, session_id, cursor, limit)


def get_report_preview(session_id: UUID, snapshot_id: UUID, deps: MfiRuntime):
    return report_service.preview(deps, session_id, snapshot_id)


def download_report(session_id: UUID, export_id: UUID, deps: MfiRuntime):
    value = s.ReportExport.model_validate(
        read_record(deps, "report_exports", export_id, session_id)
    )
    read_record(deps, "report_snapshots", value.snapshot_id, session_id)
    return Download(
        deps.artifacts.read_verified(value.artifact),
        report_service.DOCX_MIME,
        value.artifact.sha256,
        value.filename,
    )


def allowed_session_artifact_ids(deps: MfiRuntime, session_id: UUID) -> set[str]:
    session = read_record(deps, "sessions", session_id)
    allowed: set[str] = set()
    preparation = deps.repository.read("preparation", session_id)
    if preparation:
        for table in preparation.get("numerical_tables", ()):
            art = table.get("artifact")
            if isinstance(art, dict) and art.get("artifact_id"):
                allowed.add(str(art["artifact_id"]))
        for figure in preparation.get("figures", ()):
            if figure.get("status") == "ready":
                for key in ("image", "input_data"):
                    art = figure.get(key)
                    if isinstance(art, dict) and art.get("artifact_id"):
                        allowed.add(str(art["artifact_id"]))
    evidence_id = session.get("evidence_version_id")
    if evidence_id:
        evidence = deps.repository.read("evidence", evidence_id)
        if evidence and evidence.get("session_id") == str(session_id):
            for art in evidence.get("numerical_tables", ()):
                if isinstance(art, dict) and art.get("artifact_id"):
                    allowed.add(str(art["artifact_id"]))
            for figure in evidence.get("figures", ()):
                if figure.get("status") == "ready":
                    for key in ("image", "input_data"):
                        art = figure.get(key)
                        if isinstance(art, dict) and art.get("artifact_id"):
                            allowed.add(str(art["artifact_id"]))
    with deps.repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
        for export_rec in report_service.scan_all(tx, "report_exports", session_id, "export_id"):
            art = export_rec.get("artifact")
            if isinstance(art, dict) and art.get("artifact_id"):
                allowed.add(str(art["artifact_id"]))
    return allowed


def get_artifact(session_id: UUID, artifact_id: UUID, deps: MfiRuntime):
    if str(artifact_id) not in allowed_session_artifact_ids(deps, session_id):
        raise StorageConflict("record_not_found")
    value = read_record(deps, "artifacts", f"{session_id}:{artifact_id}", session_id)
    ref = ArtifactRef.model_validate(value["artifact"])
    return Download(deps.artifacts.read_verified(ref), ref.mime_type, ref.sha256)


def proof_round_trip(command: s.ProofRequest):
    return editor_proof.round_trip(command)


def proof_docx(command: s.ProofRequest):
    return editor_proof.docx(command)


def start_drafting(session_id: UUID, command: s.StartDraft, deps: MfiRuntime):
    from app.services.mfi_drafter.drafting import start

    return start(deps, session_id, command)


def list_operations(session_id: UUID, deps: MfiRuntime, cursor: str = "", limit: int = 100):
    read_record(deps, "sessions", session_id)
    with deps.repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
        page = tx.scan("operations", session_id=session_id, after=cursor, limit=limit)
    return s.SessionOperations(
        operations=tuple(s.to_public_operation(s.Operation.model_validate(v)) for v in page),
        next_cursor=page[-1]["operation_id"] if len(page) == limit else None,
    )
