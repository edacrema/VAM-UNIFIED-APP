"""Rich-text revisions: manual `PUT /draft`, isolated AI `rewrite` (`REWRITE_POLICY`), `confirm`, and `reopen`."""

from __future__ import annotations

from typing import Any, Literal
from uuid import UUID, uuid4

from app.services.seasonal_outlook import engine, prompts
from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    put_json_artifact,
    read_json_artifact,
    register_session_artifact,
)
from app.services.seasonal_outlook.contracts import (
    command_hash,
    conflict,
    not_found,
    unprocessable,
    validate_expected,
    validate_seasonal_document,
)
from app.services.seasonal_outlook.drafting import build_isolated_report_state
from app.services.seasonal_outlook.identity import confirmation_uuid, review_uuid
from app.services.seasonal_outlook.model_contracts import DEFAULT_TIMEOUT_SECONDS
from app.services.seasonal_outlook.model_gateway import (
    SeasonalModelError,
    execute_stage_with_audit,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science.files import model_case
from app.shared.documents.rich_text.codec import content_hash, normalize, projections
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def build_text_revision(
    unit: s.ReviewUnit,
    document: CanonicalDocument,
    origin: Literal["initial_model", "rewrite", "human_edit", "reopen"],
    *,
    created_at: Any,
    document_artifact: ArtifactRef,
    comment: str | None = None,
) -> s.TextRevision:
    normalized_doc = normalize(document)
    plain, md = projections(normalized_doc)
    digest = content_hash(normalized_doc)
    return s.TextRevision(
        revision_id=uuid4(),
        unit_id=unit.unit_id,
        session_id=unit.session_id,
        revision_number=len(unit.history_revision_ids) + 1,
        origin=origin,
        created_at=created_at,
        content_sha256=digest,
        plain_text=plain,
        markdown_projection=md,
        document=normalized_doc,
        document_artifact=document_artifact,
        comment=comment,
    )


def verified_revision(
    tx: Any,
    deps: SeasonalRuntime,
    revision_id: UUID | str | None,
) -> s.TextRevision:
    if revision_id is None:
        raise StorageConflict("record_not_found")
    rev = s.TextRevision.model_validate(require(tx, "revisions", revision_id))
    if rev.document_artifact is None:
        raise StorageConflict("draft_artifact_changed")
    stored_doc = read_json_artifact(deps.artifacts, rev.document_artifact)
    if stored_doc != record(rev.document):
        raise StorageConflict("draft_artifact_changed")
    return rev


def save_draft(
    deps: SeasonalRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.SaveDraftCommand,
) -> s.SavedDraft:
    raw_sess = deps.repository.read("sessions", session_id)
    if raw_sess is None:
        not_found("session_not_found", f"Session {session_id} was not found.")
    sess_snapshot = s.ReportSession.model_validate(raw_sess)
    if sess_snapshot.evidence_version_id is None:
        conflict("evidence_not_frozen", "Map evidence is not frozen for this session.", sess_snapshot)

    manifest = s.EvidenceManifest.model_validate(
        deps.repository.read("evidence", sess_snapshot.evidence_version_id)
    )
    normalized_doc = normalize(command.document)
    try:
        validate_seasonal_document(
            normalized_doc,
            manifest,
            calendar=sess_snapshot.calendar,
        )
    except ValueError as exc:
        unprocessable("invalid_report_document", str(exc), field="document")

    doc_ref = put_json_artifact(deps.artifacts, record(normalized_doc))
    fp = command_hash(f"save_draft:{unit_id}", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        raw_unit = tx.get("units", unit_id)
        if raw_unit is None or str(raw_unit.get("session_id")) != str(session_id):
            not_found("unit_not_found", f"Unit {unit_id} was not found.")
        unit = s.ReviewUnit.model_validate(raw_unit)
        validate_expected(command, session, unit)

        if (
            session.active_operation_id is not None
            or session.status != s.SessionStatus.REVIEW
            or session.active_unit_id != unit_id
            or unit.status != s.UnitStatus.REVIEW
        ):
            conflict(
                "unit_not_editable",
                "Section is not currently open for human review editing.",
                session,
                unit,
            )

        review = require(tx, "reviews", unit_id)
        if review.get("status") != "pending" or (
            command.expected_review_id is not None
            and str(command.expected_review_id) != str(review.get("review_id"))
        ):
            conflict(
                "stale_review",
                "Review token has changed; restore the latest review before saving.",
                session,
                unit,
            )

        text_rev = build_text_revision(
            unit,
            normalized_doc,
            "human_edit",
            created_at=deps.clock(),
            document_artifact=doc_ref,
            comment=command.comment or None,
        )
        register_session_artifact(tx, session_id, doc_ref, kind="text_revision")
        tx.put("revisions", str(text_rev.revision_id), record(text_rev), immutable=True)
        tx.put(
            "revision_artifacts",
            str(text_rev.revision_id),
            {
                "revision_id": str(text_rev.revision_id),
                "session_id": str(session_id),
                "artifact": record(doc_ref),
            },
            immutable=True,
        )
        updated_unit = update(
            tx,
            "units",
            unit_id,
            record(unit),
            working_revision_id=str(text_rev.revision_id),
            working_comment=command.comment,
            history_revision_ids=[
                *map(str, unit.history_revision_ids),
                str(text_rev.revision_id),
            ],
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            updated_at=deps.clock().isoformat(),
        )
        return record(
            s.SavedDraft(
                session_revision=updated_sess["revision"],
                unit_revision=updated_unit["revision"],
                working_revision=text_rev,
            )
        )

    saved, _ = deps.repository.command(
        f"save_draft:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    return s.SavedDraft.model_validate(saved)


def generate_ai_rewrite_candidate(
    deps: SeasonalRuntime,
    context: OperationContext,
    unit_id: str,
) -> CanonicalDocument:
    """Execute isolated post-draft AI rewrite (`REWRITE_POLICY`) and persist stage receipt."""
    receipt_id = f"{context.session_id}:rewrite:{context.operation_id}"
    existing_receipt = deps.repository.read("stage_receipts", receipt_id)
    if existing_receipt is not None:
        raw_doc = read_json_artifact(deps.artifacts, existing_receipt["artifact"])
        return normalize(CanonicalDocument.model_validate(raw_doc))

    state, manifest = build_isolated_report_state(deps, str(context.session_id))
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    timeout_seconds = int(op_rec.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS))
    instruction = str(op_rec.get("rewrite_instruction") or "").strip()
    base_revision_id = op_rec.get("base_revision_id")
    if not instruction:
        raise SeasonalModelError("invalid_rewrite_request", "Missing rewrite instruction.")

    unit_rec = s.ReviewUnit.model_validate(deps.repository.read("units", unit_id))
    target_rev_id = base_revision_id or str(unit_rec.working_revision_id)
    base_rev = s.TextRevision.model_validate(deps.repository.read("revisions", target_rev_id))

    # Strict stage isolation: ONLY calendar/case, confirmed signals, allowed UUID citations,
    # current CanonicalDocument, and the prose rewrite instruction. Never map images or raw map comments.
    allowed_citations_payload = [
        {
            "source_id": str(detail.source_id),
            "label": detail.label,
            "evidence_id": detail.evidence_id,
            "figure_id": detail.figure_id,
            "product_kind": detail.product_kind,
            "variable": detail.variable,
            "metric": detail.metric,
            "units": detail.units,
            "period_as_read": detail.period_as_read,
            "issue_date": detail.issue_date,
            "geography": detail.geography,
            "signal": detail.signal,
            "magnitude_as_read": detail.magnitude_as_read,
            "legend_class": detail.legend_class,
            "confidence": detail.confidence,
            "limitations": list(detail.limitations),
        }
        for detail in manifest.signal_details
    ]
    payload = {
        "case": model_case(state["pack"]),
        "confirmed_evidence": state["evidence"],
        "allowed_citations": allowed_citations_payload,
        "current_document": record(base_rev.document),
        "analyst_instruction": instruction,
    }
    response_schema = CanonicalDocument.model_json_schema()
    calendar = state["pack"].get("calendar", ())

    def _validate_candidate(resp: dict[str, Any]) -> CanonicalDocument:
        raw_obj = engine.parse_reply(resp)
        candidate = normalize(CanonicalDocument.model_validate(raw_obj))
        validate_seasonal_document(candidate, manifest, calendar=calendar)
        return candidate

    try:
        rewritten_doc: CanonicalDocument = execute_stage_with_audit(
            deps,
            context,
            stage="rewrite",
            profile="so_rewrite",
            instructions=prompts.rewrite_prompt(state),
            payload=payload,
            response_schema=response_schema,
            timeout_seconds=timeout_seconds,
            images=None,
            accept_response=_validate_candidate,
            audit_metadata={"prompt_version": "seasonal-rewrite-v1"},
        )
    except SeasonalModelError as first_err:
        if first_err.code != "llm_response_contract_error":
            raise
        # One bounded `+structural-repair-v1` retry when model returned structurally invalid CanonicalDocument/citations.
        rewritten_doc = execute_stage_with_audit(
            deps,
            context,
            stage="rewrite+structural-repair-v1",
            profile="so_rewrite",
            instructions=prompts.rewrite_prompt(state, validation_error=first_err.message),
            payload=payload,
            response_schema=response_schema,
            timeout_seconds=timeout_seconds,
            images=None,
            accept_response=_validate_candidate,
            audit_metadata={
                "prompt_version": "seasonal-rewrite-v1+structural-repair-v1",
                "repair_reason": first_err.message,
            },
        )

    candidate_ref = put_json_artifact(deps.artifacts, record(rewritten_doc))

    def _save_candidate(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
        register_session_artifact(tx, context.session_id, candidate_ref, kind="stage_rewrite")
        tx.put(
            "stage_receipts",
            receipt_id,
            {
                "receipt_id": receipt_id,
                "session_id": str(context.session_id),
                "revision": 0,
                "stage": "rewrite",
                "round_key": str(context.operation_id),
                "artifact": record(candidate_ref),
                "created_at": deps.clock().isoformat(),
            },
        )
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            output_artifacts=[*op.get("output_artifacts", []), record(candidate_ref)],
        )

    context.publish(_save_candidate)
    return rewritten_doc


def validate_and_publish_rewrite_draft(
    deps: SeasonalRuntime,
    context: OperationContext,
    unit_id: str,
) -> s.TextRevision:
    """Validate candidate rewrite `CanonicalDocument` from receipt and open `human_review`."""
    state, manifest = build_isolated_report_state(deps, str(context.session_id))
    receipt_id = f"{context.session_id}:rewrite:{context.operation_id}"
    receipt = deps.repository.read("stage_receipts", receipt_id)
    if receipt is None:
        raise SeasonalModelError("missing_rewrite_receipt", "Rewrite candidate output was not found.")
    doc_ref = ArtifactRef.model_validate(receipt["artifact"])
    raw_doc = read_json_artifact(deps.artifacts, doc_ref)
    rewritten_doc = normalize(CanonicalDocument.model_validate(raw_doc))
    validate_seasonal_document(
        rewritten_doc,
        manifest,
        calendar=state["pack"].get("calendar", ()),
    )

    op_rec = deps.repository.read("operations", context.operation_id) or {}
    instruction = str(op_rec.get("rewrite_instruction") or "").strip() or None
    unit_rec = s.ReviewUnit.model_validate(deps.repository.read("units", unit_id))
    created_at = deps.clock()
    session_uuid = UUID(str(context.session_id))
    unit_uuid = UUID(str(unit_id))
    new_rev = build_text_revision(
        unit_rec,
        rewritten_doc,
        "rewrite",
        created_at=created_at,
        document_artifact=doc_ref,
        comment=instruction,
    )
    next_review_id = review_uuid(session_uuid, unit_uuid, new_rev.revision_id)

    def _publish(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> None:
        if tx.get("operation_results", str(context.operation_id)) is not None:
            return
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        register_session_artifact(tx, session_uuid, doc_ref, kind="text_revision")
        tx.put("revisions", str(new_rev.revision_id), record(new_rev), immutable=True)
        tx.put(
            "revision_artifacts",
            str(new_rev.revision_id),
            {
                "revision_id": str(new_rev.revision_id),
                "session_id": str(session_uuid),
                "artifact": record(doc_ref),
            },
            immutable=True,
        )
        review = require(tx, "reviews", unit_id)
        update(
            tx,
            "reviews",
            unit_id,
            review,
            review_id=str(next_review_id),
            revision_id=str(new_rev.revision_id),
            status="pending",
            pending_action=None,
            pending_operation_id=None,
        )
        update(
            tx,
            "units",
            unit_id,
            record(unit),
            status=s.UnitStatus.REVIEW.value,
            working_revision_id=str(new_rev.revision_id),
            working_comment="",
            history_revision_ids=[
                *map(str, unit.history_revision_ids),
                str(new_rev.revision_id),
            ],
        )
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            status=s.SessionStatus.REVIEW.value,
            active_unit_id=str(unit_uuid),
            available_actions=["save_draft", "rewrite_unit", "confirm_unit"],
            updated_at=created_at.isoformat(),
        )
        tx.put(
            "operation_results",
            str(context.operation_id),
            {
                "operation_id": str(context.operation_id),
                "session_id": str(session_uuid),
                "revision_id": str(new_rev.revision_id),
                "output_artifacts": [record(doc_ref)],
            },
            immutable=True,
        )

    context.publish(_publish)
    return new_rev


def execute_ai_rewrite(
    deps: SeasonalRuntime,
    context: OperationContext,
    unit_id: str,
) -> s.TextRevision:
    generate_ai_rewrite_candidate(deps, context, unit_id)
    return validate_and_publish_rewrite_draft(deps, context, unit_id)


def commit_confirmed_unit(
    deps: SeasonalRuntime,
    context: OperationContext,
    unit_id: str,
) -> s.ConfirmationEvent:
    """Record cryptographic `ConfirmationEvent` and advance unit to `confirmed`."""
    session_uuid = UUID(str(context.session_id))
    unit_uuid = UUID(str(unit_id))
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    request_uuid = UUID(str(op_rec["request_id"]))
    target_rev_id = op_rec.get("confirm_revision_id")
    confirmed_at = deps.clock()

    def _publish(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> s.ConfirmationEvent:
        sess_model = s.ReportSession.model_validate(session)
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        assert sess_model.evidence_version_id is not None
        manifest = s.EvidenceManifest.model_validate(
            require(tx, "evidence", sess_model.evidence_version_id)
        )
        resolved_rev_id = UUID(str(target_rev_id or unit.working_revision_id))
        rev = verified_revision(tx, deps, resolved_rev_id)
        validate_seasonal_document(rev.document, manifest, calendar=sess_model.calendar)

        conf_id = confirmation_uuid(session_uuid, unit_uuid, request_uuid)
        existing_conf = tx.get("confirmations", str(conf_id))
        if existing_conf is not None:
            return s.ConfirmationEvent.model_validate(existing_conf)

        conf_event = s.ConfirmationEvent(
            confirmation_id=conf_id,
            session_id=session_uuid,
            unit_id=unit_uuid,
            revision_id=rev.revision_id,
            request_id=request_uuid,
            session_revision=sess_model.revision,
            evidence_version_id=sess_model.evidence_version_id,
            content_sha256=rev.content_sha256,
            dependencies=unit.dependencies,
            confirmed_at=confirmed_at,
        )
        tx.put("confirmations", str(conf_id), record(conf_event), immutable=True)

        review = require(tx, "reviews", unit_id)
        update(
            tx,
            "reviews",
            unit_id,
            review,
            status="accepted",
            pending_action=None,
            pending_operation_id=None,
            confirmation_id=str(conf_id),
            confirmation_request_id=str(request_uuid),
            revision_id=str(rev.revision_id),
        )
        update(
            tx,
            "units",
            unit_id,
            record(unit),
            status=s.UnitStatus.CONFIRMED.value,
            confirmed_revision_id=str(rev.revision_id),
            working_revision_id=str(rev.revision_id),
            invalidation_reasons=[],
            summary_refresh_required=False,
        )
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            active_unit_id=None,
            updated_at=confirmed_at.isoformat(),
        )
        return conf_event

    return context.publish(_publish)


def reopen_confirmed_unit(
    deps: SeasonalRuntime,
    context: OperationContext,
    unit_id: str,
) -> s.TextRevision:
    """Reopen confirmed `TextRevision` for further human editing and AI rewrite."""
    session_uuid = UUID(str(context.session_id))
    unit_uuid = UUID(str(unit_id))
    if tx_res := deps.repository.read("operation_results", str(context.operation_id)):
        existing_rev_id = tx_res.get("revision_id")
        if existing_rev_id:
            return s.TextRevision.model_validate(
                deps.repository.read("revisions", existing_rev_id)
            )
    review_snapshot = deps.repository.read("reviews", unit_id) or {}
    if (
        review_snapshot.get("pending_action") != "reopen"
        or str(review_snapshot.get("pending_operation_id") or "")
        != str(context.operation_id)
    ):
        raise StorageConflict("stale_review_resume")
    unit_snapshot = s.ReviewUnit.model_validate(deps.repository.read("units", unit_id))
    source_rev_id = unit_snapshot.confirmed_revision_id or unit_snapshot.working_revision_id
    if source_rev_id is None:
        raise SeasonalModelError("missing_confirmed_revision", "Cannot reopen a section without a revision.")
    source_rev = s.TextRevision.model_validate(deps.repository.read("revisions", source_rev_id))
    doc_ref = put_json_artifact(deps.artifacts, record(source_rev.document))
    created_at = deps.clock()

    reopened_rev = build_text_revision(
        unit_snapshot,
        source_rev.document,
        "reopen",
        created_at=created_at,
        document_artifact=doc_ref,
        comment=None,
    )
    next_review_id = review_uuid(session_uuid, unit_uuid, reopened_rev.revision_id)

    def _publish(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> None:
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        register_session_artifact(tx, session_uuid, doc_ref, kind="text_revision")
        tx.put("revisions", str(reopened_rev.revision_id), record(reopened_rev), immutable=True)
        tx.put(
            "revision_artifacts",
            str(reopened_rev.revision_id),
            {
                "revision_id": str(reopened_rev.revision_id),
                "session_id": str(session_uuid),
                "artifact": record(doc_ref),
            },
            immutable=True,
        )
        review = require(tx, "reviews", unit_id)
        update(
            tx,
            "reviews",
            unit_id,
            review,
            review_id=str(next_review_id),
            revision_id=str(reopened_rev.revision_id),
            status="pending",
            pending_action=None,
            pending_operation_id=None,
            confirmation_id=None,
            confirmation_request_id=None,
        )
        update(
            tx,
            "units",
            unit_id,
            record(unit),
            status=s.UnitStatus.REVIEW.value,
            working_revision_id=str(reopened_rev.revision_id),
            working_comment="",
            history_revision_ids=[
                *map(str, unit.history_revision_ids),
                str(reopened_rev.revision_id),
            ],
        )
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            status=s.SessionStatus.REVIEW.value,
            active_unit_id=str(unit_uuid),
            current_report_snapshot_id=None,
            available_actions=["save_draft", "rewrite_unit", "confirm_unit"],
            updated_at=created_at.isoformat(),
        )
        tx.put(
            "operation_results",
            str(context.operation_id),
            {
                "operation_id": str(context.operation_id),
                "session_id": str(session_uuid),
                "revision_id": str(reopened_rev.revision_id),
                "output_artifacts": [record(doc_ref)],
            },
            immutable=True,
        )

    context.publish(_publish)
    return reopened_rev
