"""Rich-text revisions: manual `PUT /draft`, isolated AI `rewrite` (`REWRITE_POLICY`), `confirm`, and `reopen`."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, create_model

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
    resolve_paragraph_season_ids,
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
from app.services.seasonal_outlook.reviewer_warnings import (
    detect_seasonal_reviewer_warnings,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science import report_contract as rc
from app.services.seasonal_outlook.science.files import model_case
from app.services.seasonal_outlook.science.schemas import Record as ScienceRecord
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
    paragraph_season_ids: tuple[s.ParagraphSeasonBinding, ...] = (),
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
        paragraph_season_ids=paragraph_season_ids,
    )


def _rewrite_answer_model(calendar: Sequence[dict[str, Any]]) -> type[BaseModel]:
    eligible_sids = tuple(
        str(entry["season_id"])
        for entry in calendar
        if entry.get("season_id") and entry.get("mode") != "excluded"
    )
    if not eligible_sids:
        raise SeasonalModelError("ineligible_season", "No eligible seasonal cycle for rewrite.")
    scope_model = create_model(
        "RewriteParagraphScope",
        __base__=ScienceRecord,
        paragraph_index=(int, Field(ge=0)),
        season_ids=(list[Literal[eligible_sids]], Field(min_length=1)),
    )
    return create_model(
        "SeasonalRewriteAnswer",
        __base__=ScienceRecord,
        document=(CanonicalDocument, ...),
        paragraph_season_ids=(list[scope_model], Field(min_length=1)),
    )


def _session_has_analyst_notes(
    deps: SeasonalRuntime,
    session: s.ReportSession,
    *,
    tx: Any | None = None,
) -> bool:
    if str(session.notes or "").strip():
        return True
    raw_prep = (
        tx.get("preparation", session.session_id)
        if tx is not None
        else deps.repository.read("preparation", session.session_id)
    )
    if raw_prep is None:
        return False
    prep = s.AnalyticalPreparation.model_validate(raw_prep)
    return rc.has_analyst_notes(
        session_notes=session.notes,
        staged_maps=prep.staged_maps,
        pack=prep.pack,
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
    allow_uncited_snapshot = _session_has_analyst_notes(deps, sess_snapshot)
    raw_unit_snap = deps.repository.read("units", unit_id)
    prev_rev_snap: s.TextRevision | None = None
    if raw_unit_snap is not None and raw_unit_snap.get("working_revision_id"):
        raw_prev = deps.repository.read("revisions", raw_unit_snap["working_revision_id"])
        if raw_prev is not None:
            prev_rev_snap = s.TextRevision.model_validate(raw_prev)

    normalized_doc = normalize(command.document)
    snapshot_bindings = resolve_paragraph_season_ids(
        normalized_doc,
        explicit_bindings=command.paragraph_season_ids,
        previous_document=prev_rev_snap.document if prev_rev_snap else None,
        previous_bindings=prev_rev_snap.paragraph_season_ids if prev_rev_snap else (),
    )
    try:
        validate_seasonal_document(
            normalized_doc,
            manifest,
            calendar=sess_snapshot.calendar,
            paragraph_season_ids=snapshot_bindings,
            allow_uncited_body_paragraphs=allow_uncited_snapshot,
            require_complete_paragraph_bindings=(command.paragraph_season_ids is not None),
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

        prev_rev = (
            verified_revision(tx, deps, unit.working_revision_id)
            if unit.working_revision_id
            else None
        )
        effective_bindings = resolve_paragraph_season_ids(
            normalized_doc,
            explicit_bindings=command.paragraph_season_ids,
            previous_document=prev_rev.document if prev_rev else None,
            previous_bindings=prev_rev.paragraph_season_ids if prev_rev else (),
        )
        allow_uncited = _session_has_analyst_notes(deps, session, tx=tx)
        try:
            validate_seasonal_document(
                normalized_doc,
                manifest,
                calendar=session.calendar,
                paragraph_season_ids=effective_bindings,
                allow_uncited_body_paragraphs=allow_uncited,
                require_complete_paragraph_bindings=(command.paragraph_season_ids is not None),
            )
        except ValueError as exc:
            unprocessable("invalid_report_document", str(exc), field="document")

        text_rev = build_text_revision(
            unit,
            normalized_doc,
            "human_edit",
            created_at=deps.clock(),
            document_artifact=doc_ref,
            comment=command.comment or None,
            paragraph_season_ids=effective_bindings,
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
        raw_prep = tx.get("preparation", session_id)
        prep_model = (
            s.AnalyticalPreparation.model_validate(raw_prep)
            if raw_prep is not None
            else None
        )
        fig_notes = [
            m.note for m in (prep_model.staged_maps if prep_model is not None else ()) if m.note
        ]
        if prep_model is not None and isinstance(prep_model.pack, dict):
            fig_notes.extend(
                str(f.get("metadata_note") or "")
                for f in prep_model.pack.get("figures", [])
                if isinstance(f, dict) and f.get("metadata_note")
            )
        warnings = detect_seasonal_reviewer_warnings(
            normalized_doc,
            manifest=manifest,
            region_id=session.region_id,
            calendar=session.calendar,
            session_notes=session.notes,
            figure_notes=fig_notes,
        )
        return record(
            s.SavedDraft(
                session_revision=updated_sess["revision"],
                unit_revision=updated_unit["revision"],
                working_revision=text_rev,
                reviewer_warnings=warnings,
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
        raw_receipt = read_json_artifact(deps.artifacts, existing_receipt["artifact"])
        if isinstance(raw_receipt, dict) and "document" in raw_receipt and "paragraph_season_ids" in raw_receipt:
            return normalize(CanonicalDocument.model_validate(raw_receipt["document"]))
        return normalize(CanonicalDocument.model_validate(raw_receipt))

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
    # current CanonicalDocument + paragraph_season_ids, and the prose rewrite instruction.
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
        "current_paragraph_season_ids": [record(b) for b in base_rev.paragraph_season_ids],
        "analyst_instruction": instruction,
    }
    if "analyst_comments" in payload or "evidence_v1" in payload or "images" in payload:
        raise SeasonalModelError(
            "stage_isolation_violation",
            "Rewrite stage attempted to access isolated vision artifacts.",
        )

    calendar = state["pack"].get("calendar", ())
    allow_uncited = rc.pack_has_analyst_notes(state.get("pack"))
    answer_model = _rewrite_answer_model(calendar)
    response_schema = answer_model.model_json_schema()

    def _validate_candidate(
        resp: dict[str, Any],
    ) -> tuple[CanonicalDocument, tuple[s.ParagraphSeasonBinding, ...]]:
        raw_obj = engine.parse_reply(resp)
        validated = answer_model.model_validate(raw_obj)
        candidate = normalize(validated.document)
        bindings = tuple(
            s.ParagraphSeasonBinding(
                paragraph_index=int(item.paragraph_index),
                season_ids=tuple(str(sid) for sid in item.season_ids),
            )
            for item in validated.paragraph_season_ids
        )
        validate_seasonal_document(
            candidate,
            manifest,
            calendar=calendar,
            paragraph_season_ids=bindings,
            allow_uncited_body_paragraphs=allow_uncited,
            require_complete_paragraph_bindings=True,
        )
        return candidate, bindings

    rewrite_effective_rules = prompts.effective_rules(state, stage="rewrite")
    try:
        rewritten_doc, rewritten_bindings = execute_stage_with_audit(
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
            audit_metadata={
                "contract_version": "seasonal_rewrite_v2",
                "prompt_version": prompts.REWRITE_PROMPT_VERSION,
                "effective_rules": rewrite_effective_rules,
            },
        )
    except SeasonalModelError as first_err:
        if first_err.code != "llm_response_contract_error":
            raise
        # One bounded `+structural-repair-v1` retry when model returned structurally invalid output.
        rewritten_doc, rewritten_bindings = execute_stage_with_audit(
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
                "contract_version": "seasonal_rewrite_v2",
                "prompt_version": f"{prompts.REWRITE_PROMPT_VERSION}+structural-repair-v1",
                "effective_rules": rewrite_effective_rules,
                "repair_reason": first_err.message,
            },
        )

    candidate_ref = put_json_artifact(
        deps.artifacts,
        {
            "document": record(rewritten_doc),
            "paragraph_season_ids": [record(b) for b in rewritten_bindings],
        },
    )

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
    receipt_ref = ArtifactRef.model_validate(receipt["artifact"])
    raw_payload = read_json_artifact(deps.artifacts, receipt_ref)
    if (
        isinstance(raw_payload, dict)
        and "document" in raw_payload
        and "paragraph_season_ids" in raw_payload
    ):
        rewritten_doc = normalize(CanonicalDocument.model_validate(raw_payload["document"]))
        rewritten_bindings = tuple(
            s.ParagraphSeasonBinding.model_validate(item)
            for item in raw_payload["paragraph_season_ids"]
        )
        doc_ref = put_json_artifact(deps.artifacts, record(rewritten_doc))
        require_complete = True
    else:
        rewritten_doc = normalize(CanonicalDocument.model_validate(raw_payload))
        rewritten_bindings = ()
        doc_ref = receipt_ref
        require_complete = False

    allow_uncited = rc.pack_has_analyst_notes(state.get("pack"))
    validate_seasonal_document(
        rewritten_doc,
        manifest,
        calendar=state["pack"].get("calendar", ()),
        paragraph_season_ids=rewritten_bindings,
        allow_uncited_body_paragraphs=allow_uncited,
        require_complete_paragraph_bindings=require_complete,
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
        paragraph_season_ids=rewritten_bindings,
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
        allow_uncited = _session_has_analyst_notes(deps, sess_model, tx=tx)
        validate_seasonal_document(
            rev.document,
            manifest,
            calendar=sess_model.calendar,
            paragraph_season_ids=rev.paragraph_season_ids,
            allow_uncited_body_paragraphs=allow_uncited,
        )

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
        paragraph_season_ids=source_rev.paragraph_season_ids,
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
