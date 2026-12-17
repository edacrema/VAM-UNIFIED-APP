"""Isolated 3-stage scientific report chain (`draft -> report_review -> redraft`) and initial `CanonicalDocument` publication."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    put_json_artifact,
    read_json_artifact,
    register_session_artifact,
)
from app.services.seasonal_outlook.contracts import (
    extract_paragraph_season_bindings,
    report_to_canonical_document,
    validate_seasonal_document,
)
from app.services.seasonal_outlook.identity import review_uuid
from app.services.seasonal_outlook.model_contracts import DEFAULT_TIMEOUT_SECONDS
from app.services.seasonal_outlook.model_gateway import (
    SeasonalModelError,
    execute_stage_with_audit,
)
from app.services.seasonal_outlook.nodes import draft as draft_stage
from app.services.seasonal_outlook.nodes import redraft as redraft_stage
from app.services.seasonal_outlook.nodes import report_review as report_review_stage
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science import report_contract as rc
from app.services.seasonal_outlook.science.profiles import profiles
from app.shared.documents.rich_text.codec import content_hash, normalize, projections
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.records import record, require, update


def build_isolated_report_state(
    deps: SeasonalRuntime,
    session_id: str,
) -> tuple[dict[str, Any], s.EvidenceManifest]:
    """Construct prose-stage state strictly from frozen `EvidenceManifest` (zero images, zero comments)."""
    sess = s.ReportSession.model_validate(deps.repository.read("sessions", session_id))
    if sess.evidence_version_id is None:
        raise SeasonalModelError("evidence_not_frozen", "Map evidence must be confirmed before drafting.")
    manifest = s.EvidenceManifest.model_validate(
        deps.repository.read("evidence", sess.evidence_version_id)
    )
    pack = read_json_artifact(deps.artifacts, manifest.pack_artifact)
    confirmed_bundle = read_json_artifact(deps.artifacts, manifest.confirmed_bundle_artifact)

    state: dict[str, Any] = {
        "pack": pack,
        "evidence": confirmed_bundle,
        **profiles(),
    }
    return state, manifest


def _run_or_reuse_report_stage(
    deps: SeasonalRuntime,
    context: OperationContext,
    *,
    stage: str,
    state: dict[str, Any],
    stage_module: Any,
    state_key: str,
    timeout_seconds: int,
) -> dict[str, Any]:
    receipt_id = f"{context.session_id}:report:{stage}"
    existing = deps.repository.read("stage_receipts", receipt_id)
    if existing is not None:
        cached = read_json_artifact(deps.artifacts, existing["artifact"])

        def _mark_reused(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
            completed = list(op.get("completed_stages", []))
            if stage not in completed:
                completed.append(stage)
                update(tx, "operations", context.operation_id, op, completed_stages=completed)

        context.publish(_mark_reused)
        return {**state, state_key: cached}

    stage_req = stage_module.request(state)
    # Enforce strict prose-stage isolation invariant before any call leaves the process.
    if stage_req.get("images"):
        raise SeasonalModelError("stage_isolation_violation", f"Prose stage {stage} attempted to send images.")
    if "analyst_comments" in stage_req.get("payload", {}):
        raise SeasonalModelError(
            "stage_isolation_violation",
            f"Prose stage {stage} attempted to read raw map analyst_comments.",
        )

    accepted_state = execute_stage_with_audit(
        deps,
        context,
        stage=stage,
        profile="so_report",
        instructions=stage_req["system"],
        payload=stage_req["payload"],
        response_schema=stage_req["schema"],
        timeout_seconds=timeout_seconds,
        images=None,
        accept_response=lambda resp: stage_module.accept(state, resp, str(context.operation_id)),
        audit_metadata={
            "contract_version": stage_req["contract_version"],
            "prompt_version": stage_req["prompt_version"],
            "effective_rules": stage_req["effective_rules"],
        },
    )

    stage_output = accepted_state[state_key]
    out_ref = put_json_artifact(deps.artifacts, stage_output)

    def _save_receipt(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
        register_session_artifact(tx, context.session_id, out_ref, kind=f"stage_{stage}")
        tx.put(
            "stage_receipts",
            receipt_id,
            {
                "receipt_id": receipt_id,
                "session_id": str(context.session_id),
                "revision": 0,
                "stage": stage,
                "round_key": "report",
                "artifact": record(out_ref),
                "created_at": deps.clock().isoformat(),
            },
        )
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            output_artifacts=[*op.get("output_artifacts", []), record(out_ref)],
        )

    context.publish(_save_receipt)
    return accepted_state


def execute_report_chain(
    deps: SeasonalRuntime,
    context: OperationContext,
) -> dict[str, Any]:
    """Run `draft -> report_review -> redraft` with crash-safe per-stage receipt reuse."""
    state, _manifest = build_isolated_report_state(deps, str(context.session_id))
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    timeout_seconds = int(op_rec.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS))

    state = _run_or_reuse_report_stage(
        deps,
        context,
        stage="draft",
        state=state,
        stage_module=draft_stage,
        state_key="initial_analysis",
        timeout_seconds=timeout_seconds,
    )
    state = _run_or_reuse_report_stage(
        deps,
        context,
        stage="report_review",
        state=state,
        stage_module=report_review_stage,
        state_key="draft_review",
        timeout_seconds=timeout_seconds,
    )
    state = _run_or_reuse_report_stage(
        deps,
        context,
        stage="redraft",
        state=state,
        stage_module=redraft_stage,
        state_key="report",
        timeout_seconds=timeout_seconds,
    )
    return state["report"]


def validate_and_publish_initial_draft(
    deps: SeasonalRuntime,
    context: OperationContext,
    unit_id: str,
) -> s.TextRevision:
    """Validate `redraft`'s `Report`, project to `CanonicalDocument`, and open `human_review`."""
    state, manifest = build_isolated_report_state(deps, str(context.session_id))
    redraft_receipt = deps.repository.read(
        "stage_receipts", f"{context.session_id}:report:redraft"
    )
    if redraft_receipt is None:
        raise SeasonalModelError("missing_redraft_receipt", "Redraft stage output was not found.")
    report = read_json_artifact(deps.artifacts, redraft_receipt["artifact"])

    errors = rc.validate_report(report, state)
    if errors:
        raise SeasonalModelError("llm_response_contract_error", ", ".join(errors))

    allow_uncited = rc.pack_has_analyst_notes(state.get("pack"))
    bindings = extract_paragraph_season_bindings(report)
    canonical_doc = normalize(
        report_to_canonical_document(
            report,
            manifest,
            calendar=state["pack"].get("calendar", ()),
            allow_uncited_body_paragraphs=allow_uncited,
        )
    )
    validate_seasonal_document(
        canonical_doc,
        manifest,
        calendar=state["pack"].get("calendar", ()),
        paragraph_season_ids=bindings,
        allow_uncited_body_paragraphs=allow_uncited,
        require_complete_paragraph_bindings=True,
    )

    doc_ref = put_json_artifact(deps.artifacts, record(canonical_doc))
    plain_text, markdown_text = projections(canonical_doc)
    sha256_hex = content_hash(canonical_doc)
    session_uuid = UUID(str(context.session_id))
    unit_uuid = UUID(str(unit_id))
    rev_id = uuid4()
    created_at = deps.clock()

    text_rev = s.TextRevision(
        revision_id=rev_id,
        unit_id=unit_uuid,
        session_id=session_uuid,
        revision_number=1,
        origin="initial_model",
        created_at=created_at,
        content_sha256=sha256_hex,
        plain_text=plain_text,
        markdown_projection=markdown_text,
        document=canonical_doc,
        document_artifact=doc_ref,
        comment=None,
        paragraph_season_ids=bindings,
    )
    rev_uuid_val = review_uuid(session_uuid, unit_uuid, rev_id)

    def _publish(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> None:
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        # Idempotent guard if worker re-enters after revision was already published.
        if unit.working_revision_id is not None and unit.status == s.UnitStatus.REVIEW:
            return
        register_session_artifact(tx, session_uuid, doc_ref, kind="text_revision")
        tx.put("revisions", str(rev_id), record(text_rev), immutable=True)
        tx.put(
            "revision_artifacts",
            str(rev_id),
            {
                "revision_id": str(rev_id),
                "session_id": str(session_uuid),
                "artifact": record(doc_ref),
            },
            immutable=True,
        )
        existing_review = tx.get("reviews", unit_id)
        review_payload = {
            "unit_id": str(unit_uuid),
            "session_id": str(session_uuid),
            "revision": (existing_review["revision"] + 1) if existing_review else 0,
            "review_id": str(rev_uuid_val),
            "revision_id": str(rev_id),
            "status": "pending",
            "pending_action": None,
            "pending_operation_id": None,
            "confirmation_id": None,
            "confirmation_request_id": None,
        }
        if existing_review is None:
            tx.put("reviews", unit_id, review_payload)
        else:
            tx.put("reviews", unit_id, review_payload, expected=existing_review["revision"])

        update(
            tx,
            "units",
            unit_id,
            record(unit),
            status=s.UnitStatus.REVIEW.value,
            working_revision_id=str(rev_id),
            history_revision_ids=[*map(str, unit.history_revision_ids), str(rev_id)],
            working_comment="",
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
                "revision_id": str(rev_id),
                "output_artifacts": [record(doc_ref)],
            },
            immutable=True,
        )

    context.publish(_publish)
    return text_rev
