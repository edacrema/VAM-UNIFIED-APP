"""Full-review prose commands (`start_drafting`, `confirm`, `rewrite`, `reopen`) and output fencing."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    put_json_artifact,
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
from app.services.seasonal_outlook.preparation_service import new_operation
from app.services.seasonal_outlook.revisions import (
    _session_has_analyst_notes,
    build_text_revision,
    verified_revision,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.documents.rich_text.codec import content_hash, normalize
from app.shared.persistence.ports import ArtifactScope
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def supersede_output(
    tx: Any,
    deps: SeasonalRuntime,
    session: s.ReportSession,
) -> s.ReportSession:
    """Fence active deterministic `assemble` / `export` operations when reopening confirmed prose."""
    if session.active_operation_id is not None:
        op = require(tx, "operations", session.active_operation_id)
        if op["kind"] not in {"assemble", "export"}:
            return session
        update(
            tx,
            "operations",
            session.active_operation_id,
            op,
            status="obsolete",
            ended_at=deps.clock().isoformat(),
            ownership_token=None,
            failure_class="report_reopened",
        )
    elif session.status != s.SessionStatus.FAILED:
        return session
    if session.active_unit_id is not None:
        return session
    return session.model_copy(
        update={
            "active_operation_id": None,
            "status": s.SessionStatus.QUEUE_COMPLETE,
            "current_report_snapshot_id": None,
        }
    )


def start_drafting(
    deps: SeasonalRuntime,
    session_id: UUID,
    command: s.StartDraftCommand,
) -> s.AcceptedOperation:
    fp = command_hash("start_drafting", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        validate_expected(command, session)
        if session.evidence_version_id is None:
            conflict(
                "evidence_not_frozen",
                "Confirm map evidence before starting report drafting.",
                session,
            )
        if session.active_operation_id is not None:
            conflict(
                "operation_in_progress",
                "An operation is already active for this session.",
                session,
            )
        if session.status != s.SessionStatus.READY_FOR_DRAFTING:
            conflict(
                "invalid_session_state",
                f"Cannot start drafting from session status {session.status.value!r}.",
                session,
            )

        existing_policy = tx.get("full_review", session_id)
        if existing_policy is None:
            tx.put(
                "full_review",
                session_id,
                {
                    "session_id": str(session_id),
                    "revision": 0,
                    "namespace": "so-full-review-v1",
                    "eligible_unit_ids": [str(u) for u in session.ordered_unit_ids],
                    "activated_at": deps.clock().isoformat(),
                },
            )

        op = new_operation(
            session,
            kind="draft",
            request_id=command.request_id,
            created_at=deps.clock(),
            timeout_seconds=command.timeout_seconds,
            stage_count=3,
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.DRAFTING.value,
            active_operation_id=op["operation_id"],
            available_actions=[],
            updated_at=deps.clock().isoformat(),
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "operation_id": op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"start_drafting:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def _persist_inline_submission_if_changed(
    tx: Any,
    deps: SeasonalRuntime,
    *,
    session_id: UUID,
    session: s.ReportSession,
    manifest: s.EvidenceManifest,
    unit: s.ReviewUnit,
    submitted_doc: Any,
    submitted_ref: ArtifactRef | None,
    explicit_bindings: tuple[s.ParagraphSeasonBinding, ...] | None,
    comment: str,
) -> tuple[s.ReviewUnit, UUID]:
    assert unit.working_revision_id is not None
    current_rev = verified_revision(tx, deps, unit.working_revision_id)
    if submitted_doc is None or submitted_ref is None:
        return unit, current_rev.revision_id
    effective_bindings = resolve_paragraph_season_ids(
        submitted_doc,
        explicit_bindings=explicit_bindings,
        previous_document=current_rev.document,
        previous_bindings=current_rev.paragraph_season_ids,
    )
    allow_uncited = _session_has_analyst_notes(deps, session, tx=tx)
    try:
        validate_seasonal_document(
            submitted_doc,
            manifest,
            calendar=session.calendar,
            paragraph_season_ids=effective_bindings,
            allow_uncited_body_paragraphs=allow_uncited,
            require_complete_paragraph_bindings=(explicit_bindings is not None),
        )
    except ValueError as exc:
        unprocessable("invalid_report_document", str(exc), field="document")

    if (
        content_hash(submitted_doc) == current_rev.content_sha256
        and comment == unit.working_comment
        and effective_bindings == current_rev.paragraph_season_ids
    ):
        return unit, current_rev.revision_id

    saved_rev = build_text_revision(
        unit,
        submitted_doc,
        "human_edit",
        created_at=deps.clock(),
        document_artifact=submitted_ref,
        comment=comment or None,
        paragraph_season_ids=effective_bindings,
    )
    register_session_artifact(tx, session_id, submitted_ref, kind="text_revision")
    tx.put("revisions", str(saved_rev.revision_id), record(saved_rev), immutable=True)
    tx.put(
        "revision_artifacts",
        str(saved_rev.revision_id),
        {
            "revision_id": str(saved_rev.revision_id),
            "session_id": str(session_id),
            "artifact": record(submitted_ref),
        },
        immutable=True,
    )
    updated_unit = s.ReviewUnit.model_validate(
        update(
            tx,
            "units",
            unit.unit_id,
            record(unit),
            working_revision_id=str(saved_rev.revision_id),
            working_comment=comment,
            history_revision_ids=[
                *map(str, unit.history_revision_ids),
                str(saved_rev.revision_id),
            ],
        )
    )
    return updated_unit, saved_rev.revision_id


def submit_confirm_unit(
    deps: SeasonalRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.ConfirmUnitCommand,
) -> s.ConfirmedUnit:
    raw_sess = deps.repository.read("sessions", session_id)
    if raw_sess is None:
        not_found("session_not_found", f"Session {session_id} was not found.")
    sess_snapshot = s.ReportSession.model_validate(raw_sess)
    if sess_snapshot.evidence_version_id is None:
        conflict("evidence_not_frozen", "Map evidence is not frozen.", sess_snapshot)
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

    normalized_doc = normalize(command.document) if command.document is not None else None
    submitted_ref: ArtifactRef | None = None
    if normalized_doc is not None:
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
        submitted_ref = put_json_artifact(deps.artifacts, record(normalized_doc))

    fp = command_hash(f"confirm_unit:{unit_id}", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        raw_unit = tx.get("units", unit_id)
        if raw_unit is None or str(raw_unit.get("session_id")) != str(session_id):
            not_found("unit_not_found", f"Unit {unit_id} was not found.")
        unit = s.ReviewUnit.model_validate(raw_unit)
        validate_expected(command, session, unit)

        if (
            command.expected_evidence_version_id is not None
            and command.expected_evidence_version_id != session.evidence_version_id
        ):
            conflict("stale_evidence", "Frozen evidence version mismatch.", session, unit)
        if (
            session.active_operation_id is not None
            or session.status != s.SessionStatus.REVIEW
            or session.active_unit_id != unit_id
            or unit.status != s.UnitStatus.REVIEW
        ):
            conflict("unit_not_awaiting_review", "Section is not awaiting confirmation.", session, unit)

        review = require(tx, "reviews", unit_id)
        if review.get("status") != "pending" or (
            command.expected_review_id is not None
            and str(command.expected_review_id) != str(review.get("review_id"))
        ):
            conflict("stale_review", "Restore the latest review before confirming.", session, unit)

        if command.revision_id is not None and str(command.revision_id) != str(
            unit.working_revision_id
        ):
            conflict(
                "stale_revision_id",
                "revision_id does not match the current working revision.",
                session,
                unit,
            )

        unit, target_rev_id = _persist_inline_submission_if_changed(
            tx,
            deps,
            session_id=session_id,
            session=session,
            manifest=manifest,
            unit=unit,
            submitted_doc=normalized_doc,
            submitted_ref=submitted_ref,
            explicit_bindings=command.paragraph_season_ids,
            comment=command.comment,
        )
        # Validate target revision before accepting confirmation command.
        target_rev = verified_revision(tx, deps, target_rev_id)
        allow_uncited = _session_has_analyst_notes(deps, session, tx=tx)
        try:
            validate_seasonal_document(
                target_rev.document,
                manifest,
                calendar=session.calendar,
                paragraph_season_ids=target_rev.paragraph_season_ids,
                allow_uncited_body_paragraphs=allow_uncited,
            )
        except ValueError as exc:
            unprocessable("invalid_report_document", str(exc), field="document")

        op = new_operation(
            session,
            kind="confirm",
            request_id=command.request_id,
            created_at=deps.clock(),
            stage_count=1,
            unit_id=unit_id,
            expected_unit_revision=unit.revision,
            dependencies=unit.dependencies,
            extra={"confirm_revision_id": str(target_rev_id)},
        )
        update(
            tx,
            "reviews",
            unit_id,
            review,
            pending_action="confirm",
            pending_operation_id=op["operation_id"],
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.DRAFTING.value,
            active_operation_id=op["operation_id"],
            active_unit_id=None,
            available_actions=[],
            updated_at=deps.clock().isoformat(),
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "session_revision": updated_sess["revision"],
            "unit_revision": unit.revision,
            "next_operation_id": op["operation_id"],
        }

    outcome, replayed = deps.repository.command(
        f"confirm_unit:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    if not replayed and outcome.get("next_operation_id"):
        deps.executor.submit(session_id, UUID(str(outcome["next_operation_id"])))
    return s.ConfirmedUnit.model_validate(outcome)


def submit_rewrite_unit(
    deps: SeasonalRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.RewriteUnitCommand,
) -> s.AcceptedOperation:
    raw_sess = deps.repository.read("sessions", session_id)
    if raw_sess is None:
        not_found("session_not_found", f"Session {session_id} was not found.")
    sess_snapshot = s.ReportSession.model_validate(raw_sess)
    if sess_snapshot.evidence_version_id is None:
        conflict("evidence_not_frozen", "Map evidence is not frozen.", sess_snapshot)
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

    normalized_doc = normalize(command.document) if command.document is not None else None
    submitted_ref: ArtifactRef | None = None
    if normalized_doc is not None:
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
        submitted_ref = put_json_artifact(deps.artifacts, record(normalized_doc))

    instruction = command.effective_instruction
    fp = command_hash(f"rewrite_unit:{unit_id}", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        raw_unit = tx.get("units", unit_id)
        if raw_unit is None or str(raw_unit.get("session_id")) != str(session_id):
            not_found("unit_not_found", f"Unit {unit_id} was not found.")
        unit = s.ReviewUnit.model_validate(raw_unit)
        validate_expected(command, session, unit)

        if not tx.get("full_review", session_id):
            conflict("full_review_required", "Start report drafting before rewriting.", session, unit)
        if (
            command.expected_evidence_version_id is not None
            and command.expected_evidence_version_id != session.evidence_version_id
        ):
            conflict("stale_evidence", "Frozen evidence version mismatch.", session, unit)
        if (
            session.active_operation_id is not None
            or session.status != s.SessionStatus.REVIEW
            or session.active_unit_id != unit_id
            or unit.status != s.UnitStatus.REVIEW
        ):
            conflict("unit_not_awaiting_review", "Section is not awaiting review.", session, unit)

        review = require(tx, "reviews", unit_id)
        if review.get("status") != "pending" or (
            command.expected_review_id is not None
            and str(command.expected_review_id) != str(review.get("review_id"))
        ):
            conflict("stale_review", "Restore the current review before rewriting.", session, unit)

        unit, base_rev_id = _persist_inline_submission_if_changed(
            tx,
            deps,
            session_id=session_id,
            session=session,
            manifest=manifest,
            unit=unit,
            submitted_doc=normalized_doc,
            submitted_ref=submitted_ref,
            explicit_bindings=command.paragraph_season_ids,
            comment=instruction,
        )
        updated_unit = s.ReviewUnit.model_validate(
            update(
                tx,
                "units",
                unit_id,
                record(unit),
                status=s.UnitStatus.DRAFTING.value,
                working_comment=instruction,
            )
        )
        op = new_operation(
            session,
            kind="rewrite",
            request_id=command.request_id,
            created_at=deps.clock(),
            timeout_seconds=command.timeout_seconds,
            stage_count=1,
            unit_id=unit_id,
            expected_unit_revision=updated_unit.revision,
            dependencies=updated_unit.dependencies,
            extra={
                "rewrite_instruction": instruction,
                "base_revision_id": str(base_rev_id),
            },
        )
        update(
            tx,
            "reviews",
            unit_id,
            review,
            pending_action="rewrite",
            pending_operation_id=op["operation_id"],
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.DRAFTING.value,
            active_operation_id=op["operation_id"],
            available_actions=[],
            updated_at=deps.clock().isoformat(),
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "operation_id": op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"rewrite_unit:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def submit_reopen_unit(
    deps: SeasonalRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.ReopenUnitCommand,
) -> s.AcceptedOperation:
    fp = command_hash(f"reopen_unit:{unit_id}", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        raw_unit = tx.get("units", unit_id)
        if raw_unit is None or str(raw_unit.get("session_id")) != str(session_id):
            not_found("unit_not_found", f"Unit {unit_id} was not found.")
        unit = s.ReviewUnit.model_validate(raw_unit)
        validate_expected(command, session, unit)

        if not tx.get("full_review", session_id):
            conflict("full_review_required", "Start report drafting before reopening.", session, unit)
        if (
            command.expected_evidence_version_id is not None
            and command.expected_evidence_version_id != session.evidence_version_id
        ):
            conflict("stale_evidence", "Frozen evidence version mismatch.", session, unit)

        session = supersede_output(tx, deps, session)
        if session.active_operation_id is not None:
            conflict(
                "operation_in_progress",
                "Cannot reopen while a non-output operation is active.",
                session,
                unit,
            )
        if unit.status != s.UnitStatus.CONFIRMED or unit.confirmed_revision_id is None:
            conflict(
                "unit_not_confirmed",
                "Only confirmed sections can be reopened.",
                session,
                unit,
            )
        if (
            command.confirmed_revision_id is not None
            and command.confirmed_revision_id != unit.confirmed_revision_id
        ):
            conflict(
                "stale_confirmed_revision",
                "Confirmed revision has changed; refresh before reopening.",
                session,
                unit,
            )

        review = require(tx, "reviews", unit_id)
        updated_unit = s.ReviewUnit.model_validate(
            update(
                tx,
                "units",
                unit_id,
                record(unit),
                status=s.UnitStatus.DRAFTING.value,
            )
        )
        op = new_operation(
            session,
            kind="reopen",
            request_id=command.request_id,
            created_at=deps.clock(),
            stage_count=1,
            unit_id=unit_id,
            expected_unit_revision=updated_unit.revision,
            dependencies=updated_unit.dependencies,
        )
        update(
            tx,
            "reviews",
            unit_id,
            review,
            pending_action="reopen",
            pending_operation_id=op["operation_id"],
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.DRAFTING.value,
            active_operation_id=op["operation_id"],
            active_unit_id=str(unit_id),
            current_report_snapshot_id=None,
            available_actions=[],
            updated_at=deps.clock().isoformat(),
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "operation_id": op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"reopen_unit:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)
