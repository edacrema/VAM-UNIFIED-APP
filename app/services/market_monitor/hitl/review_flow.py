"""Full-review dependency resolution, analyst rewrite/reopen commands, and review activation."""

from __future__ import annotations

from typing import Any, Literal
from uuid import UUID, uuid4

from app.services.market_monitor.hitl import schemas as s
from app.services.market_monitor.hitl.contracts import (
    command_hash,
    conflict,
    validate_action,
    validate_confirmation,
    validate_expected,
)
from app.services.market_monitor.hitl.preparation import json_artifact, read_json
from app.services.market_monitor.hitl.preparation_service import new_operation
from app.services.market_monitor.hitl.revisions import (
    new_revision,
    record_revision_artifact,
    usable_citations_for_unit,
)
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.storage_policy import SessionRepository
from app.services.market_monitor.hitl.workspace import readiness
from app.shared.infrastructure.operation_runtime import OperationContext, now
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def policy(repository: SessionRepository, session_id: UUID | str) -> dict[str, Any] | None:
    return repository.read("full_review", session_id)


def verified_revision(
    tx: Any,
    deps: MarketBulletinRuntime,
    identity: UUID | str | None,
) -> s.TextRevision:
    """Load and hash-verify a `TextRevision` and its immutable `document_artifact`."""
    if identity is None:
        raise StorageConflict("record_not_found")
    revision = s.TextRevision.model_validate(require(tx, "revisions", identity))
    if (
        revision.document_artifact is None
        or read_json(deps.artifacts, revision.document_artifact) != record(revision.document)
    ):
        raise StorageConflict("draft_artifact_changed")
    return revision


def current_dependencies(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: s.ReportSession,
    unit: s.ReviewUnit,
) -> tuple[s.RevisionRef, ...]:
    """Resolve current upstream confirmed `RevisionRef`s following Market Bulletin topology.

    - Granular analytical sections (`commodity_analysis`, `regional_highlights`, optional modules): `()`.
    - `market_overview`: all earlier analytical sections (`0..N-3`).
    - `highlights`: all earlier sections including `market_overview` (`0..N-2`).
    """
    if unit.kind not in {"market_overview", "highlights"}:
        return ()

    upstream_ids = session.ordered_unit_ids[: unit.drafting_position]
    result: list[s.RevisionRef] = []
    for identity in upstream_ids:
        earlier = s.ReviewUnit.model_validate(require(tx, "units", identity))
        if (
            earlier.session_id != session.session_id
            or earlier.status != s.UnitStatus.CONFIRMED
            or bool(earlier.invalidation_reasons)
            or earlier.drafting_position >= unit.drafting_position
            or earlier.confirmed_revision_id is None
        ):
            conflict(
                "stale_dependencies",
                "Review and confirm earlier sections first.",
                session,
                unit,
            )
        revision = verified_revision(tx, deps, earlier.confirmed_revision_id)
        result.append(
            s.RevisionRef(
                unit_id=earlier.unit_id,
                revision_id=revision.revision_id,
                content_sha256=revision.content_sha256,
            )
        )
    return tuple(result)


def supersede_output(tx: Any, session: s.ReportSession) -> s.ReportSession:
    """Fence deterministic `assemble` / `export` operations when reopening a confirmed section."""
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
            ended_at=now().isoformat(),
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


def validate_review(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: s.ReportSession,
    unit: s.ReviewUnit,
    command: s.ConfirmUnitCommand,
) -> dict[str, Any]:
    """Validate an active human review submission (`rewrite` or `suspended_review` on `reopen`)."""
    readiness(tx, deps, record(session))
    review = require(tx, "reviews", unit.unit_id)
    if review["status"] != "pending" or review["review_id"] != str(command.expected_review_id):
        conflict(
            "stale_review",
            "Restore the current review before continuing.",
            session,
            unit,
        )
    verified_revision(tx, deps, unit.working_revision_id)
    if session.evidence_version_id is None:
        conflict("evidence_not_frozen", "Session evidence is not frozen.", session, unit)
    evidence = s.EvidenceManifest.model_validate(
        require(tx, "evidence", session.evidence_version_id)
    )
    deps_now = current_dependencies(tx, deps, session, unit)
    upstream_revs = (
        tuple(verified_revision(tx, deps, dep.revision_id) for dep in deps_now)
        if unit.kind == "highlights"
        else ()
    )
    allowed_citations = usable_citations_for_unit(
        evidence,
        unit,
        upstream_revisions=upstream_revs,
    )
    validate_confirmation(
        command,
        session,
        unit,
        evidence,
        current_dependencies=deps_now,
        allowed_citations=allowed_citations,
    )
    return review


def save_submitted(
    tx: Any,
    session_id: UUID,
    unit: s.ReviewUnit,
    command: s.ConfirmUnitCommand,
    ref: ArtifactRef,
) -> tuple[s.ReviewUnit, s.TextRevision]:
    """Persist the analyst's exact visible document and comment before `rewrite` or suspension."""
    revision = new_revision(unit, command.document, "human_edit").model_copy(
        update={"comment": command.comment, "document_artifact": ref}
    )
    tx.put("revisions", revision.revision_id, record(revision), immutable=True)
    record_revision_artifact(tx, session_id, revision.revision_id, ref)
    saved = update(
        tx,
        "units",
        unit.unit_id,
        record(unit),
        working_revision_id=str(revision.revision_id),
        working_comment=command.comment,
        history_revision_ids=[
            *map(str, unit.history_revision_ids),
            str(revision.revision_id),
        ],
    )
    return s.ReviewUnit.model_validate(saved), revision


def act(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.RewriteUnitCommand | s.ReopenUnitCommand,
    action: Literal["rewrite", "reopen"],
) -> s.AcceptedOperation:
    """Execute `rewrite` or `reopen` atomically and dispatch the corresponding worker operation."""
    submitted: s.ConfirmUnitCommand | None = (
        command
        if isinstance(command, s.RewriteUnitCommand)
        else command.suspended_review
    )
    ref = (
        json_artifact(deps.artifacts, record(submitted.document))
        if submitted is not None
        else None
    )

    def accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        validate_expected(command, session, unit)
        if not tx.get("full_review", session_id):
            conflict(
                "full_review_required",
                "Start full-review drafting before rewriting or reopening sections.",
                session,
                unit,
            )
        if action == "reopen":
            session = supersede_output(tx, session)
        validate_action(action, session, unit)
        readiness(tx, deps, record(session))
        if (
            command.expected_evidence_version_id != session.evidence_version_id
            or unit.evidence_version_id != session.evidence_version_id
        ):
            conflict("stale_evidence", "Use the current frozen evidence.", session, unit)
        if command.dependencies != unit.dependencies:
            conflict(
                "stale_dependencies",
                "Restore the section dependencies before continuing.",
                session,
                unit,
            )

        previous = unit.working_revision_id
        source_review: dict[str, Any] | None = None
        revision: s.TextRevision | None = None

        if action == "rewrite":
            assert isinstance(command, s.RewriteUnitCommand)
            assert ref is not None
            source_review = validate_review(tx, deps, session, unit, command)
            unit, revision = save_submitted(tx, session_id, unit, command, ref)
            unit = s.ReviewUnit.model_validate(
                update(
                    tx,
                    "units",
                    unit_id,
                    record(unit),
                    status=s.UnitStatus.DRAFTING.value,
                )
            )
        else:
            assert isinstance(command, s.ReopenUnitCommand)
            if command.confirmed_revision_id != unit.confirmed_revision_id:
                conflict(
                    "stale_confirmation",
                    "Restore the confirmed section revision before reopening.",
                    session,
                    unit,
                )
            verified_revision(tx, deps, unit.confirmed_revision_id)
            current_dependencies(tx, deps, session, unit)
            if session.active_unit_id is not None:
                if (
                    command.suspended_unit_id != session.active_unit_id
                    or submitted is None
                    or ref is None
                ):
                    conflict(
                        "missing_suspended_review",
                        "Submit the current visible section and comment before reopening another section.",
                        session,
                        unit,
                    )
                active = s.ReviewUnit.model_validate(
                    require(tx, "units", session.active_unit_id)
                )
                source_review = validate_review(tx, deps, session, active, submitted)
                save_submitted(tx, session_id, active, submitted, ref)
            elif submitted is not None or command.suspended_unit_id is not None:
                conflict(
                    "stale_review",
                    "There is no active review to suspend.",
                    session,
                    unit,
                )

        typed = s.ReviewAction(
            action=action,
            request_id=command.request_id,
            review_id=UUID(str(source_review["review_id"])) if source_review else None,
            unit_id=unit.unit_id,
        )
        tx.put(
            "review_actions",
            command.request_id,
            {
                "session_id": str(session_id),
                "action": record(typed),
                "submitted_revision_id": str(revision.revision_id) if revision else None,
                "previous_revision_id": str(previous) if previous else None,
                "evidence_version_id": str(session.evidence_version_id),
                "dependencies": [record(d) for d in unit.dependencies],
                "submitted_artifact": record(ref) if ref else None,
                "comment": submitted.comment if submitted else None,
            },
            immutable=True,
        )
        if source_review is not None:
            update(
                tx,
                "reviews",
                source_review["unit_id"],
                source_review,
                status="action_accepted",
                action=record(typed),
            )

        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "status": s.SessionStatus.DRAFTING,
                "active_unit_id": unit.unit_id,
                "available_actions": (),
                "current_report_snapshot_id": None,
            }
        )
        op = new_operation(
            revised,
            command.request_id,
            action,
            unit_id=unit.unit_id,
            expected_unit_revision=unit.revision,
            review_action_id=command.request_id,
            dependencies=unit.dependencies if action == "rewrite" else (),
            input_artifacts=(ref,) if ref else (),
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session.session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action=action, target_id=unit_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        receipt = require(tx, "review_actions", command.request_id)
        if receipt["submitted_artifact"]:
            read_json(deps.artifacts, receipt["submitted_artifact"])
        if receipt["submitted_revision_id"]:
            verified_revision(tx, deps, receipt["submitted_revision_id"])
        if action == "reopen":
            assert isinstance(command, s.ReopenUnitCommand)
            verified_revision(tx, deps, command.confirmed_revision_id)

    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def rewrite_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.RewriteUnitCommand,
) -> s.AcceptedOperation:
    """Save the analyst's current draft + comment and dispatch a structured `rewrite` operation."""
    return act(deps, session_id, unit_id, command, "rewrite")


def reopen_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.ReopenUnitCommand,
) -> s.AcceptedOperation:
    """Reopen a confirmed section for editing without model calls, suspending any active review."""
    return act(deps, session_id, unit_id, command, "reopen")


def open_review(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: s.ReportSession,
    unit: s.ReviewUnit,
    *,
    reopen: bool = False,
) -> dict[str, Any]:
    """Activate saved or reopened unit text with refreshed dependencies and pending review receipt."""
    dependencies = current_dependencies(tx, deps, session, unit)
    revision = verified_revision(
        tx,
        deps,
        unit.confirmed_revision_id if reopen else unit.working_revision_id,
    )
    if reopen:
        assert revision.document_artifact is not None
        revision = new_revision(unit, revision.document, "reopen").model_copy(
            update={
                "document_artifact": revision.document_artifact,
                "comment": unit.working_comment,
            }
        )
        tx.put("revisions", revision.revision_id, record(revision), immutable=True)
        record_revision_artifact(
            tx,
            session.session_id,
            revision.revision_id,
            revision.document_artifact,
        )

    next_unit_status = (
        s.UnitStatus.NEEDS_REVIEW.value
        if unit.invalidation_reasons
        else s.UnitStatus.REVIEW.value
    )
    changed = update(
        tx,
        "units",
        unit.unit_id,
        record(unit),
        status=next_unit_status,
        working_revision_id=str(revision.revision_id),
        dependencies=[record(d) for d in dependencies],
        history_revision_ids=(
            [*map(str, unit.history_revision_ids), str(revision.revision_id)]
            if reopen
            else list(map(str, unit.history_revision_ids))
        ),
    )
    old = tx.get("reviews", unit.unit_id)
    if old:
        tx.put(
            "review_history",
            old["review_id"],
            {**old, "archived_at": now().isoformat()},
            immutable=True,
        )
    tx.put(
        "reviews",
        unit.unit_id,
        {
            "session_id": str(session.session_id),
            "unit_id": str(unit.unit_id),
            "review_id": str(uuid4()),
            "revision": (old or {}).get("revision", -1) + 1,
            "status": "pending",
            "generated_revision_id": str(revision.revision_id),
            "evidence_version_id": str(unit.evidence_version_id),
            "dependencies": [record(d) for d in dependencies],
        },
        expected=old["revision"] if old else None,
    )
    update(
        tx,
        "sessions",
        session.session_id,
        record(session),
        active_unit_id=str(unit.unit_id),
        status=changed["status"],
        available_actions=["save", "confirm", "rewrite", "reopen"],
    )
    return changed


def reopen(deps: MarketBulletinRuntime, context: OperationContext) -> str:
    """Idempotently execute the `reopen_unit` graph node."""

    def apply(tx: Any, op: Any, raw_session: Any) -> str:
        receipt = tx.get("reopen_results", op["review_action_id"])
        if receipt is not None:
            verified_revision(tx, deps, receipt["revision_id"])
            return str(receipt["unit_id"])
        unit = s.ReviewUnit.model_validate(require(tx, "units", op["unit_id"]))
        opened = open_review(
            tx,
            deps,
            s.ReportSession.model_validate(raw_session),
            unit,
            reopen=True,
        )
        tx.put(
            "reopen_results",
            op["review_action_id"],
            {
                "session_id": str(context.session_id),
                "unit_id": str(op["unit_id"]),
                "revision_id": str(opened["working_revision_id"]),
            },
            immutable=True,
        )
        return str(op["unit_id"])

    return str(context.publish(apply))
