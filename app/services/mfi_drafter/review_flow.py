"""Full review policy and durable actions. Preparation and legacy graphs are untouched."""

from uuid import UUID, uuid4

from app.services.mfi_drafter import prompt_policy
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.contracts import (
    command_hash,
    conflict,
    validate_action,
    validate_confirmation,
    validate_expected,
    validate_unit_plan,
)
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact, read_json
from app.services.mfi_drafter.revisions import new_operation, new_revision
from app.services.mfi_drafter.workspace import readiness
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require, update

NAMESPACE = "mfi-full-review-v1"


def policy(repository, session_id):
    return repository.read("full_review", session_id) or repository.read("draft_slice", session_id)


def verified_revision(tx, deps, identity):
    revision = s.TextRevision.model_validate(require(tx, "revisions", identity))
    if not revision.document_artifact or read_json(
        deps.artifacts, revision.document_artifact
    ) != record(revision.document):
        raise StorageConflict("draft_artifact_changed")
    return revision


def current_dependencies(tx, deps, session, unit, *, all_earlier=False):
    ids = (
        session.ordered_unit_ids[: unit.drafting_position]
        if all_earlier
        else [d.unit_id for d in unit.dependencies]
    )
    result = []
    for identity in ids:
        earlier = s.ReviewUnit.model_validate(require(tx, "units", identity))
        if (
            earlier.session_id != session.session_id
            or earlier.status != s.UnitStatus.CONFIRMED
            or earlier.invalidation_reasons
            or earlier.drafting_position >= unit.drafting_position
        ):
            conflict("stale_dependencies", "Review earlier sections first", session, unit)
        revision = verified_revision(tx, deps, earlier.confirmed_revision_id)
        result.append(
            s.RevisionRef(
                unit_id=earlier.unit_id,
                revision_id=revision.revision_id,
                content_sha256=revision.content_sha256,
            )
        )
    return tuple(result)


def validate_review(tx, deps, session, unit, command):
    readiness(tx, deps, record(session))
    review = require(tx, "reviews", unit.unit_id)
    if review["status"] != "pending" or review["review_id"] != str(command.expected_review_id):
        conflict("stale_review", "Restore the current review before continuing", session, unit)
    verified_revision(tx, deps, unit.working_revision_id)
    evidence = s.EvidenceManifest.model_validate(
        require(tx, "evidence", session.evidence_version_id)
    )
    validate_confirmation(
        command,
        session,
        unit,
        evidence,
        current_dependencies=current_dependencies(tx, deps, session, unit),
    )
    return review


def save_submitted(tx, deps, unit, command, ref):
    revision = new_revision(unit, command.document).model_copy(
        update={"comment": command.comment, "document_artifact": ref}
    )
    publish_artifact(tx, unit.session_id, ref)
    tx.put("revisions", revision.revision_id, record(revision), immutable=True)
    saved = update(
        tx,
        "units",
        unit.unit_id,
        record(unit),
        working_revision_id=str(revision.revision_id),
        working_comment=command.comment,
        history_revision_ids=[*map(str, unit.history_revision_ids), str(revision.revision_id)],
    )
    return s.ReviewUnit.model_validate(saved), revision


def accepted(session, op, command):
    return record(
        s.AcceptedOperation(
            request_id=command.request_id,
            session_id=session.session_id,
            operation_id=op.operation_id,
            session_revision=session.revision,
        )
    )


def continue_full(deps, session_id, command):
    from app.services.mfi_drafter.drafting import DraftConfiguration

    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        if (
            session.active_operation_id
            or session.status
            not in {
                s.SessionStatus.READY_FOR_DRAFTING,
                s.SessionStatus.REVIEW,
                s.SessionStatus.SLICE_COMPLETE,
            }
            or tx.get("full_review", session_id)
        ):
            conflict(
                "invalid_full_review_entry",
                "Continue requires an idle frozen session or a settled review slice; retry a failed operation first",
                session,
            )
        readiness(tx, deps, record(session))
        manifest = s.EvidenceManifest.model_validate(
            require(tx, "evidence", session.evidence_version_id)
        )
        validate_unit_plan(manifest.unit_plan)
        units = [
            s.ReviewUnit.model_validate(require(tx, "units", u.unit_id)) for u in manifest.unit_plan
        ]
        target = next(u for u in units if u.status != s.UnitStatus.CONFIRMED)
        old = tx.get("draft_slice", session_id)
        family = prompt_policy.family_for(record(session))
        tx.put(
            "full_review",
            session_id,
            {
                "session_id": str(session_id),
                "namespace": NAMESPACE,
                "eligible_unit_ids": [str(u.unit_id) for u in units],
                "evidence_version_id": str(manifest.evidence_version_id),
                "configuration": {
                    **(old["configuration"] if old else record(DraftConfiguration())),
                    "template_version": prompt_policy.template(
                        full=True,
                        integrated=manifest.context_policy == "integrated-drafting-v1",
                        version=family,
                    )
                    if family is not None
                    else "mfi-full-unit-v1",
                },
                "boundary": "full_review",
                "request_id": str(command.request_id),
                "previous_namespace": old["namespace"] if old else None,
            },
            immutable=True,
        )
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "active_unit_id": target.unit_id,
                "status": s.SessionStatus.DRAFTING,
                "review_policy": "full",
                "available_actions": (),
            }
        )
        op = new_operation(
            revised,
            command.request_id,
            "draft",
            unit_id=target.unit_id,
            expected_unit_revision=target.revision,
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return accepted(revised, op, command)

    result, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="continue_full_review", target_id=None),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        readiness(tx, deps, require(tx, "sessions", session_id))
    deps.executor.submit(UUID(str(session_id)), UUID(str(result["operation_id"])))
    return {**result, "replayed": replayed}


def act(deps, session_id, unit_id, command, action):
    submitted = command if action == "rewrite" else command.suspended_review
    ref = json_artifact(deps.artifacts, record(submitted.document)) if submitted else None

    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        validate_expected(command, session, unit)
        if not tx.get("full_review", session_id):
            conflict(
                "full_review_required",
                "Continue into full review before rewriting or reopening",
                session,
                unit,
            )
        if action == "reopen":
            from app.services.mfi_drafter.report_service import supersede_output

            session = supersede_output(tx, session)
        validate_action(action, session, unit)
        readiness(tx, deps, record(session))
        if (
            command.expected_evidence_version_id != session.evidence_version_id
            or unit.evidence_version_id != session.evidence_version_id
        ):
            conflict("stale_evidence", "Use the current frozen evidence", session, unit)
        if command.dependencies != unit.dependencies:
            conflict("stale_dependencies", "Restore the section dependencies", session, unit)
        previous = unit.working_revision_id
        source_review = None
        if action == "rewrite":
            source_review = validate_review(tx, deps, session, unit, command)
            unit, revision = save_submitted(tx, deps, unit, command, ref)
            unit = s.ReviewUnit.model_validate(
                update(tx, "units", unit_id, record(unit), status="drafting")
            )
        else:
            if command.confirmed_revision_id != unit.confirmed_revision_id:
                conflict("stale_confirmation", "Restore the confirmed section", session, unit)
            verified_revision(tx, deps, unit.confirmed_revision_id)
            current_dependencies(tx, deps, session, unit, all_earlier=True)
            if session.active_unit_id:
                if command.suspended_unit_id != session.active_unit_id or not submitted:
                    conflict(
                        "missing_suspended_review",
                        "Submit the current visible section and comment before reopening",
                        session,
                        unit,
                    )
                active = s.ReviewUnit.model_validate(require(tx, "units", session.active_unit_id))
                source_review = validate_review(tx, deps, session, active, submitted)
                save_submitted(tx, deps, active, submitted, ref)
            elif submitted or command.suspended_unit_id:
                conflict("stale_review", "There is no active review to suspend", session, unit)
            revision = None
        typed = s.ReviewAction(
            action=action,
            request_id=command.request_id,
            review_id=source_review["review_id"] if source_review else None,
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
        if source_review:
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
        revised = revised.model_copy(
            update={"active_operation_id": op.operation_id, "active_unit_id": unit.unit_id}
        )
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return accepted(revised, op, command)

    result, replayed = deps.repository.command(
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
            verified_revision(tx, deps, command.confirmed_revision_id)
    deps.executor.submit(UUID(str(session_id)), UUID(str(result["operation_id"])))
    return {**result, "replayed": replayed}


def open_review(tx, deps, session, unit, *, reopen=False):
    """Activate saved text, retaining historical requests and dependency receipts."""
    dependencies = current_dependencies(tx, deps, session, unit, all_earlier=True)
    revision = verified_revision(
        tx, deps, unit.confirmed_revision_id if reopen else unit.working_revision_id
    )
    if reopen:
        revision = new_revision(unit, revision.document, "reopen").model_copy(
            update={
                "document_artifact": revision.document_artifact,
                "comment": unit.working_comment,
            }
        )
        tx.put("revisions", revision.revision_id, record(revision), immutable=True)
    changed = update(
        tx,
        "units",
        unit.unit_id,
        record(unit),
        status="needs_review" if unit.invalidation_reasons else "awaiting_review",
        working_revision_id=str(revision.revision_id),
        dependencies=[record(d) for d in dependencies],
        history_revision_ids=[*map(str, unit.history_revision_ids), str(revision.revision_id)]
        if reopen
        else list(map(str, unit.history_revision_ids)),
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


def reopen(deps, context):
    def apply(tx, op, session):
        receipt = tx.get("reopen_results", op["review_action_id"])
        if receipt:
            verified_revision(tx, deps, receipt["revision_id"])
            return receipt["unit_id"]
        unit = s.ReviewUnit.model_validate(require(tx, "units", op["unit_id"]))
        opened = open_review(tx, deps, s.ReportSession.model_validate(session), unit, reopen=True)
        tx.put(
            "reopen_results",
            op["review_action_id"],
            {
                "session_id": context.session_id,
                "unit_id": op["unit_id"],
                "revision_id": opened["working_revision_id"],
            },
            immutable=True,
        )
        return op["unit_id"]

    return context.publish(apply)
