"""Typed operation reads and explicit retry with durable attempt lineage."""

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.contracts import command_hash, conflict, validate_expected
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.revisions import new_operation
from app.shared.persistence.ports import ArtifactScope, StorageError
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def retry(repository, session_id, operation_id, command, *, artifacts=None):
    def accept(tx):
        renew_export_job = False
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        old = s.Operation.model_validate(require(tx, "operations", operation_id))
        validate_expected(command, session)
        if (
            old.session_id != session.session_id
            or old.attempt != command.expected_operation_attempt
            or old.status
            not in (
                {"failed", "uncertain", "obsolete"}
                if old.kind in {"assemble", "export"}
                else {"failed", "uncertain"}
            )
            or session.active_operation_id
            or (session.status != s.SessionStatus.FAILED and old.kind not in {"assemble", "export"})
        ):
            conflict(
                "invalid_retry",
                "Retry requires the current failed or uncertain attempt and an idle session",
                session,
            )
        if old.kind in {"assemble", "export"} and session.active_unit_id:
            conflict(
                "review_incomplete",
                "Finish the active review before retrying report output",
                session,
            )
        if old.kind in {"assemble", "export"}:
            inputs = require(tx, "report_inputs", old.report_snapshot_id)
            if inputs["session_id"] != str(session_id) or not old.report_job_id:
                conflict(
                    "invalid_retry", "The saved report does not belong to this operation", session
                )
            if artifacts:
                artifacts.verify_references(inputs)
                snapshot = tx.get("report_snapshots", old.report_snapshot_id)
                if snapshot:
                    artifacts.verify_references(snapshot)
                staged = tx.get("report_export_bytes", old.report_job_id)
                if staged:
                    try:
                        artifacts.read_verified(ArtifactRef.model_validate(staged["artifact"]))
                    except StorageError:
                        renew_export_job = True
        if old.unit_id:
            unit = s.ReviewUnit.model_validate(require(tx, "units", old.unit_id))
            if unit.revision != old.expected_unit_revision or session.active_unit_id != old.unit_id:
                conflict(
                    "stale_retry",
                    "The failed operation no longer matches the current section",
                    session,
                    unit,
                )
        after = ""
        while True:
            page = tx.scan("operations", session_id=session_id, after=after)
            if any(o.get("retry_of") == str(old.operation_id) for o in page):
                conflict("stale_retry", "Retry the latest failed attempt", session)
            if len(page) < 100:
                break
            after = page[-1]["operation_id"]
        if old.kind in {"prepare", "context_retry", "preparation_continue"}:
            target_status = s.SessionStatus.PREPARING
        elif old.kind == "assemble":
            target_status = s.SessionStatus.ASSEMBLING
        elif (
            old.kind in {"draft", "rewrite", "confirm", "reopen"}
            and session.evidence_version_id
            and session.active_unit_id
        ):
            target_status = s.SessionStatus.DRAFTING
        else:
            target_status = session.status
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "status": target_status,
            }
        )
        op = new_operation(
            revised,
            command.request_id,
            old.kind,
            unit_id=old.unit_id,
            expected_unit_revision=old.expected_unit_revision,
            dependencies=old.dependencies,
            input_artifacts=old.input_artifacts,
            retry_of=old.operation_id,
            review_action_id=old.review_action_id,
        )
        op = op.model_copy(
            update={
                "attempt": old.attempt + 1,
                "report_snapshot_id": old.report_snapshot_id,
                "report_job_id": op.operation_id if renew_export_job else old.report_job_id,
            }
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        if old.kind == "context_retry":
            source_state = tx.get("source_state", session_id)
            if (
                source_state is not None
                and str(source_state.get("resume_operation_id")) == str(old.operation_id)
            ):
                update(
                    tx,
                    "source_state",
                    session_id,
                    source_state,
                    resume_operation_id=str(op.operation_id),
                )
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

    outcome, replayed = repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="retry", target_id=operation_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    return {**outcome, "replayed": replayed}
