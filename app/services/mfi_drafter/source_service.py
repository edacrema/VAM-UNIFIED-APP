"""Source snapshot reads and atomic ledger/outbox decisions and upgrades."""

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.contracts import (
    command_hash,
    conflict,
    validate_expected,
    validate_source_decision,
)
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.revisions import new_operation
from app.services.mfi_drafter.source_schemas import (
    PublicSourceState,
    SourceState,
    to_public_source_state,
)
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require, update


def read_sources(deps, session_id):
    if deps.repository.read("sessions", session_id) is None:
        raise StorageConflict("record_not_found")
    state = SourceState.model_validate(
        deps.repository.read("source_state", session_id) or {"session_id": str(session_id)}
    )
    for source in articles(state):
        if source.article:
            deps.artifacts.read_verified(source.article)
    return state


def read_public_sources(deps, session_id) -> PublicSourceState:
    return to_public_source_state(read_sources(deps, session_id))


def articles(state):
    return tuple(source for outcome in state.outcomes for source in outcome.sources)


def decide(deps, session_id, command):
    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        state = SourceState.model_validate(require(tx, "source_state", session_id))
        validate_source_decision(command, session, state.outcomes)
        available = tuple(source.source_id for source in articles(state))
        acks = (
            tuple(
                s.AcknowledgedFailure(
                    outcome_id=o.outcome_id,
                    outcome_revision=o.revision,
                    request_id=command.request_id,
                    decided_at=now(),
                    available_source_ids=available,
                )
                for o in state.outcomes
                if o.status == "failed"
            )
            if command.decision == "continue_available"
            else ()
        )
        decision = {
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "decided_at": now().isoformat(),
            "actor": "analyst",
            "decision": command.decision,
            "failed_sources": [record(v) for v in command.failed_sources],
            "available_sources": [record(v) for v in articles(state)],
        }
        tx.put("source_decisions", command.request_id, decision, immutable=True)
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "status": s.SessionStatus.PREPARING,
                "available_actions": (),
            }
        )
        op = new_operation(
            revised, command.request_id, "context_retry", input_artifacts=(session.input,)
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        update(
            tx,
            "source_state",
            session_id,
            record(state),
            acknowledged_failures=[record(a) for a in acks],
            retry_providers=[o.provider for o in state.outcomes if o.status == "failed"]
            if not acks
            else [],
            assessment_only=bool(acks) and all(o.status == "failed" for o in state.outcomes),
            decision=command.decision,
            resume_operation_id=str(op.operation_id),
        )
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="source-decision", target_id=session_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def continue_preparation(deps, session_id, command):
    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        prepared = require(tx, "preparation", session_id)
        validate_expected(command, session)
        if (
            session.evidence_version_id
            or session.active_operation_id
            or session.status != "preparation_incomplete"
        ):
            conflict(
                "invalid_continuation", "Continue only an idle unfrozen analytical session", session
            )
        if prepared["analysis"] != "succeeded":
            conflict(
                "analysis_not_complete", "Retry the failed analytical operation first", session
            )
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "status": s.SessionStatus.PREPARING,
                "limitations": (),
            }
        )
        op = new_operation(
            revised, command.request_id, "preparation_continue", input_artifacts=(session.input,)
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        update(
            tx,
            "preparation",
            session_id,
            prepared,
            graph_namespace="mfi-preparation-v3",
            retrieval="pending",
            context_analysis="pending",
        )
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="continue-preparation", target_id=session_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result
