"""Source snapshot reads and atomic analyst source-failure decisions for HITL Market Bulletin."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl import schemas as s
from app.services.market_monitor.hitl.contracts import (
    command_hash,
    transition_session,
    validate_source_decision,
)
from app.services.market_monitor.hitl.preparation_service import new_operation
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.source_schemas import (
    PublicSourceState,
    SourceState,
    to_public_source_state,
)
from app.shared.infrastructure.operation_runtime import now
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require, update


def articles(state: SourceState) -> tuple[s.SourceRecord, ...]:
    """Return all accepted source snapshots in deterministic provider/page order."""
    return tuple(source for outcome in state.outcomes for source in outcome.sources)


def read_sources(
    deps: MarketBulletinRuntime,
    session_id: UUID | str,
) -> SourceState:
    """Server-only source read verifying every persisted `text/plain` article blob."""
    if deps.repository.read("sessions", session_id) is None:
        raise StorageConflict("record_not_found")
    stored = deps.repository.read("source_state", session_id) or {
        "session_id": str(session_id)
    }
    state = SourceState.model_validate(stored)
    for source in articles(state):
        if source.article is not None:
            deps.artifacts.read_verified(source.article)
    return state


def read_public_sources(
    deps: MarketBulletinRuntime,
    session_id: UUID | str,
) -> PublicSourceState:
    """Public metadata-only source read (never exposes article `ArtifactRef`s or raw text)."""
    return to_public_source_state(read_sources(deps, session_id))


def decide_context_sources(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: s.SourceDecisionCommand,
) -> s.AcceptedOperation:
    """Persist an analyst source-failure decision (`retry_failed` or `continue_available`) and enqueue `context_retry`."""

    def accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        state = SourceState.model_validate(require(tx, "source_state", session_id))
        validate_source_decision(command, session, state.outcomes)

        decided_at = now()
        available = tuple(source.source_id for source in articles(state))
        acks = (
            tuple(
                s.AcknowledgedFailure(
                    outcome_id=outcome.outcome_id,
                    outcome_revision=outcome.revision,
                    request_id=command.request_id,
                    decided_at=decided_at,
                    available_source_ids=available,
                )
                for outcome in state.outcomes
                if outcome.status == "failed"
            )
            if command.decision == "continue_available"
            else ()
        )
        decision_record = {
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "decided_at": decided_at.isoformat(),
            "actor": "analyst",
            "decision": command.decision,
            "failed_sources": [record(v) for v in command.failed_sources],
            "available_source_ids": [str(sid) for sid in available],
        }
        tx.put("source_decisions", command.request_id, decision_record, immutable=True)

        next_status = transition_session(session.status, command.decision)
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": decided_at,
                "status": next_status,
                "available_actions": (),
            }
        )
        op = new_operation(
            revised,
            command.request_id,
            "context_retry",
            input_artifacts=(session.scope_artifact, session.dataset_artifact),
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
            retry_providers=(
                [o.provider for o in state.outcomes if o.status == "failed"]
                if not acks
                else []
            ),
            assessment_only=(
                bool(acks) and all(o.status == "failed" for o in state.outcomes)
            ),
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
