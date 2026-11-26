"""Real human interrupt, containing no retrieval or model work on resume."""

from langgraph.types import interrupt

from app.services.mfi_drafter.source_schemas import SourceState
from app.shared.persistence.records import require, update


def resolve_context_failure(deps, context):
    state = SourceState.model_validate(deps.repository.read("source_state", context.session_id))
    failed = {(o.outcome_id, o.revision) for o in state.outcomes if o.status == "failed"}
    acknowledged = {(a.outcome_id, a.outcome_revision) for a in state.acknowledged_failures}
    if failed and failed == acknowledged:
        return "continue_available"
    # Domain decision, not arbitrary resume payload, is authoritative.
    if str(state.resume_operation_id) != context.operation_id:
        interrupt(
            {
                "kind": "source_decision",
                "failed_sources": [
                    {"outcome_id": str(i), "revision": rev} for i, rev in sorted(failed, key=str)
                ],
                "actions": ["retry_failed", "continue_available"],
            }
        )
        state = SourceState.model_validate(deps.repository.read("source_state", context.session_id))
    if str(state.resume_operation_id) != context.operation_id or not state.decision:
        raise ValueError("A durable source decision is required")

    def clear(tx, op, session):
        current = require(tx, "source_state", context.session_id)
        update(
            tx, "source_state", context.session_id, current, resume_operation_id=None, decision=None
        )

    context.publish(clear)
    return state.decision
