"""Real LangGraph human interrupt gated strictly on persisted domain source decisions."""

from __future__ import annotations

from typing import Any

from langgraph.types import interrupt

from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.source_schemas import SourceState
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.records import require, update


def resolve_context_failure(
    deps: MarketBulletinRuntime,
    context: OperationContext,
) -> str:
    """Interrupt on unresolved provider failure and accept only persisted domain resume authority."""
    state = SourceState.model_validate(
        deps.repository.read("source_state", context.session_id)
    )
    failed = {
        (o.outcome_id, o.revision)
        for o in state.outcomes
        if o.status == "failed"
    }
    acknowledged = {
        (a.outcome_id, a.outcome_revision)
        for a in state.acknowledged_failures
    }
    if failed and failed == acknowledged:
        return "continue_available"

    # Domain decision persisted by `decide_context_sources` is authoritative; arbitrary
    # LangGraph `Command(resume=...)` client payloads are ignored and rejected.
    if str(state.resume_operation_id) != str(context.operation_id):
        interrupt(
            {
                "kind": "source_decision",
                "failed_sources": [
                    {"outcome_id": str(oid), "revision": rev}
                    for oid, rev in sorted(failed, key=str)
                ],
                "actions": ["retry_failed", "continue_available"],
            }
        )
        state = SourceState.model_validate(
            deps.repository.read("source_state", context.session_id)
        )

    if (
        str(state.resume_operation_id) != str(context.operation_id)
        or not state.decision
    ):
        raise ValueError("A durable source decision is required")

    decision = state.decision

    def clear(tx: Any, op: Any, session: Any) -> None:
        current = require(tx, "source_state", context.session_id)
        update(
            tx,
            "source_state",
            context.session_id,
            current,
            resume_operation_id=None,
            decision=None,
        )

    context.publish(clear)
    return decision
