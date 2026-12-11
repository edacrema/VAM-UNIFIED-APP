"""Human prose review gate (`human_review`) using a real LangGraph `interrupt()`."""

from __future__ import annotations

from typing import Any

from langgraph.types import interrupt

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict


def _authorized_action(
    review_rec: dict[str, Any] | None,
    operation_id: str,
) -> str | None:
    if not review_rec:
        return None
    pending_action = review_rec.get("pending_action")
    if (
        pending_action in {"confirm", "rewrite", "reopen"}
        and str(review_rec.get("pending_operation_id") or "") == str(operation_id)
    ):
        return str(pending_action)
    return None


def human_review_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    """Pause at a real LangGraph `interrupt` and reject any unpersisted `Command(resume=...)`."""
    unit_id = str(state.get("unit_id") or "")
    if not unit_id:
        sess = s.ReportSession.model_validate(
            deps.repository.read("sessions", context.session_id)
        )
        if sess.active_unit_id is not None:
            unit_id = str(sess.active_unit_id)
        elif sess.ordered_unit_ids:
            unit_id = str(sess.ordered_unit_ids[0])

    review_rec = deps.repository.read("reviews", unit_id)
    if review_rec is None:
        raise StorageConflict("record_not_found")

    decision = _authorized_action(review_rec, str(context.operation_id))
    if decision is not None:
        return {
            "session_id": str(context.session_id),
            "unit_id": unit_id,
            "resume": {
                "action": decision,
                "unit_id": unit_id,
                "operation_id": str(context.operation_id),
            },
        }
    if review_rec.get("pending_action") is not None:
        raise StorageConflict("stale_review_resume")

    resumed = interrupt(
        {
            "session_id": str(context.session_id),
            "unit_id": unit_id,
            "review_id": str(review_rec.get("review_id") or ""),
            "status": s.SessionStatus.REVIEW.value,
        }
    )

    current = deps.repository.read("reviews", unit_id)
    decision = _authorized_action(current, str(context.operation_id))
    if (
        decision is None
        or not isinstance(resumed, dict)
        or resumed.get("action") != decision
        or str(resumed.get("operation_id") or "") != str(context.operation_id)
    ):
        raise StorageConflict("stale_review_resume")

    return {
        "session_id": str(context.session_id),
        "unit_id": unit_id,
        "resume": {
            "action": decision,
            "unit_id": unit_id,
            "operation_id": str(context.operation_id),
        },
    }
