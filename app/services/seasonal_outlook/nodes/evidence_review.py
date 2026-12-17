"""Iterative Map Evidence HITL gate (`evidence_review`) using a real LangGraph `interrupt()`."""

from __future__ import annotations

from typing import Any

from langgraph.types import interrupt

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import require, update


def _authorized_decision(
    ev_state: dict[str, Any],
    operation_id: str,
) -> str | None:
    pending_action = ev_state.get("pending_action")
    if (
        pending_action in {"feedback", "confirm"}
        and str(ev_state.get("pending_operation_id") or "") == str(operation_id)
    ):
        return str(pending_action)
    return None


def evidence_review_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    """Pause at map evidence review gate until analyst submits persisted `feedback` or `confirm`."""
    ev_state = deps.repository.read("evidence_state", context.session_id) or {}
    sess = deps.repository.read("sessions", context.session_id) or {}
    latest_version = int(
        sess.get("latest_evidence_version") or state.get("latest_version") or 2
    )
    decision = _authorized_decision(ev_state, str(context.operation_id))

    if decision is not None:
        return {
            "session_id": str(context.session_id),
            "latest_version": latest_version,
            "decision": decision,
            "resume": None,
        }

    if ev_state.get("pending_action") is not None:
        raise StorageConflict("stale_review_resume")

    if sess.get("status") != s.SessionStatus.AWAITING_EVIDENCE_REVIEW.value:
        # Transition session and preparation to awaiting_evidence_review before interrupting.
        def _mark_awaiting(
            tx: Any, _op: dict[str, Any], session: dict[str, Any]
        ) -> None:
            prep = require(tx, "preparation", context.session_id)
            cur_ev = require(tx, "evidence_state", context.session_id)
            update(
                tx,
                "preparation",
                context.session_id,
                prep,
                status="awaiting_evidence_review",
                latest_evidence_version=latest_version,
            )
            update(
                tx,
                "evidence_state",
                context.session_id,
                cur_ev,
                latest_version=latest_version,
            )
            actions = (
                ["evidence_feedback", "confirm_evidence"]
                if prep.get("draft_eligible", True)
                else ["evidence_feedback"]
            )
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status=s.SessionStatus.AWAITING_EVIDENCE_REVIEW.value,
                latest_evidence_version=latest_version,
                available_actions=actions,
                updated_at=deps.clock().isoformat(),
            )

        context.publish(_mark_awaiting)

    resumed = interrupt(
        {
            "session_id": str(context.session_id),
            "latest_version": latest_version,
            "status": s.SessionStatus.AWAITING_EVIDENCE_REVIEW.value,
        }
    )

    # Zero-trust resume check: persisted domain state in Repository is sole authority.
    ev_state = deps.repository.read("evidence_state", context.session_id) or {}
    decision = _authorized_decision(ev_state, str(context.operation_id))
    if (
        decision is None
        or not isinstance(resumed, dict)
        or resumed.get("action") != decision
        or str(resumed.get("operation_id") or "") != str(context.operation_id)
    ):
        raise StorageConflict("stale_review_resume")

    return {
        "session_id": str(context.session_id),
        "latest_version": latest_version,
        "decision": decision,
        "resume": None,
    }
