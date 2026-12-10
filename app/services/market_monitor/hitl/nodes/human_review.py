"""Real LangGraph human review interrupt accepting strictly persisted domain authority."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from langgraph.types import interrupt

from app.services.market_monitor.hitl.drafting import read_unit
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import ReviewAction
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict


def _accepted_review_action(
    review: dict[str, Any] | None,
    unit_id: str,
) -> dict[str, Any] | None:
    if not review:
        return None
    if review.get("status") == "accepted":
        return ReviewAction(
            action="confirm",
            unit_id=UUID(str(unit_id)),
            request_id=UUID(str(review["confirmation_request_id"])),
            review_id=UUID(str(review["review_id"])),
        ).model_dump(mode="json")
    if review.get("status") == "action_accepted" and review.get("action") is not None:
        return ReviewAction.model_validate(review["action"]).model_dump(mode="json")
    return None


def human_review(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    unit_id: str | UUID,
) -> dict[str, Any]:
    """Pause at a real LangGraph `interrupt` and reject any unpersisted `Command(resume=...)`."""
    unit_id_str = str(unit_id)
    read_unit(deps, UUID(str(context.session_id)), UUID(unit_id_str))

    review = deps.repository.read("reviews", unit_id_str)
    if review is None:
        raise StorageConflict("record_not_found")
    persisted = _accepted_review_action(review, unit_id_str)
    if persisted is not None:
        return persisted

    resume = interrupt(
        {
            "type": "human_review",
            "review_id": str(review["review_id"]),
            "unit_id": unit_id_str,
        }
    )
    current = deps.repository.read("reviews", unit_id_str)
    expected = _accepted_review_action(current, unit_id_str)
    if not isinstance(resume, dict) or expected is None:
        raise StorageConflict("stale_review_resume")
    try:
        normalized_resume = ReviewAction.model_validate(resume).model_dump(mode="json")
    except ValueError as exc:
        raise StorageConflict("stale_review_resume") from exc
    if normalized_resume != expected:
        raise StorageConflict("stale_review_resume")
    return expected
