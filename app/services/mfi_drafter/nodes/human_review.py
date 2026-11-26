"""Real human interrupt. No generation or save side effects on resume."""

from uuid import UUID

from langgraph.types import interrupt

from app.services.mfi_drafter.drafting import read_unit
from app.shared.persistence.ports import StorageConflict


def human_review(deps, context, unit_id):
    if deps.repository.read("full_review", context.session_id):
        return full_review(deps, context, unit_id)
    detail = read_unit(deps, UUID(context.session_id), UUID(unit_id))
    review = deps.repository.read("reviews", unit_id)
    if review["status"] == "accepted":
        return {"request_id": review["confirmation_request_id"], "review_id": review["review_id"]}
    resume = interrupt(
        {"type": "human_review", "review_id": str(detail.review_id), "unit_id": unit_id}
    )
    current = deps.repository.read("reviews", unit_id)
    if (
        not isinstance(resume, dict)
        or current["status"] != "accepted"
        or resume.get("request_id") != current.get("confirmation_request_id")
        or resume.get("review_id") != current["review_id"]
    ):
        raise StorageConflict("stale_review_resume")
    return resume


def full_review(deps, context, unit_id):
    from app.services.mfi_drafter.schemas import ReviewAction

    read_unit(deps, UUID(context.session_id), UUID(unit_id))

    def accepted(review):
        if review["status"] == "accepted":
            return {
                "schema_version": "1",
                "action": "confirm",
                "unit_id": unit_id,
                "request_id": review["confirmation_request_id"],
                "review_id": review["review_id"],
            }
        return review.get("action") if review["status"] == "action_accepted" else None

    review = deps.repository.read("reviews", unit_id)
    action = accepted(review)
    if action:
        return ReviewAction.model_validate(action).model_dump(mode="json")
    resume = interrupt(
        {"type": "human_review", "review_id": review["review_id"], "unit_id": unit_id}
    )
    current = deps.repository.read("reviews", unit_id)
    if resume != accepted(current):
        raise StorageConflict("stale_review_resume")
    return ReviewAction.model_validate(resume).model_dump(mode="json")
