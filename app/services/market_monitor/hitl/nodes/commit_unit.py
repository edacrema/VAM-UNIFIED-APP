"""Reconcile the persisted confirmation commit without mutating domain confirmation state."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict


def commit_unit(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    unit_id: str | UUID,
    resume: dict[str, Any],
) -> None:
    unit_id_str = str(unit_id)
    review = deps.repository.read("reviews", unit_id_str)
    unit = deps.repository.read("units", unit_id_str)
    if (
        review is None
        or unit is None
        or review.get("status") != "accepted"
        or str(resume.get("request_id")) != str(review.get("confirmation_request_id"))
        or str(unit.get("confirmed_revision_id")) != str(review.get("confirmed_revision_id"))
    ):
        raise StorageConflict("confirmation_not_accepted")
    event = deps.repository.read("confirmations", review["confirmation_id"])
    if event is None or str(event.get("request_id")) != str(resume.get("request_id")):
        raise StorageConflict("confirmation_not_accepted")
