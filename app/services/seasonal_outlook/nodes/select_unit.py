"""Select the next pending/active `ReviewUnit` or transition session to `review_complete`."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.records import record, require, update


def select_unit_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    _ = state
    sess = s.ReportSession.model_validate(
        deps.repository.read("sessions", context.session_id)
    )
    selected_id: str | None = None
    for uid in sess.ordered_unit_ids:
        unit = s.ReviewUnit.model_validate(deps.repository.read("units", uid))
        if unit.status != s.UnitStatus.CONFIRMED:
            selected_id = str(uid)
            break

    if selected_id is None:

        def _mark_complete(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> None:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status=s.SessionStatus.QUEUE_COMPLETE.value,
                active_unit_id=None,
                available_actions=["assemble_report", "reopen_unit"],
                updated_at=deps.clock().isoformat(),
            )

        context.publish(_mark_complete)
        return {"session_id": str(context.session_id), "unit_id": None, "resume": None}

    unit_now = s.ReviewUnit.model_validate(deps.repository.read("units", selected_id))
    if unit_now.status == s.UnitStatus.PENDING:

        def _mark_drafting(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> None:
            cur_u = require(tx, "units", selected_id)
            update(tx, "units", selected_id, cur_u, status=s.UnitStatus.DRAFTING.value)
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status=s.SessionStatus.DRAFTING.value,
                active_unit_id=selected_id,
                updated_at=deps.clock().isoformat(),
            )

        context.publish(_mark_drafting)

    return {"session_id": str(context.session_id), "unit_id": selected_id, "resume": None}
