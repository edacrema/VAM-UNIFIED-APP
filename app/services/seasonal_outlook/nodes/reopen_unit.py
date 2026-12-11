"""Reopen a previously confirmed `ReviewUnit` back into `human_review`."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook.revisions import reopen_confirmed_unit
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def reopen_unit_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    resume = state.get("resume") or {}
    unit_id = str(resume.get("unit_id") or state.get("unit_id") or "")
    if not unit_id:
        op_rec = deps.repository.read("operations", context.operation_id) or {}
        unit_id = str(op_rec.get("unit_id") or "")
    reopen_confirmed_unit(deps, context, unit_id)
    return {
        "session_id": str(context.session_id),
        "unit_id": unit_id,
        "resume": None,
    }
