"""Commit analyst confirmation of the current `ReviewUnit`."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook.revisions import commit_confirmed_unit
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def commit_unit_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    unit_id = str(state["unit_id"])
    commit_confirmed_unit(deps, context, unit_id)
    return {
        "session_id": str(context.session_id),
        "unit_id": unit_id,
        "resume": None,
    }
