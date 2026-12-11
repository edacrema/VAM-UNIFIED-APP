"""Execute the untouched 3-stage scientific prose chain (`draft -> report_review -> redraft`)."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook.drafting import execute_report_chain
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def draft_unit_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    execute_report_chain(deps, context)
    return {
        "session_id": str(context.session_id),
        "unit_id": state["unit_id"],
        "draft_ready": True,
    }
