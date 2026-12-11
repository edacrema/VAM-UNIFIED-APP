"""Execute isolated AI-assisted prose `rewrite` (`REWRITE_POLICY`) before `validate_and_save_draft`."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook.revisions import generate_ai_rewrite_candidate
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def rewrite_unit_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    unit_id = str(state["unit_id"])
    generate_ai_rewrite_candidate(deps, context, unit_id)
    return {
        "session_id": str(context.session_id),
        "unit_id": unit_id,
        "resume": None,
    }
