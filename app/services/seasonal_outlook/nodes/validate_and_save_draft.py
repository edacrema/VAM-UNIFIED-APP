"""Validate candidate initial `redraft` or AI `rewrite` output and open pending `human_review`."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook.drafting import validate_and_publish_initial_draft
from app.services.seasonal_outlook.revisions import validate_and_publish_rewrite_draft
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def validate_and_save_draft_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    unit_id = str(state["unit_id"])
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    if op_rec.get("kind") == "rewrite":
        validate_and_publish_rewrite_draft(deps, context, unit_id)
    else:
        validate_and_publish_initial_draft(deps, context, unit_id)
    return {
        "session_id": str(context.session_id),
        "unit_id": unit_id,
        "resume": None,
    }
