"""Verify frozen `EvidenceManifest` and isolated report inputs before `draft_unit`."""

from __future__ import annotations

from typing import Any

from app.services.seasonal_outlook.drafting import build_isolated_report_state
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science import report_contract as rc
from app.shared.infrastructure.operation_runtime import OperationContext


def assemble_unit_prompt_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    report_state, _manifest = build_isolated_report_state(deps, str(context.session_id))
    # Pre-verify dynamic schema construction before entering the 3-stage LLM chain.
    rc.draft_schema(report_state)
    return {
        "session_id": str(context.session_id),
        "unit_id": state["unit_id"],
        "prompt_ready": True,
    }
