"""Validate candidate draft, apply LLM-only locale number normalization, and open pending review."""

from __future__ import annotations

from app.services.market_monitor.hitl.drafting import publish_draft
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def validate_and_save_draft(
    deps: MarketBulletinRuntime,
    context: OperationContext,
) -> None:
    publish_draft(deps, context)
