"""Re-assemble prompt with analyst rewrite input/comment and run structured LLM rewrite."""

from __future__ import annotations

from app.services.market_monitor.hitl.drafting import assemble, draft
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def rewrite_unit(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    assemble(deps, context)
    draft(deps, context)
