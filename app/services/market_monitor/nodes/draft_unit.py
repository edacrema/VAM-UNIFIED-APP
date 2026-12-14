"""Execute crash-safe structured LLM drafting via the shared neutral structured facade."""

from __future__ import annotations

from app.services.market_monitor.drafting import draft
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def draft_unit(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    draft(deps, context)
