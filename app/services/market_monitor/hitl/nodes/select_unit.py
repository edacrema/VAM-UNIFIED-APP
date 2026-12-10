"""Select the next unit in Market Bulletin bottom-up review order or finalize `review_complete`."""

from __future__ import annotations

from app.services.market_monitor.hitl.drafting import select
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def select_unit(deps: MarketBulletinRuntime, context: OperationContext) -> str | None:
    return select(deps, context)
