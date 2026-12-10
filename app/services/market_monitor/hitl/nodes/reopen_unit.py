"""Restore a confirmed section for editing without preparation or model generation."""

from __future__ import annotations

from app.services.market_monitor.hitl.review_flow import reopen
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def reopen_unit(deps: MarketBulletinRuntime, context: OperationContext) -> str:
    return reopen(deps, context)
