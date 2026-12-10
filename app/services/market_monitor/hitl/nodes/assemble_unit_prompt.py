"""Assemble and freeze the unit-scoped structured `ModelRequest` package."""

from __future__ import annotations

from app.services.market_monitor.hitl.drafting import assemble
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def assemble_unit_prompt(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    assemble(deps, context)
