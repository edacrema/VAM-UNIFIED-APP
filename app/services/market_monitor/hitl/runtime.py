"""Explicit application dependencies for the HITL Market Bulletin service."""

from __future__ import annotations

from dataclasses import dataclass

from app.services.market_monitor.hitl.ports import (
    BasketStorePort,
    FxFallbackPort,
    PriceDataPort,
)
from app.services.market_monitor.hitl.storage_policy import SessionRepository
from app.shared.infrastructure.execution import OperationExecutor
from app.shared.infrastructure.telemetry import Telemetry
from app.shared.llm.structured_types import ModelProvider
from app.shared.persistence.ports import ArtifactStore, CheckpointFactory


@dataclass(frozen=True)
class MarketBulletinRuntime:
    repository: SessionRepository
    artifacts: ArtifactStore
    checkpoints: CheckpointFactory
    executor: OperationExecutor
    sources: dict
    price_data: PriceDataPort
    baskets: BasketStorePort
    fx_fallback: FxFallbackPort | None = None
    model: ModelProvider | None = None
    telemetry: Telemetry | None = None
