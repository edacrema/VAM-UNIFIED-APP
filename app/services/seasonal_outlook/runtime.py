"""Dependency container for Seasonal Outlook HITL 2.0 runtime."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from app.services.seasonal_outlook.storage_policy import SessionRepository
from app.shared.infrastructure.operation_runtime import now
from app.shared.llm.structured_types import ModelProvider
from app.shared.persistence.ports import ArtifactStore, CheckpointFactory


@dataclass(frozen=True)
class SeasonalRuntime:
    repository: SessionRepository
    artifacts: ArtifactStore
    checkpoints: CheckpointFactory
    executor: Any
    sources: dict[str, Any] = field(default_factory=dict)
    model: ModelProvider | None = None
    telemetry: Any = None
    clock: Callable[[], datetime] = now
