"""Explicit application dependencies for the MFI service."""

from dataclasses import dataclass

from app.services.mfi_drafter.storage_policy import SessionRepository
from app.shared.infrastructure.execution import OperationExecutor
from app.shared.infrastructure.telemetry import Telemetry
from app.shared.llm.structured_types import ModelProvider
from app.shared.persistence.ports import ArtifactStore, CheckpointFactory


@dataclass(frozen=True)
class MfiRuntime:
    repository: SessionRepository
    artifacts: ArtifactStore
    checkpoints: CheckpointFactory
    executor: OperationExecutor
    sources: dict
    model: ModelProvider | None = None
    telemetry: Telemetry | None = None
