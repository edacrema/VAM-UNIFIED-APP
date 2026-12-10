"""Preparation-time source state and attempt tracking schemas for HITL Market Bulletin."""

from __future__ import annotations

from uuid import UUID

from pydantic import AwareDatetime, Field

from app.services.market_monitor.hitl.schemas import (
    AcknowledgedFailure,
    PublicSourceOutcome,
    SourceOutcome,
    SourceRecord,
    to_public_source_outcomes,
)
from app.shared.types import Record, RevisionNumber


class SourceState(Record):
    session_id: UUID
    revision: RevisionNumber = 0
    outcomes: tuple[SourceOutcome, ...] = ()
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    retry_providers: tuple[str, ...] = ()
    resume_operation_id: UUID | None = None
    decision: str | None = None
    assessment_only: bool = False
    attempt_counters: dict[str, int] = Field(default_factory=dict)


class PublicSourceState(Record):
    """Browser-safe source state view (strictly free of article `ArtifactRef`s or raw text)."""

    session_id: UUID
    revision: RevisionNumber = 0
    outcomes: tuple[PublicSourceOutcome, ...] = ()
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    retry_providers: tuple[str, ...] = ()
    resume_operation_id: UUID | None = None
    decision: str | None = None
    assessment_only: bool = False


def to_public_source_state(state: SourceState) -> PublicSourceState:
    return PublicSourceState(
        session_id=state.session_id,
        revision=state.revision,
        outcomes=to_public_source_outcomes(state.outcomes),
        acknowledged_failures=state.acknowledged_failures,
        retry_providers=state.retry_providers,
        resume_operation_id=state.resume_operation_id,
        decision=state.decision,
        assessment_only=state.assessment_only,
    )


class SourceAttempt(Record):
    session_id: UUID
    attempt_id: UUID
    revision: RevisionNumber = 0
    provider: str
    attempt: int = Field(ge=1)
    operation_id: UUID
    started_at: AwareDatetime
    completed_at: AwareDatetime | None = None
    status: str = "running"
    diagnostic_code: str | None = None
    recoverable_sources: tuple[SourceRecord, ...] = ()
