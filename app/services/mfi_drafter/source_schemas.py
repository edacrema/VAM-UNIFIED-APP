"""Preparation-time source reads, independent of any frozen manifest."""

from uuid import UUID

from pydantic import AwareDatetime, Field

from app.services.mfi_drafter.schemas import AcknowledgedFailure, SourceOutcome, SourceRecord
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


class ArticleList(Record):
    articles: tuple[SourceRecord, ...]
    next_cursor: int | None = None


class ArticleDetail(Record):
    source: SourceRecord
    content: str | None
    duplicate_source_ids: tuple[UUID, ...] = ()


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
