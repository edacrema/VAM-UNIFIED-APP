"""Structured outputs and complete source/passage coverage, before evidence freeze."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from app.services.mfi_drafter.schemas import ContextFinding, ModelSettingsSnapshot
from app.shared.llm.diagnostics import ModelFailureDiagnostic
from app.shared.types import ArtifactRef, Record, RevisionNumber, Sha256


class ContextOutput(Record):
    findings: tuple[ContextFinding, ...] = Field(default=(), max_length=100)


class ContextConfiguration(Record):
    version: Literal["context-config-v1"] = "context-config-v1"
    template_version: Literal["mfi-context-v1"] = "mfi-context-v1"
    max_input_characters: int = Field(default=80_000, ge=10_000, le=1_200_000)
    max_input_tokens: int = Field(default=20_000, ge=10_000, le=250_000)
    max_output_tokens: int = Field(default=4096, ge=512, le=65_536)
    segment_characters: int = Field(default=8000, ge=256, le=32_000)
    max_batches: int = Field(default=128, ge=1, le=128)
    max_findings: int = Field(default=512, ge=1, le=1000)
    timeout_seconds: int = Field(default=60, ge=1, le=120)
    attempts_per_batch: Literal[2] = 2


class ContextSegment(Record):
    source_id: UUID
    start: int = Field(ge=0)
    end: int = Field(gt=0)
    text_sha256: Sha256


class ContextBatch(Record):
    batch_id: UUID
    segments: tuple[ContextSegment, ...] = Field(min_length=1)
    request: ArtifactRef
    input_sha256: Sha256


class ContextPlan(Record):
    session_id: UUID
    snapshot_sha256: Sha256
    configuration: ContextConfiguration
    batches: tuple[ContextBatch, ...]
    full_text_source_ids: tuple[UUID, ...]
    metadata_only_source_ids: tuple[UUID, ...]

    @model_validator(mode="after")
    def coverage(self):
        if {s.source_id for b in self.batches for s in b.segments} != set(
            self.full_text_source_ids
        ):
            raise ValueError("Plan must cover every usable source")
        if set(self.full_text_source_ids) & set(self.metadata_only_source_ids) or len(
            {b.batch_id for b in self.batches}
        ) != len(self.batches):
            raise ValueError("Plan requires distinct batches and source quality groups")
        return self


class ContextResult(Record):
    session_id: UUID
    result_id: UUID
    snapshot_sha256: Sha256
    configuration: ContextConfiguration
    plan: ArtifactRef
    findings: tuple[ContextFinding, ...]
    completed_batch_ids: tuple[UUID, ...]
    covered_source_ids: tuple[UUID, ...]
    metadata_only_source_ids: tuple[UUID, ...]
    exclusions: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()
    mode: Literal["analyzed", "no_articles", "metadata_only", "assessment_only"]

    @model_validator(mode="after")
    def coverage(self):
        if (self.mode == "analyzed") != bool(self.completed_batch_ids) or (
            self.mode == "analyzed"
        ) != bool(self.covered_source_ids):
            raise ValueError(
                "Analyzed result requires completed coverage; absent text has no covered sources"
            )
        if self.mode == "metadata_only" and not self.metadata_only_source_ids:
            raise ValueError("Metadata-only result needs explicit metadata entries")
        return self


class ContextStatus(Record):
    session_id: UUID
    revision: RevisionNumber = 0
    status: Literal[
        "pending", "running", "succeeded", "limited", "failed", "unavailable", "integrated_drafting"
    ] = "pending"
    plan: ArtifactRef | None = None
    result: ArtifactRef | None = None
    completed_batch_ids: tuple[UUID, ...] = ()
    failure_code: str | None = None
    result_summary: ContextResult | None = None


class PublicContextStatus(Record):
    session_id: UUID
    revision: RevisionNumber = 0
    status: Literal[
        "pending", "running", "succeeded", "limited", "failed", "unavailable", "integrated_drafting"
    ] = "pending"
    failure_code: str | None = None


class ContextCall(Record):
    failure_diagnostic: ModelFailureDiagnostic | None = None
    session_id: UUID
    revision: RevisionNumber = 0
    call_id: UUID
    operation_id: UUID
    batch_id: UUID
    snapshot_sha256: Sha256
    template_version: str
    configuration: ContextConfiguration
    model_settings: ModelSettingsSnapshot
    request: ArtifactRef
    request_fingerprint: Sha256
    attempt: int = Field(ge=1, le=2)
    status: Literal["running", "succeeded", "failed", "uncertain"]
    started_at: AwareDatetime
    completed_at: AwareDatetime | None = None
    response: ArtifactRef | None = None
    failure_code: str | None = None
    retry_of: UUID | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    latency_ms: int | None = None
    finish_reason: str | None = None
