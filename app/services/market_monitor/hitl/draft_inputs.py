"""Typed single-unit structured prompt inputs for HITL Market Bulletin."""

from __future__ import annotations

from datetime import date
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, JsonValue, model_validator

from app.services.market_monitor.hitl.schemas import (
    AssessmentPeriod,
    Nonempty,
    OptionalModuleId,
    ReportLanguage,
    RevisionRef,
    UnitKind,
)
from app.shared.documents.rich_text.schema import CanonicalDocument, SafeUrl
from app.shared.types import ArtifactRef, Record, Sha256


class PromptSourceCitation(Record):
    source_id: UUID
    label: str = Field(pattern=r"^S[1-9][0-9]*$")
    title: str = Field(min_length=1, max_length=1000)
    url: SafeUrl | None = None


class PromptSourceRecord(Record):
    source_id: UUID
    provider: Literal["seerist", "reliefweb"]
    provider_document_id: Nonempty
    title: Nonempty
    url: SafeUrl | None = None
    published_date: date | None = None
    retrieved_at: AwareDatetime
    event_period: AssessmentPeriod | None = None
    quality: Literal["full_text", "metadata_only"]
    article: ArtifactRef | None = None
    material_key: Sha256 | None = None
    quality_limitations: tuple[str, ...] = ()

    @model_validator(mode="after")
    def text_quality(self) -> PromptSourceRecord:
        if self.quality == "full_text" and self.article is None:
            raise ValueError("Full-text source requires stored article content")
        return self


class UnitInput(Record):
    unit_id: UUID
    section_id: Nonempty
    kind: UnitKind
    title: Nonempty
    module_id: OptionalModuleId | None = None
    scope_instructions: tuple[str, ...] = ()


class ConfirmedInput(Record):
    unit_id: UUID
    section_id: Nonempty
    kind: UnitKind
    title: Nonempty
    dependency: RevisionRef
    document: CanonicalDocument
    markdown: str


class RewriteInput(Record):
    document: CanonicalDocument
    comment: str = Field(min_length=1, max_length=10_000)
    submitted_revision_id: UUID
    previous_revision_id: UUID | None = None


class ArticleInput(Record):
    source: PromptSourceRecord
    untrusted_article_text: str | None = None


class DraftInput(Record):
    unit: UnitInput
    evidence_version_id: UUID
    country: Nonempty
    iso3: Nonempty
    time_period: Nonempty
    report_month_localized: Nonempty
    language: ReportLanguage
    locale: Nonempty
    currency_code: Nonempty
    retrieval_period: AssessmentPeriod
    quantitative_evidence: dict[str, JsonValue]
    analytical_constraints_sha256: Sha256
    citations: tuple[PromptSourceCitation, ...] = ()
    limitations: tuple[str, ...] = ()
    earlier_confirmed_narrative: tuple[ConfirmedInput, ...] = ()
    template_version: Nonempty
    packaging_policy: Nonempty
    context_policy: Literal["integrated-drafting-v1"] = "integrated-drafting-v1"
    sources: tuple[ArticleInput, ...] = ()
    confirmed_body_revision_vector: tuple[RevisionRef, ...] | None = None
    rewrite_input: RewriteInput | None = None

    @model_validator(mode="after")
    def highlights_source_boundary(self) -> DraftInput:
        if self.unit.kind == "highlights":
            if self.sources:
                raise ValueError(
                    "Highlights prompt input must omit raw external article sources"
                )
            if self.confirmed_body_revision_vector is None:
                raise ValueError(
                    "Highlights prompt input requires confirmed_body_revision_vector"
                )
        return self
