"""Typed single-unit prompt inputs; no provider or substantive prompt instructions."""

from datetime import date
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from app.services.mfi_drafter.schemas import (
    AssessmentPeriod,
    ContextFinding,
    Nonempty,
    RevisionRef,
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
    url: SafeUrl | None
    published_date: date | None
    retrieved_at: AwareDatetime
    event_period: AssessmentPeriod | None = None
    quality: Literal["full_text", "metadata_only"]
    article: ArtifactRef | None
    material_key: Sha256 | None = None
    quality_limitations: tuple[str, ...] = ()

    @model_validator(mode="after")
    def text_quality(self):
        if self.quality == "full_text" and self.article is None:
            raise ValueError("Full-text source requires stored article content")
        return self


class UnitInput(Record):
    unit_id: UUID
    kind: Literal["dimension", "market", "country_context", "executive_summary"]
    title: str
    dimension_id: str | None
    market_key: str | None
    scope_instructions: tuple[str, ...]


class ConfirmedInput(Record):
    dependency: RevisionRef
    document: CanonicalDocument
    markdown: str


class RewriteInput(Record):
    document: CanonicalDocument
    comment: str
    submitted_revision_id: UUID
    previous_revision_id: UUID


class ArticleInput(Record):
    source: PromptSourceRecord
    untrusted_article_text: str | None


class DraftInput(Record):
    unit: UnitInput
    evidence_version_id: UUID
    country: str
    assessment_period: AssessmentPeriod
    quantitative_evidence: dict
    analytical_constraints_sha256: Sha256
    findings: tuple[ContextFinding, ...]
    citations: tuple[PromptSourceCitation, ...]
    limitations: tuple[str, ...]
    earlier_confirmed_narrative: tuple[ConfirmedInput, ...]
    template_version: str
    packaging_policy: str
    context_policy: Literal["preanalysis-v1", "integrated-drafting-v1"] = "preanalysis-v1"
    sources: tuple[ArticleInput, ...] = ()
    confirmed_body_revision_vector: tuple[RevisionRef, ...] | None = None
    rewrite_input: RewriteInput | None = None
