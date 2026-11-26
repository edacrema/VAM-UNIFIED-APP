"""Typed single-unit prompt inputs; no provider or substantive prompt instructions."""

from typing import Literal
from uuid import UUID

from app.services.mfi_drafter.schemas import (
    AssessmentPeriod,
    ContextFinding,
    RevisionRef,
    SourceRecord,
)
from app.shared.documents.rich_text.schema import CanonicalDocument, SourceCitation
from app.shared.types import Record, Sha256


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
    source: SourceRecord
    untrusted_article_text: str | None


class DraftInput(Record):
    unit: UnitInput
    evidence_version_id: UUID
    country: str
    assessment_period: AssessmentPeriod
    quantitative_evidence: dict
    analytical_constraints_sha256: Sha256
    findings: tuple[ContextFinding, ...]
    citations: tuple[SourceCitation, ...]
    limitations: tuple[str, ...]
    earlier_confirmed_narrative: tuple[ConfirmedInput, ...]
    template_version: str
    packaging_policy: str
    context_policy: Literal["preanalysis-v1", "integrated-drafting-v1"] = "preanalysis-v1"
    sources: tuple[ArticleInput, ...] = ()
    confirmed_body_revision_vector: tuple[RevisionRef, ...] | None = None
    rewrite_input: RewriteInput | None = None
