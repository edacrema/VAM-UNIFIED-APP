"""Version 1 domain records, session lifecycle, source, and frozen evidence contracts for HITL Market Bulletin."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, model_validator

from app.services.market_monitor.ports import (
    BasketVersionDTO,
    ExchangeRateFetchDTO,
    HistoricalFxFetchDTO,
    MonthlyPriceRowDTO,
)
from app.services.market_monitor.report_models import ReportDocument, SourceCitation
from app.shared.documents.rich_text.codec import content_hash, projections
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    SafeUrl,
)
from app.shared.documents.rich_text.warnings import ReviewerWarning
from app.shared.llm.diagnostics import BackendSlug, ModelFailureDiagnostic
from app.shared.types import ArtifactRef, Record, RevisionNumber, Sha256

Nonempty = Annotated[str, Field(min_length=1, max_length=1000)]

ReportLanguage = Literal["en", "fr", "es"]
RequestedLanguage = Literal["auto", "en", "fr", "es"]
OptionalModuleId = Literal[
    "exchange_rate",
    "fuel_energy",
    "livestock_animal_products",
    "labour_market",
]
CANONICAL_MODULE_ORDER: tuple[OptionalModuleId, ...] = (
    "exchange_rate",
    "fuel_energy",
    "livestock_animal_products",
    "labour_market",
)

UnitKind = Literal[
    "commodity_analysis",
    "regional_highlights",
    "exchange_rate",
    "fuel_energy",
    "livestock_animal_products",
    "labour_market",
    "market_overview",
    "highlights",
]

OperationKind = Literal[
    "prepare",
    "context_retry",
    "draft",
    "rewrite",
    "confirm",
    "reopen",
    "assemble",
    "export",
]

OperationStatus = Literal[
    "pending",
    "running",
    "awaiting_human",
    "succeeded",
    "failed",
    "uncertain",
    "obsolete",
]


class SessionStatus(StrEnum):
    PREPARING = "preparing"
    PREPARATION_INCOMPLETE = "preparation_incomplete"
    READY_FOR_DRAFTING = "ready_for_drafting"
    QUEUE_COMPLETE = "review_complete"
    CONTEXT_DECISION = "awaiting_context_decision"
    DRAFTING = "drafting"
    REVIEW = "awaiting_review"
    NEEDS_REVIEW = "needs_review"
    ASSEMBLING = "assembling"
    COMPLETED = "completed"
    FAILED = "operation_failed"


class UnitStatus(StrEnum):
    PENDING = "pending"
    DRAFTING = "drafting"
    REVIEW = "awaiting_review"
    CONFIRMED = "confirmed"
    NEEDS_REVIEW = "needs_review"
    FAILED = "failed"


class AssessmentPeriod(Record):
    start: date
    end: date

    @model_validator(mode="after")
    def ordered(self) -> AssessmentPeriod:
        if self.end < self.start:
            raise ValueError("Period end cannot precede start")
        return self


class Issue(Record):
    code: Nonempty
    message: Nonempty
    field: str | None = None
    severity: Literal["info", "warning", "error"] = "warning"


class ApiError(Record):
    code: Nonempty
    message: Nonempty
    request_id: UUID | None = None
    retryable: bool = False
    latest_session_revision: RevisionNumber | None = None
    latest_unit_revision: RevisionNumber | None = None
    issues: tuple[Issue, ...] = ()
    details: dict[str, JsonValue] = Field(default_factory=dict)


class ErrorResponse(Record):
    error: ApiError


class Command(Record):
    request_id: UUID
    expected_session_revision: RevisionNumber


class UnitCommand(Command):
    expected_unit_revision: RevisionNumber


class RevisionRef(Record):
    unit_id: UUID
    revision_id: UUID
    content_sha256: Sha256


class NumericalArtifact(Record):
    name: Nonempty
    label: Nonempty
    mime_type: Nonempty
    artifact: ArtifactRef


class PreparedFigure(Record):
    figure_id: Nonempty
    status: Literal["pending", "ready", "not_applicable", "failed"]
    image: ArtifactRef | None = None
    input_data: ArtifactRef | None = None
    metadata: ArtifactRef | None = None
    section_ids: tuple[str, ...] = ()
    unit_ids: tuple[UUID, ...] = ()
    units: str | None = None
    coverage: dict[str, JsonValue] = Field(default_factory=dict)
    reason: str | None = None

    @model_validator(mode="after")
    def coherent(self) -> PreparedFigure:
        if self.status == "ready" and not (self.image and self.input_data and self.metadata):
            raise ValueError("Ready figure needs verified bytes, exact input and metadata")
        if self.status in {"not_applicable", "failed"} and not self.reason:
            raise ValueError("Unavailable figure needs an explicit reason")
        return self


class AnalyticalPreparation(Record):
    session_id: UUID
    revision: RevisionNumber = 0
    validated_scope_id: UUID
    scope_sha256: Sha256
    status: Literal["pending", "running", "partial", "failed", "ready"] = "pending"
    analysis: Literal["pending", "succeeded", "failed"] = "pending"
    scope_artifact: ArtifactRef
    dataset_artifact: ArtifactRef
    profile: ArtifactRef | None = None
    basket_definitions_table: ArtifactRef | None = None
    figure_jobs: ArtifactRef | None = None
    selected_units: ArtifactRef | None = None
    numerical_tables: tuple[NumericalArtifact, ...] = ()
    figures: tuple[PreparedFigure, ...] = Field(default=(), max_length=100)
    configuration: dict[str, JsonValue] = Field(default_factory=dict)
    diagnostics: tuple[str, ...] = ()
    retrieval: Literal[
        "pending", "running", "succeeded", "awaiting_decision", "limited"
    ] = "pending"
    context_analysis: Literal[
        "pending", "integrated_drafting", "unavailable", "limited"
    ] = "pending"
    frozen_evidence_ready: bool = False
    graph_namespace: Literal["mb-preparation-v1"] = "mb-preparation-v1"


class FigureList(Record):
    figures: tuple[PreparedFigure, ...]
    next_cursor: int | None = None


class BasketItemPayload(Record):
    commodity_id: int
    weight_quantity: float = Field(gt=0)
    item_note: str | None = None


class BasketSavePayload(Record):
    basket_role: Literal["primary", "secondary"] | None = None
    basket_name: str | None = None
    short_description: str | None = None
    scope_type: Literal["national", "selected_regions"] = "national"
    regions: tuple[str, ...] = ()
    items: tuple[BasketItemPayload, ...] = ()
    change_note: str | None = None
    created_by_user_id: str | None = None


class ValidateScopeCommand(Record):
    """Two-step scope validation input (`previous_report_text` intentionally dropped)."""

    request_id: UUID
    country: Nonempty
    time_period: Nonempty
    language: RequestedLanguage = "auto"
    currency_code: str | None = None
    basket_version_id: str | None = None
    primary_basket_version_id: str | None = None
    include_secondary_basket: bool = True
    secondary_basket_version_id: str | None = None
    admin1_list: tuple[str, ...] = ()
    additional_commodity_ids: tuple[int, ...] = ()
    commodity_list: tuple[str, ...] = ()
    enabled_modules: tuple[OptionalModuleId, ...] = ()

    @model_validator(mode="after")
    def normalize_aliases(self) -> ValidateScopeCommand:
        legacy = (self.basket_version_id or "").strip() or None
        primary = (self.primary_basket_version_id or "").strip() or None
        if legacy and primary and legacy != primary:
            raise ValueError(
                "basket_version_id and primary_basket_version_id must reference the same primary basket version."
            )
        return self

    @property
    def effective_primary_basket_version_id(self) -> str | None:
        return (self.primary_basket_version_id or self.basket_version_id or "").strip() or None


class LockedBasketPreview(Record):
    role: Literal["primary", "secondary"]
    basket_version_id: Nonempty
    version_number: int = Field(ge=1)
    basket_name: Nonempty
    short_description: str | None = None
    scope_type: Literal["national", "selected_regions"]
    configured_regions: tuple[str, ...] = ()
    applicable_regions: tuple[str, ...] = ()
    component_commodity_ids: tuple[int, ...] = ()
    component_names: tuple[str, ...] = ()


class ModuleEligibilityPreview(Record):
    module_id: OptionalModuleId
    requested: bool
    status: Literal["eligible", "not_applicable", "disabled"]
    reason_code: str | None = None
    source: str | None = None
    limitation: str | None = None


class PriceGapSummary(Record):
    reference_month: Nonempty
    window_start: Nonempty
    window_end: Nonempty
    backfill_attempted: bool = False
    backfill_rows_fetched: int = 0
    soft_gap_commodities: tuple[str, ...] = ()


class CanonicalScopeSpec(Record):
    """Exact immutable scope fingerprint hashed into `scope_sha256`."""

    country: Nonempty
    iso3: Nonempty
    time_period: Nonempty
    language: ReportLanguage
    locale: Nonempty
    language_source: Nonempty
    currency_code: Nonempty
    currency_name: str | None = None
    cache_version_id: Nonempty
    primary_basket_version_id: Nonempty
    secondary_basket_included: bool
    secondary_basket_version_id: str | None = None
    admin1_regions: tuple[str, ...] = ()
    available_regions: tuple[str, ...] = ()
    basket_commodity_ids: tuple[int, ...] = ()
    additional_commodity_ids: tuple[int, ...] = ()
    resolved_commodity_ids: tuple[int, ...] = ()
    resolved_commodity_names: tuple[str, ...] = ()
    requested_modules: tuple[OptionalModuleId, ...] = ()
    eligible_modules: tuple[OptionalModuleId, ...] = ()


class ScopeValidationPreview(Record):
    validation_id: UUID
    valid: bool = True
    replayed: bool = False
    scope_sha256: Sha256
    country: Nonempty
    iso3: Nonempty
    time_period: Nonempty
    requested_language: RequestedLanguage
    resolved_language: ReportLanguage
    locale: Nonempty
    language_source: Nonempty
    currency_code: Nonempty
    currency_name: str | None = None
    cache_version_id: Nonempty
    primary_basket: LockedBasketPreview
    secondary_basket_included: bool
    secondary_basket: LockedBasketPreview | None = None
    admin1_regions: tuple[str, ...] = ()
    basket_commodity_ids: tuple[int, ...] = ()
    additional_commodity_ids: tuple[int, ...] = ()
    resolved_commodity_names: tuple[str, ...] = ()
    requested_modules: tuple[OptionalModuleId, ...] = ()
    eligible_modules: tuple[OptionalModuleId, ...] = ()
    module_evaluations: tuple[ModuleEligibilityPreview, ...] = ()
    price_gap_summary: PriceGapSummary
    warnings: tuple[Issue, ...] = ()
    limitations: tuple[str, ...] = ()


class FrozenMarketDataset(Record):
    """Immutable market-data snapshot resolved at `validate_scope` and stored in ArtifactStore."""

    scope: CanonicalScopeSpec
    scope_sha256: Sha256
    primary_basket: BasketVersionDTO
    secondary_basket: BasketVersionDTO | None = None
    commodity_catalog: tuple[dict[str, JsonValue], ...] = ()
    unit_conversions: dict[int, float] = Field(default_factory=dict)
    unit_names_by_id: dict[int, str] = Field(default_factory=dict)
    report_window_start: date
    report_window_end: date
    history_window_start: date
    history_window_end: date
    report_price_rows: tuple[MonthlyPriceRowDTO, ...] = ()
    history_price_rows: tuple[MonthlyPriceRowDTO, ...] = ()
    module_report_price_rows: tuple[MonthlyPriceRowDTO, ...] = ()
    module_history_price_rows: tuple[MonthlyPriceRowDTO, ...] = ()
    databridges_fx: ExchangeRateFetchDTO | None = None
    fallback_fx: HistoricalFxFetchDTO | None = None
    module_evaluations: tuple[ModuleEligibilityPreview, ...] = ()
    excluded_currencies: tuple[str, ...] = ()
    price_gap_report: dict[str, JsonValue] = Field(default_factory=dict)
    warnings: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()


class ValidatedScopeRecord(Record):
    validation_id: UUID
    scope_sha256: Sha256
    preview: ScopeValidationPreview
    scope_artifact: ArtifactRef
    dataset_artifact: ArtifactRef
    created_at: AwareDatetime


class CreateSessionCommand(Record):
    request_id: UUID
    validated_scope_id: UUID
    scope_sha256: Sha256
    report_title: str | None = Field(default=None, max_length=200)


class ReportSession(Record):
    session_id: UUID
    revision: RevisionNumber
    created_at: AwareDatetime
    updated_at: AwareDatetime
    validated_scope_id: UUID
    scope_sha256: Sha256
    country: Nonempty
    iso3: Nonempty
    time_period: Nonempty
    language: ReportLanguage
    locale: Nonempty
    currency_code: Nonempty
    currency_name: str | None = None
    primary_basket_version_id: Nonempty
    secondary_basket_included: bool
    secondary_basket_version_id: str | None = None
    requested_modules: tuple[OptionalModuleId, ...] = ()
    eligible_modules: tuple[OptionalModuleId, ...] = ()
    retrieval_period: AssessmentPeriod
    scope_artifact: ArtifactRef
    dataset_artifact: ArtifactRef
    report_title: str | None = Field(default=None, max_length=200)
    configuration_version: Nonempty
    analytical_version: Nonempty
    prompt_version: Nonempty
    evidence_version_id: UUID | None = None
    ordered_unit_ids: tuple[UUID, ...] = ()
    active_unit_id: UUID | None = None
    status: SessionStatus
    active_operation_id: UUID | None = None
    limitations: tuple[str, ...] = ()
    current_report_snapshot_id: UUID | None = None
    available_actions: tuple[str, ...] = ()

    @model_validator(mode="after")
    def coherent(self) -> ReportSession:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at precedes created_at")
        if len(set(self.ordered_unit_ids)) != len(self.ordered_unit_ids):
            raise ValueError("Review queue has duplicate unit identities")
        if self.active_unit_id is not None and self.active_unit_id not in self.ordered_unit_ids:
            raise ValueError("Active unit is outside the session queue")
        if self.status == SessionStatus.COMPLETED and self.current_report_snapshot_id is None:
            raise ValueError("Completed session requires a report snapshot")
        if self.status == SessionStatus.DRAFTING and (
            not self.evidence_version_id
            or not self.active_unit_id
            or not self.active_operation_id
        ):
            raise ValueError("Drafting requires frozen evidence, active unit and operation")
        return self


class PlannedUnitDescriptor(Record):
    section_id: Nonempty
    unit_id: UUID | None = None
    kind: UnitKind
    title: Nonempty
    module_id: OptionalModuleId | None = None
    drafting_position: int = Field(ge=0)
    document_position: int = Field(ge=0)
    figure_ids: tuple[str, ...] = ()
    upstream_section_ids: tuple[str, ...] = ()
    scope_instructions: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_module_field(self) -> PlannedUnitDescriptor:
        is_module = self.kind in CANONICAL_MODULE_ORDER
        if is_module and self.module_id != self.kind:
            raise ValueError("Optional-module unit must carry matching module_id")
        if not is_module and self.module_id is not None:
            raise ValueError("Core section unit must not carry module_id")
        return self


class ReviewUnit(Record):
    session_id: UUID
    unit_id: UUID
    revision: RevisionNumber
    section_id: Nonempty
    kind: UnitKind
    title: Nonempty
    module_id: OptionalModuleId | None = None
    drafting_position: int = Field(ge=0)
    document_position: int = Field(ge=0)
    scope_instructions: tuple[str, ...] = ()
    status: UnitStatus
    working_revision_id: UUID | None = None
    confirmed_revision_id: UUID | None = None
    evidence_version_id: UUID
    dependencies: tuple[RevisionRef, ...] = ()
    dependency_tracking_complete: bool = False
    invalidation_reasons: tuple[str, ...] = ()
    history_revision_ids: tuple[UUID, ...] = ()
    evidence_artifact_ids: tuple[UUID, ...] = ()
    figure_ids: tuple[str, ...] = ()
    working_comment: str = Field(default="", max_length=10_000)
    summary_refresh_required: bool = False

    @model_validator(mode="after")
    def coherent(self) -> ReviewUnit:
        is_module = self.kind in CANONICAL_MODULE_ORDER
        if is_module and self.module_id != self.kind:
            raise ValueError("Optional-module ReviewUnit must carry matching module_id")
        if not is_module and self.module_id is not None:
            raise ValueError("Core ReviewUnit must not carry module_id")
        if self.status == UnitStatus.CONFIRMED and not self.confirmed_revision_id:
            raise ValueError("Confirmed unit requires an immutable confirmed revision")
        if (
            self.status in {UnitStatus.REVIEW, UnitStatus.NEEDS_REVIEW}
            and not self.working_revision_id
        ):
            raise ValueError("Review requires working text")
        dep_ids = [d.unit_id for d in self.dependencies]
        if self.unit_id in dep_ids or len(dep_ids) != len(set(dep_ids)):
            raise ValueError("Narrative dependencies must be distinct upstream units")
        return self


class SourceRecord(Record):
    """Server-only source snapshot; `article` (`text/plain`) is never exposed publicly."""

    source_id: UUID
    provider: Literal["seerist", "reliefweb"]
    provider_document_id: Nonempty
    title: Nonempty
    source: Nonempty = "ReliefWeb"
    url: SafeUrl | None = None
    published_date: date | None = None
    retrieved_at: AwareDatetime
    event_period: AssessmentPeriod | None = None
    quality: Literal["full_text", "metadata_only"]
    article: ArtifactRef | None = None
    material_key: Sha256 | None = None
    quality_limitations: tuple[str, ...] = ()

    @model_validator(mode="after")
    def text_quality(self) -> SourceRecord:
        if self.quality == "full_text" and self.article is None:
            raise ValueError("Full-text source requires stored article content")
        if self.quality == "metadata_only" and self.article is not None:
            raise ValueError("Metadata-only source must not carry an article artifact")
        return self


class PublicSource(Record):
    """Public metadata-only source card (strictly no raw article text or ArtifactRef)."""

    source_id: UUID
    label: str = Field(pattern=r"^S[1-9][0-9]*$")
    provider: Literal["seerist", "reliefweb"]
    title: Nonempty
    source: Nonempty
    published_date: date | None = None
    url: SafeUrl | None = None


class SourceOutcome(Record):
    outcome_id: UUID
    revision: RevisionNumber
    provider: Literal["seerist", "reliefweb"]
    status: Literal["succeeded", "no_results", "failed"]
    request_scope: Nonempty
    attempt: int = Field(ge=1)
    completed_at: AwareDatetime
    sources: tuple[SourceRecord, ...] = ()
    diagnostic_code: str | None = None
    attempt_id: UUID | None = None
    configuration: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def outcome(self) -> SourceOutcome:
        if self.status == "succeeded" and not self.sources:
            raise ValueError("Empty successful retrieval must be no_results")
        if self.status in {"no_results", "failed"} and self.sources:
            raise ValueError("Only succeeded outcomes contain accepted source snapshots")
        if (self.status == "failed") != (self.diagnostic_code is not None):
            raise ValueError("Failure requires a diagnostic code; empty success is not failure")
        if any(s.provider != self.provider for s in self.sources):
            raise ValueError("Source provider does not match outcome provider")
        return self


class PublicSourceOutcome(Record):
    outcome_id: UUID
    revision: RevisionNumber
    provider: Literal["seerist", "reliefweb"]
    status: Literal["succeeded", "no_results", "failed"]
    attempt: int = Field(ge=1)
    completed_at: AwareDatetime
    sources: tuple[PublicSource, ...] = ()
    diagnostic_code: str | None = None


class AcknowledgedFailure(Record):
    outcome_id: UUID
    outcome_revision: RevisionNumber
    request_id: UUID
    actor: Literal["analyst"] = "analyst"
    decided_at: AwareDatetime
    decision: Literal["continue_available"] = "continue_available"
    available_source_ids: tuple[UUID, ...]


class FailedSourceVersion(Record):
    outcome_id: UUID
    revision: RevisionNumber


class SourceDecisionCommand(Command):
    decision: Literal["retry_failed", "continue_available"]
    failed_sources: tuple[FailedSourceVersion, ...] = Field(min_length=1)


class RetryOperationCommand(Command):
    expected_operation_attempt: int = Field(ge=1)


class PreparationChecks(Record):
    analysis_complete: bool
    basket_table_complete: bool
    numerical_tables_complete: bool
    sources_resolved: bool
    context_complete: bool
    applicable_figures_complete: bool
    artifacts_verified: bool


class FigureEvidence(Record):
    figure_id: Nonempty
    status: Literal["ready", "not_applicable"]
    image: ArtifactRef | None = None
    input_data: ArtifactRef | None = None
    metadata: ArtifactRef | None = None
    section_ids: tuple[str, ...] = ()
    reason: str | None = None

    @model_validator(mode="after")
    def applicability(self) -> FigureEvidence:
        if self.status == "ready" and (self.image is None or self.input_data is None):
            raise ValueError("Ready figure requires image and exact input data")
        if self.status == "not_applicable" and (not self.reason or self.image is not None):
            raise ValueError("Not applicable figure requires a reason and no image")
        return self


class RelevanceMapping(Record):
    unit_id: UUID
    source_ids: tuple[UUID, ...] = ()
    figure_ids: tuple[str, ...] = ()
    artifact_ids: tuple[UUID, ...] = ()


class PublicRelevanceMapping(Record):
    unit_id: UUID
    source_ids: tuple[UUID, ...] = ()
    figure_ids: tuple[str, ...] = ()
    artifact_ids: tuple[UUID, ...] = ()


class EvidenceManifest(Record):
    evidence_version_id: UUID
    session_id: UUID
    created_at: AwareDatetime
    validated_scope_id: UUID
    scope_sha256: Sha256
    analytical_constraints_sha256: Sha256
    analytical_profile: ArtifactRef
    basket_definitions_table: ArtifactRef
    analytical_version: Nonempty
    source_outcomes: tuple[SourceOutcome, ...]
    figures: tuple[FigureEvidence, ...] = ()
    numerical_tables: tuple[NumericalArtifact, ...] = ()
    relevance: tuple[RelevanceMapping, ...] = ()
    preparation: PreparationChecks
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    citations: tuple[SourceCitation, ...] = ()
    limitations: tuple[str, ...] = ()
    context_policy: Literal["integrated-drafting-v1"] = "integrated-drafting-v1"
    preparation_artifacts: tuple[ArtifactRef, ...] = ()
    unit_plan: tuple[ReviewUnit, ...] = ()

    @model_validator(mode="after")
    def frozen_ready(self) -> EvidenceManifest:
        if not all(self.preparation.model_dump(exclude={"schema_version"}).values()):
            raise ValueError("Unfinished preparation cannot be published as frozen evidence")
        if sorted(o.provider for o in self.source_outcomes) != ["reliefweb", "seerist"]:
            raise ValueError("Evidence requires exactly one outcome per source provider")
        sources = [s for o in self.source_outcomes for s in o.sources]
        ids = {s.source_id for s in sources}
        if len(ids) != len(sources):
            raise ValueError("Duplicate source identity")
        failures = {
            (o.outcome_id, o.revision) for o in self.source_outcomes if o.status == "failed"
        }
        acks = {(a.outcome_id, a.outcome_revision) for a in self.acknowledged_failures}
        if failures != acks or len(acks) != len(self.acknowledged_failures):
            raise ValueError("Each failed source version requires its exact continue decision")
        if any(set(a.available_source_ids) != ids for a in self.acknowledged_failures):
            raise ValueError("Failure acknowledgment must capture the exact available sources")
        if {c.source_id for c in self.citations} != ids:
            raise ValueError("Citation catalog must cover the exact source snapshot")
        if len({c.label for c in self.citations}) != len(self.citations) or len(
            self.citations
        ) != len(ids):
            raise ValueError("Citation catalog identities and labels must be unique")
        figure_ids = {f.figure_id for f in self.figures}
        if len(figure_ids) != len(self.figures):
            raise ValueError("Evidence figures require unique identities")
        article_artifact_ids = {s.article.artifact_id for s in sources if s.article is not None}
        public_artifact_ids = {
            self.basket_definitions_table.artifact_id,
            *(t.artifact.artifact_id for t in self.numerical_tables),
            *(
                ref.artifact_id
                for f in self.figures
                for ref in (f.image, f.input_data, f.metadata)
                if ref is not None
            ),
        }
        for mapping in self.relevance:
            if not set(mapping.source_ids) <= ids or not set(mapping.figure_ids) <= figure_ids:
                raise ValueError("Relevance mapping references unknown evidence")
            if set(mapping.artifact_ids) & article_artifact_ids:
                raise ValueError("Relevance mapping must never expose server-only article artifacts")
            if not set(mapping.artifact_ids) <= public_artifact_ids:
                raise ValueError("Relevance mapping references an non-downloadable or unknown artifact")
        if self.unit_plan:
            unit_ids = {u.unit_id for u in self.unit_plan}
            if len(unit_ids) != len(self.unit_plan) or any(
                u.evidence_version_id != self.evidence_version_id
                or u.session_id != self.session_id
                for u in self.unit_plan
            ):
                raise ValueError("Unit plan must belong to this session and evidence version")
            if any(m.unit_id not in unit_ids for m in self.relevance):
                raise ValueError("Relevance mapping references an unknown unit")
        return self


class PublicEvidenceManifest(Record):
    evidence_version_id: UUID
    session_id: UUID
    created_at: AwareDatetime
    validated_scope_id: UUID
    scope_sha256: Sha256
    analytical_constraints_sha256: Sha256
    analytical_profile: ArtifactRef
    basket_definitions_table: ArtifactRef
    analytical_version: Nonempty
    source_outcomes: tuple[PublicSourceOutcome, ...]
    figures: tuple[FigureEvidence, ...] = ()
    numerical_tables: tuple[NumericalArtifact, ...] = ()
    relevance: tuple[PublicRelevanceMapping, ...] = ()
    preparation: PreparationChecks
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    citations: tuple[SourceCitation, ...] = ()
    limitations: tuple[str, ...] = ()
    context_policy: Literal["integrated-drafting-v1"] = "integrated-drafting-v1"
    unit_plan: tuple[ReviewUnit, ...] = ()


class OperationRecord(Record):
    failure_diagnostic: ModelFailureDiagnostic | None = None
    report_snapshot_id: UUID | None = None
    report_job_id: UUID | None = None
    review_action_id: UUID | None = None
    revision: RevisionNumber = 0
    operation_id: UUID
    session_id: UUID
    request_id: UUID
    kind: OperationKind
    expected_session_revision: RevisionNumber
    unit_id: UUID | None = None
    expected_unit_revision: RevisionNumber | None = None
    evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    status: OperationStatus
    attempt: int = Field(ge=1)
    retry_of: UUID | None = None
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    deadline: AwareDatetime | None = None
    ownership_token: UUID | None = None
    model_call_ids: tuple[UUID, ...] = ()
    failure_class: str | None = None
    input_artifacts: tuple[ArtifactRef, ...] = ()
    output_artifacts: tuple[ArtifactRef, ...] = ()
    external_started: bool = False

    @model_validator(mode="after")
    def lifecycle(self) -> OperationRecord:
        if self.status == "running" and (
            not self.ownership_token or not self.started_at or not self.deadline
        ):
            raise ValueError("Running operation requires ownership, start and deadline")
        if self.status in {"failed", "uncertain"} and not self.failure_class:
            raise ValueError("Failed/uncertain operation requires normalized failure class")
        if self.status == "succeeded" and not self.ended_at:
            raise ValueError("Succeeded operation requires completion timestamp")
        return self


Operation = OperationRecord


class PublicOperation(Record):
    failure_diagnostic: ModelFailureDiagnostic | None = None
    report_snapshot_id: UUID | None = None
    report_job_id: UUID | None = None
    review_action_id: UUID | None = None
    revision: RevisionNumber = 0
    operation_id: UUID
    session_id: UUID
    request_id: UUID
    kind: OperationKind
    expected_session_revision: RevisionNumber
    unit_id: UUID | None = None
    expected_unit_revision: RevisionNumber | None = None
    evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    status: OperationStatus
    attempt: int = Field(ge=1)
    retry_of: UUID | None = None
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    deadline: AwareDatetime | None = None
    failure_class: str | None = None
    external_started: bool = False


class AcceptedOperation(Record):
    request_id: UUID
    session_id: UUID
    operation_id: UUID
    session_revision: RevisionNumber
    replayed: bool = False


class SessionList(Record):
    sessions: tuple[ReportSession, ...]
    next_cursor: str | None = None


class SessionOperations(Record):
    operations: tuple[PublicOperation, ...]
    next_cursor: str | None = None


class TextRevision(Record):
    revision_id: UUID
    unit_id: UUID
    parent_revision_id: UUID | None
    origin: Literal["initial_model", "rewrite", "human_edit", "reopen"]
    document: CanonicalDocument
    plain_text: str
    markdown: str
    content_sha256: Sha256
    created_at: AwareDatetime
    comment: str | None = None
    document_artifact: ArtifactRef | None = None

    @model_validator(mode="after")
    def deterministic(self) -> TextRevision:
        if self.content_sha256 != content_hash(self.document) or (
            self.plain_text,
            self.markdown,
        ) != projections(self.document):
            raise ValueError("Revision projections and hash must match canonical content")
        if self.origin == "rewrite" and not (self.comment and self.comment.strip()):
            raise ValueError("Rewrite revision preserves the separate analyst comment")
        return self


class ConfirmationEvent(Record):
    confirmation_id: UUID
    request_id: UUID
    session_id: UUID
    unit_id: UUID
    revision_id: UUID
    content_sha256: Sha256
    session_revision: RevisionNumber
    evidence_version_id: UUID
    dependencies: tuple[RevisionRef, ...]
    actor: Literal["analyst"] = "analyst"
    confirmed_at: AwareDatetime


class ModelSettingsSnapshot(Record):
    api_backend: BackendSlug | None = None
    api_version: str | None = None
    reasoning_effort: str | None = None
    response_schema_version: str | None = None
    location: str | None = None
    timeout_seconds: int | None = Field(default=None, gt=0)
    sdk_attempts: int = Field(default=1, ge=1, le=1)
    profile: Literal["mb_draft", "mb_rewrite"]
    provider_version: Nonempty
    model_id: Nonempty
    temperature: float = Field(ge=0, le=2)
    max_output_tokens: int = Field(gt=0)


class StartDraftCommand(Command):
    """Enter `mb-full-review-v1` directly across all planned sections."""


class SaveDraftCommand(UnitCommand):
    document: CanonicalDocument
    expected_review_id: UUID | None = None
    comment: str = Field(default="", max_length=10_000)


class ConfirmUnitCommand(SaveDraftCommand):
    expected_evidence_version_id: UUID
    dependencies: tuple[RevisionRef, ...]


class RewriteUnitCommand(ConfirmUnitCommand):
    comment: str = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def not_blank(self) -> RewriteUnitCommand:
        if not self.comment.strip():
            raise ValueError("Rewrite comment cannot be blank")
        return self


class ReopenUnitCommand(UnitCommand):
    confirmed_revision_id: UUID
    expected_evidence_version_id: UUID
    dependencies: tuple[RevisionRef, ...]
    suspended_unit_id: UUID | None = None
    suspended_review: ConfirmUnitCommand | None = None


StartDraft = StartDraftCommand
SaveDraft = SaveDraftCommand
ConfirmUnit = ConfirmUnitCommand
RewriteUnit = RewriteUnitCommand
ReopenUnit = ReopenUnitCommand


class ReviewAction(Record):
    action: Literal["confirm", "rewrite", "reopen"]
    request_id: UUID
    review_id: UUID | None
    unit_id: UUID


class SavedDraft(Record):
    request_id: UUID
    session_revision: RevisionNumber
    unit_revision: RevisionNumber
    working_revision: TextRevision
    reviewer_warnings: tuple[ReviewerWarning, ...] = ()
    replayed: bool = False


class ConfirmedUnit(Record):
    request_id: UUID
    session_revision: RevisionNumber
    unit_revision: RevisionNumber
    confirmed_revision: TextRevision
    confirmation: ConfirmationEvent
    next_operation_id: UUID | None
    replayed: bool = False


class UnitDetail(Record):
    unit: ReviewUnit
    working_revision: TextRevision | None
    confirmed_revision: TextRevision | None
    review_id: UUID | None = None
    history: tuple[TextRevision, ...] = ()
    reviewer_warnings: tuple[ReviewerWarning, ...] = ()


class ReportUnitInput(Record):
    unit: ReviewUnit
    confirmation: ConfirmationEvent
    canonical_document: ArtifactRef


class ReportInputs(Record):
    snapshot_id: UUID
    session_id: UUID
    report_version: int = Field(ge=1)
    session_revision: RevisionNumber
    evidence_version_id: UUID
    evidence_sha256: Sha256
    title: str
    country: str
    iso3: str
    time_period: str
    language: ReportLanguage
    currency_code: str
    retrieval_period: AssessmentPeriod
    configuration_version: str
    analytical_version: str
    units: tuple[ReportUnitInput, ...] = Field(min_length=4)
    preparation: AnalyticalPreparation
    citations: tuple[SourceCitation, ...]
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    limitations: tuple[str, ...]
    identity_sha256: Sha256
    block_version: Literal["mb-report-blocks-v1"] = "mb-report-blocks-v1"
    template_version: Literal["mb-report-template-v1"] = "mb-report-template-v1"
    renderer_version: Literal["mb-docx-v1"] = "mb-docx-v1"
    created_at: AwareDatetime


class ReportSnapshot(Record):
    snapshot_id: UUID
    session_id: UUID
    report_version: int = Field(ge=1)
    session_revision: RevisionNumber
    evidence_version_id: UUID
    confirmed_revisions: tuple[RevisionRef, ...] = Field(min_length=4)
    report_blocks: ArtifactRef
    basket_definitions_table: ArtifactRef
    citations: tuple[SourceCitation, ...]
    created_at: AwareDatetime
    exports: tuple[ArtifactRef, ...] = ()
    provenance: ReportInputs | None = None


class ReportExport(Record):
    export_id: UUID
    session_id: UUID
    snapshot_id: UUID
    operation_id: UUID
    artifact: ArtifactRef
    filename: str = Field(
        pattern=r"^market-bulletin-v[1-9][0-9]*-[0-9a-f-]{36}\.docx$"
    )
    created_at: AwareDatetime


class ReportOutput(Record):
    inputs: ReportInputs
    snapshot: ReportSnapshot | None = None
    current: bool
    exports: tuple[ReportExport, ...] = ()
    unavailable_export_ids: tuple[UUID, ...] = ()


class ReportStatus(Record):
    eligible: bool
    blocking_reason: str | None = None
    current_snapshot_id: UUID | None = None
    outputs: tuple[ReportOutput, ...]
    next_cursor: str | None = None
    active_operation: PublicOperation | None = None
    retry_operations: tuple[PublicOperation, ...] = ()


class ReportPreview(Record):
    output: ReportOutput
    document: ReportDocument


class ExportRequestCommand(Command):
    report_snapshot_id: UUID
    format: Literal["docx"] = "docx"


ExportRequest = ExportRequestCommand


class _CatalogWireModel(BaseModel):
    """Typed HTTP wire contract for catalog, basket, and reportability endpoints."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class CacheStatusResponse(_CatalogWireModel):
    source: str = "PriceCache"
    has_active_cache: bool
    active_version_id: str | None = None
    status: str | None = None
    activated_at: str | None = None
    completed_at: str | None = None
    rows_prices: int = 0
    rows_commodities: int = 0
    rows_markets: int = 0
    rows_countries: int = 0
    active_country_count: int = 0
    validation_summary: dict[str, JsonValue] = Field(default_factory=dict)
    error_message: str | None = None
    warnings: tuple[str, ...] = ()
    operator_warnings: tuple[str, ...] = ()


class DateRangeWindow(_CatalogWireModel):
    start: str
    end: str


class SupportedCountryItem(_CatalogWireModel):
    name: str
    iso3: str
    currency_code: str | None = None
    currency_name: str | None = None
    has_data: bool
    source: str = "PriceCache"
    cache_version_id: str | None = None
    latest_cached_date: str | None = None
    date_range: DateRangeWindow | None = None


class CountryListResponse(_CatalogWireModel):
    countries: tuple[SupportedCountryItem, ...]
    cache_status: CacheStatusResponse
    warnings: tuple[str, ...] = ()
    operator_warnings: tuple[str, ...] = ()


class CountryCurrencyInfo(_CatalogWireModel):
    code: str
    name: str


class CountryCommodityItem(_CatalogWireModel):
    id: int
    name: str
    category: str
    unit_id: int | None = None
    unit: str | None = None
    unit_name: str | None = None
    priced: bool


class CountryUnitItem(_CatalogWireModel):
    id: int
    name: str
    conversion_to_kg_l: float | None = None
    source: str


class CountryMarketItem(_CatalogWireModel):
    market_id: int
    market_name: str
    admin1_name: str
    admin1_code: str | None = None
    admin2_name: str
    admin2_code: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    country: str
    iso3: str


class MetadataPriceWindow(_CatalogWireModel):
    start: str | None = None
    end: str | None = None
    months: int | None = None
    bounded: bool = False
    source: str = "PriceCache"


class CountryMetadataResponse(_CatalogWireModel):
    country: str
    iso3: str
    currency: CountryCurrencyInfo
    commodities: tuple[CountryCommodityItem, ...]
    unpriced_commodities: tuple[CountryCommodityItem, ...]
    units: tuple[CountryUnitItem, ...]
    commodity_categories: dict[str, list[str]]
    default_commodities: tuple[str, ...]
    regions: tuple[str, ...]
    markets: tuple[CountryMarketItem, ...]
    date_range: DateRangeWindow | None = None
    metadata_price_window: MetadataPriceWindow
    latest_cached_date: str | None = None
    cache_version_id: str | None = None
    source: str = "PriceCache"
    cache_status: CacheStatusResponse
    warnings: tuple[str, ...] = ()
    operator_warnings: tuple[str, ...] = ()


class NamedCommodityOption(_CatalogWireModel):
    name: str


class CountryCommoditiesResponse(_CatalogWireModel):
    country: str | None = None
    commodities: tuple[NamedCommodityOption, ...] = ()
    categories: dict[str, list[str]] = Field(default_factory=dict)
    warning: str | None = None


class CountryBasketsResponse(_CatalogWireModel):
    country: str
    iso3: str
    primary: BasketVersionDTO | None = None
    secondary: BasketVersionDTO | None = None
    needs_primary_setup: bool
    has_secondary: bool
    second_basket_enabled: bool = True


class ArchiveSecondaryBasketResponse(CountryBasketsResponse):
    archived_secondary: BasketVersionDTO | None = None


class BasketHistoryResponse(_CatalogWireModel):
    country: str
    iso3: str
    basket_role: Literal["primary", "secondary"]
    versions: tuple[BasketVersionDTO, ...] = ()


class ReportableMonthsRequest(Record):
    basket_version_id: str | None = None
    primary_basket_version_id: str | None = None
    include_secondary_basket: bool = True
    secondary_basket_version_id: str | None = None
    admin1_list: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_aliases(self) -> ReportableMonthsRequest:
        legacy = (self.basket_version_id or "").strip() or None
        primary = (self.primary_basket_version_id or "").strip() or None
        if legacy and primary and legacy != primary:
            raise ValueError(
                "basket_version_id and primary_basket_version_id must reference the same primary basket version."
            )
        return self


RefreshReportableMonthsRequest = ReportableMonthsRequest


class ApplicableRegionsByRole(_CatalogWireModel):
    primary: tuple[str, ...] = ()
    secondary: tuple[str, ...] = ()


class MissingMonthRegionEntry(_CatalogWireModel):
    region: str | None = None
    scope_label: str | None = None
    missing_component_names: tuple[str, ...] = ()


class BasketMissingMonthsDetail(_CatalogWireModel):
    basket_version_id: str
    basket_name: str
    scope_type: Literal["national", "selected_regions"]
    scope_label: str
    months: dict[str, list[MissingMonthRegionEntry]] = Field(default_factory=dict)


class MissingByBasketAndMonth(_CatalogWireModel):
    primary: BasketMissingMonthsDetail | None = None
    secondary: BasketMissingMonthsDetail | None = None


class ReportableMonthsResponse(_CatalogWireModel):
    country: str
    iso3: str
    cache_version_id: str | None = None
    basket_version_id: str | None = None
    primary_basket_version_id: str | None = None
    secondary_basket_version_id: str | None = None
    secondary_basket_included: bool = False
    applicable_regions: ApplicableRegionsByRole
    primary_reportable_months: tuple[str, ...] = ()
    secondary_reportable_months: tuple[str, ...] = ()
    joint_reportable_months: tuple[str, ...] = ()
    latest_primary_reportable_month: str | None = None
    latest_secondary_reportable_month: str | None = None
    latest_joint_reportable_month: str | None = None
    missing_by_basket_and_month: MissingByBasketAndMonth
    reportable_months: tuple[str, ...] = ()
    latest_reportable_month: str | None = None
    latest_cached_month: str | None = None
    latest_cached_real_month: str | None = None
    missing_by_month: dict[str, list[str]] = Field(default_factory=dict)
    warnings: tuple[str, ...] = ()


class RefreshReportableMonthsResponse(_CatalogWireModel):
    country: str
    iso3: str
    status: Literal["updated", "no_update", "unavailable"]
    source_cache_version_id: str | None = None
    new_cache_version_id: str | None = None
    checked_start_month: str | None = None
    checked_end_month: str | None = None
    months_checked: tuple[str, ...] = ()
    required_commodity_ids: tuple[int, ...] = ()
    latest_reportable_month_before: str | None = None
    latest_reportable_month_after: str | None = None
    new_reportable_months: tuple[str, ...] = ()
    rows_fetched: int = 0
    rows_real: int = 0
    rows_saved: int = 0
    rows_skipped_existing: int = 0
    excluded_non_real_rows: int = 0
    excluded_future_rows: int = 0
    deduplicated_rows: int = 0
    missing_by_month: dict[str, list[str]] = Field(default_factory=dict)
    missing_by_basket_and_month: MissingByBasketAndMonth
    reportability_before: ReportableMonthsResponse
    reportability_after: ReportableMonthsResponse
    warnings: tuple[str, ...] = ()


class ContractCatalog(Record):
    """Included in OpenAPI so stored record consumers share versioned schema definitions."""

    session: ReportSession
    validated_scope: ValidatedScopeRecord
    evidence: EvidenceManifest
    unit: ReviewUnit
    revision: TextRevision
    confirmation: ConfirmationEvent
    operation: OperationRecord
    snapshot: ReportSnapshot


@dataclass(frozen=True)
class Download:
    content: bytes
    mime_type: str
    sha256: str
    filename: str | None = None


def to_public_source_outcomes(
    outcomes: tuple[SourceOutcome, ...],
    citations: tuple[SourceCitation, ...] = (),
) -> tuple[PublicSourceOutcome, ...]:
    labels_by_id = {c.source_id: c.label for c in citations}
    counter = 0
    result: list[PublicSourceOutcome] = []
    for outcome in outcomes:
        public_sources: list[PublicSource] = []
        for item in outcome.sources:
            counter += 1
            label = labels_by_id.get(item.source_id) or f"S{counter}"
            public_sources.append(
                PublicSource(
                    source_id=item.source_id,
                    label=label,
                    provider=item.provider,
                    title=item.title,
                    source=item.source,
                    published_date=item.published_date,
                    url=item.url,
                )
            )
        result.append(
            PublicSourceOutcome(
                outcome_id=outcome.outcome_id,
                revision=outcome.revision,
                provider=outcome.provider,
                status=outcome.status,
                attempt=outcome.attempt,
                completed_at=outcome.completed_at,
                sources=tuple(public_sources),
                diagnostic_code=outcome.diagnostic_code,
            )
        )
    return tuple(result)


def to_public_evidence_manifest(manifest: EvidenceManifest) -> PublicEvidenceManifest:
    return PublicEvidenceManifest(
        evidence_version_id=manifest.evidence_version_id,
        session_id=manifest.session_id,
        created_at=manifest.created_at,
        validated_scope_id=manifest.validated_scope_id,
        scope_sha256=manifest.scope_sha256,
        analytical_constraints_sha256=manifest.analytical_constraints_sha256,
        analytical_profile=manifest.analytical_profile,
        basket_definitions_table=manifest.basket_definitions_table,
        analytical_version=manifest.analytical_version,
        source_outcomes=to_public_source_outcomes(manifest.source_outcomes, manifest.citations),
        figures=manifest.figures,
        numerical_tables=manifest.numerical_tables,
        relevance=tuple(
            PublicRelevanceMapping(
                unit_id=m.unit_id,
                source_ids=m.source_ids,
                figure_ids=m.figure_ids,
                artifact_ids=m.artifact_ids,
            )
            for m in manifest.relevance
        ),
        preparation=manifest.preparation,
        acknowledged_failures=manifest.acknowledged_failures,
        citations=manifest.citations,
        limitations=manifest.limitations,
        context_policy=manifest.context_policy,
        unit_plan=manifest.unit_plan,
    )


def to_public_operation(operation: OperationRecord) -> PublicOperation:
    return PublicOperation(
        failure_diagnostic=operation.failure_diagnostic,
        report_snapshot_id=operation.report_snapshot_id,
        report_job_id=operation.report_job_id,
        review_action_id=operation.review_action_id,
        revision=operation.revision,
        operation_id=operation.operation_id,
        session_id=operation.session_id,
        request_id=operation.request_id,
        kind=operation.kind,
        expected_session_revision=operation.expected_session_revision,
        unit_id=operation.unit_id,
        expected_unit_revision=operation.expected_unit_revision,
        evidence_version_id=operation.evidence_version_id,
        dependencies=operation.dependencies,
        status=operation.status,
        attempt=operation.attempt,
        retry_of=operation.retry_of,
        started_at=operation.started_at,
        ended_at=operation.ended_at,
        deadline=operation.deadline,
        failure_class=operation.failure_class,
        external_started=operation.external_started,
    )


def to_json_compatible(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return value
