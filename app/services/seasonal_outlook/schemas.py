"""Version 1 domain records, session lifecycle, map evidence, and prose review contracts for HITL 2.0 Seasonal Outlook."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import Field, JsonValue, model_validator

from app.services.seasonal_outlook.model_contracts import (
    ALLOWED_TIMEOUT_SECONDS,
    DEFAULT_TIMEOUT_SECONDS,
)
from app.services.seasonal_outlook.report_models import ReportDocument
from app.shared.documents.rich_text.schema import CanonicalDocument, SourceCitation
from app.shared.documents.rich_text.warnings import ReviewerWarning
from app.shared.llm.diagnostics import ModelFailureDiagnostic
from app.shared.types import ArtifactRef, Record, RevisionNumber, Sha256

Nonempty = Annotated[str, Field(min_length=1, max_length=1000)]

ExportFormat = Literal["docx", "docx_with_maps", "artifacts_zip"]

OperationKind = Literal[
    "prepare",
    "evidence_feedback",
    "evidence_confirm",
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
    CONFIGURING = "configuring"
    PREPARING = "preparing"
    AWAITING_EVIDENCE_REVIEW = "awaiting_evidence_review"
    READY_FOR_DRAFTING = "ready_for_drafting"
    DRAFTING = "drafting"
    REVIEW = "awaiting_review"
    QUEUE_COMPLETE = "review_complete"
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


class Issue(Record):
    schema_version: Literal["1"] = "1"
    code: str
    message: str
    field: str | None = None
    severity: Literal["info", "warning", "error"] = "error"


class ApiError(Record):
    schema_version: Literal["1"] = "1"
    code: str
    message: str
    request_id: str | None = None
    retryable: bool = False
    latest_session_revision: int | None = None
    latest_unit_revision: int | None = None
    issues: tuple[Issue, ...] = ()
    details: dict[str, JsonValue] = Field(default_factory=dict)


class ErrorResponse(Record):
    error: ApiError


class HealthResponse(Record):
    status: Literal["ok"] = "ok"
    api_version: Literal["1"] = "1"
    service: Literal["seasonal_outlook"] = "seasonal_outlook"
    runtime_mode: str
    model_provider_configured: bool


class RegionOptionView(Record):
    region_id: str
    label: str
    option_label: str
    map_codes: tuple[str, ...]
    optional_map_codes: tuple[str, ...] = ()
    map_selection_note: str | None = None
    seasons: tuple[dict[str, JsonValue], ...]


class ServiceInfo(Record):
    schema_version: Literal["1"] = "1"
    service: Literal["seasonal_outlook"] = "seasonal_outlook"
    enabled: bool = True
    regions: tuple[RegionOptionView, ...]
    products: dict[str, str]
    timeout_presets: tuple[int, ...] = ALLOWED_TIMEOUT_SECONDS
    default_timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS
    max_maps: int = 12
    max_image_bytes: int = 30_000_000
    max_total_bytes: int = 50_000_000
    max_image_pixels: int = 45_000_000
    export_formats: tuple[ExportFormat, ...] = ("docx", "docx_with_maps", "artifacts_zip")


class RevisionRef(Record):
    unit_id: UUID
    revision_id: UUID
    content_sha256: Sha256


class StagedMap(Record):
    map_index: int = Field(ge=1, le=12)
    figure_id: str
    filename: str
    product: Literal[
        "observed",
        "short_term",
        "mixed",
        "seasonal_rain",
        "seasonal_temperature",
        "other",
    ]
    product_label: str
    note: str = ""
    issue_date: str | None = None
    mime_type: Literal["image/png", "image/jpeg", "image/webp"]
    byte_length: int = Field(gt=0, le=30_000_000)
    sha256: Sha256
    width: int = Field(gt=0)
    height: int = Field(gt=0)
    image: ArtifactRef


class PreparedFigure(Record):
    figure_id: str
    status: Literal["ready", "not_applicable"] = "ready"
    units: str | None = None
    coverage: dict[str, JsonValue] = Field(default_factory=dict)
    filename: str = ""
    product: str = ""
    product_label: str = ""
    note: str = ""
    issue_date: str | None = None
    mime_type: str = "image/png"
    byte_length: int = 0
    width: int = 0
    height: int = 0
    image: ArtifactRef | None = None
    reason: str | None = None


class FigureEvidence(Record):
    figure_id: str
    status: Literal["ready", "not_applicable"] = "ready"
    image: ArtifactRef | None = None
    input_data: ArtifactRef | None = None
    metadata: ArtifactRef | None = None
    reason: str | None = None


class NumericalTable(Record):
    name: str
    label: str | None = None
    artifact: ArtifactRef


class SignalCitationDetail(Record):
    source_id: UUID
    label: str = Field(pattern=r"^S[1-9][0-9]*$")
    evidence_id: str
    figure_id: str
    product_kind: str
    variable: str
    metric: str
    units: str | None = None
    period_as_read: str
    issue_date: str | None = None
    readability: str
    geography: str
    signal: str
    magnitude_as_read: str | None = None
    legend_class: str | None = None
    location_in_figure: str
    confidence: str
    limitations: tuple[str, ...] = ()
    map_image: ArtifactRef | None = None


class EvidenceVersionSummary(Record):
    version_number: int = Field(ge=1)
    version_id: str
    stage: Literal["extraction", "refinement", "feedback"]
    created_at: datetime
    bundle_sha256: Sha256
    map_count: int = Field(ge=0)
    signal_count: int = Field(ge=0)
    readable_signal_count: int = Field(ge=0)
    issue_resolution_count: int = Field(ge=0)
    feedback_resolution_count: int = Field(ge=0)
    analyst_comments: str | None = None


class IssueResolutionView(Record):
    issue_id: str
    decision: Literal["corrected", "declined", "unresolved"]
    visual_basis: str


class FeedbackResolutionView(Record):
    analyst_quote: str
    decision: Literal["applied", "partially_applied", "not_applied", "unverifiable"]
    explanation: str
    evidence_ids: tuple[str, ...] = ()


class EvidenceVersionRecord(Record):
    schema_version: Literal["1"] = "1"
    session_id: UUID
    version_number: int = Field(ge=1)
    version_id: str
    stage: Literal["extraction", "refinement", "feedback"]
    created_at: datetime
    bundle_sha256: Sha256
    bundle_artifact: ArtifactRef
    bundle: dict[str, JsonValue]
    visual_review: dict[str, JsonValue] | None = None
    issue_resolutions: tuple[IssueResolutionView, ...] = ()
    analyst_comments: str | None = None
    feedback_resolutions: tuple[FeedbackResolutionView, ...] = ()
    allocations: tuple[dict[str, JsonValue], ...] = ()


class EvidenceConfirmationRecord(Record):
    schema_version: Literal["1"] = "1"
    confirmation_id: UUID
    session_id: UUID
    request_id: UUID
    version_number: int = Field(ge=1)
    version_id: str
    evidence_sha256: Sha256
    confirmed_at: datetime


class ReportSession(Record):
    schema_version: Literal["1"] = "1"
    session_id: UUID
    revision: RevisionNumber
    created_at: datetime
    updated_at: datetime
    country: str
    report_title: str
    region_id: str
    region_label: str
    report_date: str
    report_month: str
    notes: str = ""
    calendar: tuple[dict[str, JsonValue], ...] = ()
    status: SessionStatus
    active_operation_id: UUID | None = None
    active_unit_id: UUID | None = None
    evidence_version_id: UUID | None = None
    latest_evidence_version: int = 0
    confirmed_evidence_version: int | None = None
    confirmed_evidence_sha256: str | None = None
    input_package_artifact: ArtifactRef | None = None
    ordered_unit_ids: tuple[UUID, ...] = ()
    current_report_snapshot_id: UUID | None = None
    limitations: tuple[str, ...] = ()
    available_actions: tuple[str, ...] = ()


class SessionList(Record):
    schema_version: Literal["1"] = "1"
    sessions: tuple[ReportSession, ...]
    next_cursor: str | None = None


class AnalyticalPreparation(Record):
    schema_version: Literal["1"] = "1"
    session_id: UUID
    revision: RevisionNumber
    status: Literal["configuring", "running", "awaiting_evidence_review", "ready", "failed"] = (
        "configuring"
    )
    retrieval: str = "ready"
    context_analysis: str = "ready"
    frozen_evidence_ready: bool = False
    graph_namespace: str = "so-preparation-v1"
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS
    staged_maps: tuple[StagedMap, ...] = ()
    figures: tuple[PreparedFigure, ...] = ()
    numerical_tables: tuple[NumericalTable, ...] = ()
    pack: dict[str, JsonValue] | None = None
    pack_artifact: ArtifactRef | None = None
    completed_stages: tuple[str, ...] = ()
    latest_evidence_version: int = 0
    confirmed_evidence_version: int | None = None
    draft_eligible: bool = False
    draft_ineligibility_reason: str | None = None


class SourceOutcomeView(Record):
    outcome_id: str
    provider: str = "seasonal_map"
    status: str = "succeeded"
    revision: int = 1
    sources: tuple[SourceCitation, ...] = ()


class PublicSourceState(Record):
    schema_version: Literal["1"] = "1"
    outcomes: tuple[SourceOutcomeView, ...] = ()
    retry_providers: tuple[str, ...] = ()
    citations: tuple[SourceCitation, ...] = ()


class RelevanceMapping(Record):
    unit_id: UUID
    source_ids: tuple[UUID, ...] = ()
    figure_ids: tuple[str, ...] = ()
    artifact_ids: tuple[str, ...] = ()


class PreparationChecks(Record):
    analysis_complete: bool = True
    sources_resolved: bool = True
    context_complete: bool = True
    applicable_figures_complete: bool = True
    artifacts_verified: bool = True


class ReviewUnit(Record):
    schema_version: Literal["1"] = "1"
    unit_id: UUID
    session_id: UUID
    evidence_version_id: UUID
    revision: RevisionNumber = 0
    kind: str = "regional_outlook"
    section_id: str = "regional_outlook"
    title: str
    status: UnitStatus = UnitStatus.PENDING
    drafting_position: int = 0
    document_position: int = 0
    working_revision_id: UUID | None = None
    confirmed_revision_id: UUID | None = None
    history_revision_ids: tuple[UUID, ...] = ()
    dependencies: tuple[RevisionRef, ...] = ()
    invalidation_reasons: tuple[str, ...] = ()
    summary_refresh_required: bool = False
    working_comment: str = ""
    figure_ids: tuple[str, ...] = ()
    evidence_artifact_ids: tuple[str, ...] = ()


class UnitPlan(Record):
    schema_version: Literal["1"] = "1"
    units: tuple[ReviewUnit, ...]


class EvidenceManifest(Record):
    schema_version: Literal["1"] = "1"
    evidence_version_id: UUID
    session_id: UUID
    created_at: datetime
    confirmed_evidence_version: int = Field(ge=1)
    confirmed_evidence_sha256: Sha256
    confirmed_bundle_artifact: ArtifactRef
    pack_artifact: ArtifactRef
    input_package_artifact: ArtifactRef | None = None
    citations: tuple[SourceCitation, ...] = ()
    signal_details: tuple[SignalCitationDetail, ...] = ()
    figures: tuple[FigureEvidence, ...] = ()
    numerical_tables: tuple[NumericalTable, ...] = ()
    relevance: tuple[RelevanceMapping, ...] = ()
    source_outcomes: tuple[SourceOutcomeView, ...] = ()
    preparation: PreparationChecks = Field(default_factory=PreparationChecks)
    limitations: tuple[str, ...] = ()
    unit_plan: tuple[ReviewUnit, ...] = ()


class RelevanceView(Record):
    schema_version: Literal["1"] = "1"
    evidence_version_id: UUID
    relevance: tuple[RelevanceMapping, ...]


class ParagraphSeasonBinding(Record):
    paragraph_index: int = Field(ge=0)
    season_ids: tuple[str, ...] = Field(min_length=1)


class TextRevision(Record):
    schema_version: Literal["1"] = "1"
    revision_id: UUID
    unit_id: UUID
    session_id: UUID
    revision_number: int = Field(ge=1)
    origin: Literal["initial_model", "rewrite", "human_edit", "reopen"]
    created_at: datetime
    content_sha256: Sha256
    plain_text: str
    markdown_projection: str
    document: CanonicalDocument
    document_artifact: ArtifactRef | None = None
    comment: str | None = None
    paragraph_season_ids: tuple[ParagraphSeasonBinding, ...] = ()


class ConfirmationEvent(Record):
    schema_version: Literal["1"] = "1"
    confirmation_id: UUID
    session_id: UUID
    unit_id: UUID
    revision_id: UUID
    request_id: UUID
    session_revision: int
    evidence_version_id: UUID
    content_sha256: Sha256
    dependencies: tuple[RevisionRef, ...] = ()
    confirmed_at: datetime


class UnitDetail(Record):
    schema_version: Literal["1"] = "1"
    unit: ReviewUnit
    working_revision: TextRevision | None = None
    confirmed_revision: TextRevision | None = None
    review_id: UUID | None = None
    history: tuple[TextRevision, ...] = ()
    allowed_citations: tuple[SourceCitation, ...] = ()
    reviewer_warnings: tuple[ReviewerWarning, ...] = ()


class SavedDraft(Record):
    schema_version: Literal["1"] = "1"
    session_revision: int
    unit_revision: int
    working_revision: TextRevision
    reviewer_warnings: tuple[ReviewerWarning, ...] = ()


class ConfirmedUnit(Record):
    schema_version: Literal["1"] = "1"
    session_revision: int
    unit_revision: int
    next_operation_id: UUID | None = None


class ModelAttemptRecord(Record):
    call_id: UUID
    revision: RevisionNumber = 0
    operation_id: UUID
    session_id: UUID
    stage: str
    profile: str
    attempt: int = Field(ge=1)
    status: Literal["started", "validated", "failed"]
    started_at: datetime
    ended_at: datetime | None = None
    request_artifact: ArtifactRef
    response_artifact: ArtifactRef | None = None
    finish_reason: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    latency_ms: int | None = None
    failure_code: str | None = None
    error: str | None = None


class PublicOperation(Record):
    schema_version: Literal["1"] = "1"
    operation_id: UUID
    session_id: UUID
    request_id: UUID
    kind: OperationKind
    status: OperationStatus
    attempt: int = 1
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS
    lease_seconds: int | None = None
    retry_of: UUID | None = None
    unit_id: UUID | None = None
    created_at: datetime
    started_at: datetime | None = None
    ended_at: datetime | None = None
    completed_stages: tuple[str, ...] = ()
    active_stage: str | None = None
    failure_class: str | None = None
    failure_diagnostic: ModelFailureDiagnostic | None = None
    error_message: str | None = None
    calls: tuple[ModelAttemptRecord, ...] = ()


class SessionOperations(Record):
    schema_version: Literal["1"] = "1"
    operations: tuple[PublicOperation, ...]
    next_cursor: str | None = None


class AcceptedOperation(Record):
    schema_version: Literal["1"] = "1"
    operation_id: UUID
    session_id: UUID
    request_id: UUID
    session_revision: int
    replayed: bool = False


class ReportUnitInput(Record):
    unit: ReviewUnit
    confirmation: ConfirmationEvent
    canonical_document: ArtifactRef


class ReportInputs(Record):
    snapshot_id: UUID
    session_id: UUID
    report_version: int = Field(ge=1)
    evidence_version_id: UUID
    fingerprint: Sha256
    created_at: datetime
    units: tuple[ReportUnitInput, ...]
    citations: tuple[SourceCitation, ...]


class ReportSnapshot(Record):
    snapshot_id: UUID
    session_id: UUID
    report_version: int = Field(ge=1)
    created_at: datetime
    document_artifact: ArtifactRef
    citations: tuple[SourceCitation, ...]


class ReportExportRecord(Record):
    export_id: UUID
    session_id: UUID
    snapshot_id: UUID
    format: ExportFormat
    filename: str
    mime_type: str
    byte_length: int = Field(ge=0)
    sha256: Sha256
    artifact: ArtifactRef
    created_at: datetime


class ReportOutputView(Record):
    inputs: ReportInputs
    snapshot: ReportSnapshot | None = None
    current: bool = False
    exports: tuple[ReportExportRecord, ...] = ()
    unavailable_export_ids: tuple[UUID, ...] = ()


class ReportOperationSummary(Record):
    operation_id: UUID
    kind: OperationKind
    status: OperationStatus
    attempt: int = 1


class ReportStatus(Record):
    schema_version: Literal["1"] = "1"
    eligible: bool
    blocking_reason: str | None = None
    current_snapshot_id: UUID | None = None
    outputs: tuple[ReportOutputView, ...] = ()
    next_cursor: str | None = None
    active_operation: ReportOperationSummary | None = None
    retry_operations: tuple[ReportOperationSummary, ...] = ()


class ReportPreview(Record):
    schema_version: Literal["1"] = "1"
    output: ReportOutputView
    document: ReportDocument


# --- HTTP Commands ---


class CreateSessionCommand(Record):
    request_id: UUID | None = None
    region_id: str = Field(min_length=1, max_length=120)
    report_date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    notes: str = Field(default="", max_length=10_000)
    title: str | None = Field(default=None, max_length=300)


class StartExtractCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS

    @model_validator(mode="after")
    def valid_timeout(self):
        if self.timeout_seconds not in ALLOWED_TIMEOUT_SECONDS:
            raise ValueError(f"timeout_seconds must be one of {ALLOWED_TIMEOUT_SECONDS}")
        return self


class EvidenceFeedbackCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    version_number: int = Field(ge=1)
    comments: str = Field(min_length=1, max_length=20_000)
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS

    @model_validator(mode="after")
    def valid_feedback(self):
        if not self.comments.strip():
            raise ValueError("Analyst feedback comments cannot be blank")
        if self.timeout_seconds not in ALLOWED_TIMEOUT_SECONDS:
            raise ValueError(f"timeout_seconds must be one of {ALLOWED_TIMEOUT_SECONDS}")
        return self


class ConfirmEvidenceCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    version_number: int = Field(ge=1)
    confirmed: bool


class StartDraftCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    max_units: int | None = None
    expected_operation_attempt: int | None = None
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS

    @model_validator(mode="after")
    def valid_timeout(self):
        if self.timeout_seconds not in ALLOWED_TIMEOUT_SECONDS:
            raise ValueError(f"timeout_seconds must be one of {ALLOWED_TIMEOUT_SECONDS}")
        return self


class SaveDraftCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    expected_unit_revision: int = Field(ge=0)
    expected_review_id: UUID | None = None
    document: CanonicalDocument
    comment: str = Field(default="", max_length=10_000)
    paragraph_season_ids: tuple[ParagraphSeasonBinding, ...] | None = None


class ConfirmUnitCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    expected_unit_revision: int = Field(ge=0)
    expected_review_id: UUID | None = None
    expected_evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    document: CanonicalDocument | None = None
    comment: str = Field(default="", max_length=10_000)
    revision_id: UUID | None = None
    paragraph_season_ids: tuple[ParagraphSeasonBinding, ...] | None = None


class RewriteUnitCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    expected_unit_revision: int = Field(ge=0)
    expected_review_id: UUID | None = None
    expected_evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    document: CanonicalDocument | None = None
    comment: str = Field(default="", max_length=10_000)
    instruction: str | None = Field(default=None, max_length=10_000)
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS
    paragraph_season_ids: tuple[ParagraphSeasonBinding, ...] | None = None

    @property
    def effective_instruction(self) -> str:
        return (self.instruction if self.instruction is not None else self.comment).strip()

    @model_validator(mode="after")
    def check_instruction(self):
        text = self.effective_instruction
        if not text:
            raise ValueError("Provide a non-empty rewrite comment or instruction")
        if len(text) > 10_000:
            raise ValueError("Rewrite instruction must not exceed 10,000 characters")
        if self.timeout_seconds not in ALLOWED_TIMEOUT_SECONDS:
            raise ValueError(f"timeout_seconds must be one of {ALLOWED_TIMEOUT_SECONDS}")
        return self


class ReopenUnitCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    expected_unit_revision: int = Field(ge=0)
    confirmed_revision_id: UUID | None = None
    expected_evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    suspended_unit_id: UUID | None = None
    suspended_review: dict[str, JsonValue] | None = None


class RetryOperationCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    expected_operation_attempt: int | None = None
    timeout_seconds: int | None = None

    @model_validator(mode="after")
    def valid_timeout(self):
        if self.timeout_seconds is not None and self.timeout_seconds not in ALLOWED_TIMEOUT_SECONDS:
            raise ValueError(f"timeout_seconds must be one of {ALLOWED_TIMEOUT_SECONDS}")
        return self


class AssembleReportCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)


class CreateExportCommand(Record):
    request_id: UUID
    expected_session_revision: int = Field(ge=0)
    report_snapshot_id: UUID
    format: ExportFormat = "docx"
