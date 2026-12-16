"""Version 1 domain records and HTTP commands. Persistence belongs to P03."""

from datetime import date
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from app.services.mfi_drafter.preparation import AnalyticalPreparation
from app.services.mfi_drafter.report_models import ReportDocument, SourceCitation
from app.shared.documents.rich_text.codec import (
    RichReportBlock,
    content_hash,
    projections,
    validate_citations,
)
from app.shared.documents.rich_text.schema import CanonicalDocument, SafeUrl
from app.shared.documents.rich_text.warnings import ReviewerWarning
from app.shared.llm.diagnostics import BackendSlug, ModelFailureDiagnostic
from app.shared.types import ArtifactRef, Record, RevisionNumber, Sha256

Nonempty = Annotated[str, Field(min_length=1, max_length=1000)]
MarketKey = Annotated[
    str,
    Field(
        min_length=1,
        max_length=256,
        description="Opaque retained analytical market identity; never a display label",
    ),
]


class SessionStatus(StrEnum):
    PREPARING = "preparing"
    PREPARATION_INCOMPLETE = "preparation_incomplete"
    READY_FOR_DRAFTING = "ready_for_drafting"
    SLICE_COMPLETE = "slice_complete"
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
    def ordered(self):
        if self.end < self.start:
            raise ValueError("Assessment end cannot precede start")
        return self


class RevisionRef(Record):
    unit_id: UUID
    revision_id: UUID
    content_sha256: Sha256


class ReportSession(Record):
    session_id: UUID
    revision: RevisionNumber
    created_at: AwareDatetime
    updated_at: AwareDatetime
    country: Nonempty
    assessment_period: AssessmentPeriod
    input: ArtifactRef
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
    review_policy: Literal["slice", "full"] = "slice"

    @model_validator(mode="after")
    def coherent(self):
        if self.updated_at < self.created_at:
            raise ValueError("updated_at precedes created_at")
        if len(set(self.ordered_unit_ids)) != len(self.ordered_unit_ids):
            raise ValueError("Review queue has duplicate unit identities")
        if self.active_unit_id is not None and self.active_unit_id not in self.ordered_unit_ids:
            raise ValueError("Active unit is outside the session queue")
        if self.status == SessionStatus.COMPLETED and self.current_report_snapshot_id is None:
            raise ValueError("Completed session requires a report snapshot")
        if self.status == SessionStatus.DRAFTING and (
            not self.evidence_version_id or not self.active_unit_id or not self.active_operation_id
        ):
            raise ValueError("Drafting requires frozen evidence, active unit and operation")
        return self


class ReviewUnit(Record):
    session_id: UUID
    unit_id: UUID
    revision: RevisionNumber
    kind: Literal["dimension", "market", "country_context", "executive_summary"]
    title: Nonempty
    dimension_id: str | None = None
    market_key: MarketKey | None = None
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
    working_comment: str = Field(default="", max_length=10_000)
    summary_refresh_required: bool = False

    @model_validator(mode="after")
    def identities(self):
        if (self.kind == "market") != (self.market_key is not None):
            raise ValueError("Only market units require a stable market_key")
        if (self.kind == "dimension") != (self.dimension_id is not None):
            raise ValueError("Only dimension units require dimension_id")
        if self.status == UnitStatus.CONFIRMED and not self.confirmed_revision_id:
            raise ValueError("Confirmed unit requires an immutable confirmed revision")
        if (
            self.status in {UnitStatus.REVIEW, UnitStatus.NEEDS_REVIEW}
            and not self.working_revision_id
        ):
            raise ValueError("Review requires working text")
        dependency_ids = [d.unit_id for d in self.dependencies]
        if self.unit_id in dependency_ids or len(dependency_ids) != len(set(dependency_ids)):
            raise ValueError("Narrative dependencies must be distinct upstream units")
        return self


class SourceRecord(Record):
    source_id: UUID
    provider: Literal["seerist", "reliefweb"]
    provider_document_id: Nonempty
    title: Nonempty
    source: Nonempty = "ReliefWeb"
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


class PublicSource(Record):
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
    configuration: dict = Field(default_factory=dict)

    @model_validator(mode="after")
    def outcome(self):
        if self.status == "succeeded" and not self.sources:
            raise ValueError("Empty successful retrieval must be no_results")
        if self.status in {"no_results", "failed"} and self.sources:
            raise ValueError("Only succeeded outcomes contain accepted source snapshots")
        if (self.status == "failed") != (self.diagnostic_code is not None):
            raise ValueError("Failure requires a diagnostic code; empty success is not failure")
        if any(s.provider != self.provider for s in self.sources):
            raise ValueError("Source provider does not match outcome provider")
        return self


class SupportingPassage(Record):
    source_id: UUID
    quote: Nonempty
    locator: str | None = None


class ContextFinding(Record):
    finding_id: UUID
    statement: Nonempty
    source_ids: tuple[UUID, ...] = Field(min_length=1)
    supporting_passages: tuple[SupportingPassage, ...] = ()
    source_dates: tuple[date, ...] = ()
    event_period: AssessmentPeriod | None = None
    assessment_period: AssessmentPeriod
    geographic_scope: Nonempty
    market_keys: tuple[MarketKey, ...] = ()
    dimension_ids: tuple[str, ...] = ()
    relevance_reason: Nonempty
    evidence_role: Literal["direct_fact", "corroboration", "possible_explanation"]
    contradictions: tuple[str, ...] = ()
    limitations: tuple[str, ...] = ()

    @model_validator(mode="after")
    def passage_sources(self):
        if any(p.source_id not in self.source_ids for p in self.supporting_passages):
            raise ValueError("Supporting passage must reference a finding source")
        return self


class AcknowledgedFailure(Record):
    outcome_id: UUID
    outcome_revision: RevisionNumber
    request_id: UUID
    actor: Literal["analyst"] = "analyst"
    decided_at: AwareDatetime
    decision: Literal["continue_available"] = "continue_available"
    available_source_ids: tuple[UUID, ...]


class PreparationChecks(Record):
    analysis_complete: bool
    sources_resolved: bool
    context_complete: bool
    applicable_figures_complete: bool
    artifacts_verified: bool


class FigureEvidence(Record):
    figure_id: Nonempty
    status: Literal["ready", "not_applicable"]
    image: ArtifactRef | None = None
    input_data: ArtifactRef | None = None
    reason: str | None = None

    @model_validator(mode="after")
    def applicability(self):
        if self.status == "ready" and (self.image is None or self.input_data is None):
            raise ValueError("Ready figure requires image and exact input data")
        if self.status == "not_applicable" and (not self.reason or self.image is not None):
            raise ValueError("Not applicable figure requires a reason and no image")
        return self


class RelevanceMapping(Record):
    unit_id: UUID
    source_ids: tuple[UUID, ...] = ()
    finding_ids: tuple[UUID, ...] = ()
    figure_ids: tuple[str, ...] = ()
    artifact_ids: tuple[UUID, ...] = ()


class PublicRelevanceMapping(Record):
    unit_id: UUID
    source_ids: tuple[UUID, ...] = ()
    figure_ids: tuple[str, ...] = ()
    artifact_ids: tuple[UUID, ...] = ()


class PublicSourceOutcome(Record):
    outcome_id: UUID
    revision: RevisionNumber
    provider: Literal["seerist", "reliefweb"]
    status: Literal["succeeded", "no_results", "failed"]
    attempt: int = Field(ge=1)
    completed_at: AwareDatetime
    sources: tuple[PublicSource, ...] = ()
    diagnostic_code: str | None = None


class EvidenceManifest(Record):
    evidence_version_id: UUID
    session_id: UUID
    created_at: AwareDatetime
    input_sha256: Sha256
    analytical_profile: ArtifactRef
    analytical_version: Nonempty
    source_outcomes: tuple[SourceOutcome, ...]
    findings: tuple[ContextFinding, ...] = ()
    figures: tuple[FigureEvidence, ...] = ()
    numerical_tables: tuple[ArtifactRef, ...] = ()
    relevance: tuple[RelevanceMapping, ...] = ()
    preparation: PreparationChecks
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    citations: tuple[SourceCitation, ...] = ()
    limitations: tuple[str, ...] = ()
    context_analysis: ArtifactRef | None = None
    context_policy: Literal["preanalysis-v1", "integrated-drafting-v1"] = "integrated-drafting-v1"
    preparation_artifacts: tuple[ArtifactRef, ...] = ()
    unit_plan: tuple[ReviewUnit, ...] = ()

    @model_validator(mode="after")
    def frozen_ready(self):
        if self.context_policy == "integrated-drafting-v1" and (
            self.context_analysis or self.findings
        ):
            raise ValueError("Integrated context retains sources, not preclassified findings")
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
        full_text = {s.source_id for s in sources if s.quality == "full_text"}
        if any(not set(f.source_ids) <= full_text for f in self.findings):
            raise ValueError("Findings require full-text sources in this evidence version")
        if {c.source_id for c in self.citations} != ids:
            raise ValueError("Citation catalog must cover the exact source snapshot")
        if len({c.label for c in self.citations}) != len(self.citations) or len(
            self.citations
        ) != len(ids):
            raise ValueError("Citation catalog identities and labels must be unique")
        finding_ids, figure_ids = (
            {f.finding_id for f in self.findings},
            {f.figure_id for f in self.figures},
        )
        if len(finding_ids) != len(self.findings) or len(figure_ids) != len(self.figures):
            raise ValueError("Evidence findings and figures require unique identities")
        for mapping in self.relevance:
            if (
                not set(mapping.source_ids) <= ids
                or not set(mapping.finding_ids) <= finding_ids
                or not set(mapping.figure_ids) <= figure_ids
            ):
                raise ValueError("Relevance mapping references unknown evidence")
        if self.unit_plan:
            unit_ids = {u.unit_id for u in self.unit_plan}
            if len(unit_ids) != len(self.unit_plan) or any(
                u.evidence_version_id != self.evidence_version_id or u.session_id != self.session_id
                for u in self.unit_plan
            ):
                raise ValueError("Unit plan must belong to this session and evidence version")
            if any(m.unit_id not in unit_ids for m in self.relevance):
                raise ValueError("Relevance mapping references an unknown unit")
            refs = [
                self.analytical_profile,
                *self.numerical_tables,
                *self.preparation_artifacts,
                *(ref for f in self.figures for ref in (f.image, f.input_data) if ref),
                *(source.article for source in sources if source.article),
            ]
            if self.context_analysis:
                refs.append(self.context_analysis)
            artifact_ids = {ref.artifact_id for ref in refs}
            if any(not set(m.artifact_ids) <= artifact_ids for m in self.relevance):
                raise ValueError("Relevance mapping references an unknown artifact")
        return self


class PublicEvidenceManifest(Record):
    evidence_version_id: UUID
    session_id: UUID
    created_at: AwareDatetime
    input_sha256: Sha256
    analytical_profile: ArtifactRef
    analytical_version: Nonempty
    source_outcomes: tuple[PublicSourceOutcome, ...]
    figures: tuple[FigureEvidence, ...] = ()
    numerical_tables: tuple[ArtifactRef, ...] = ()
    relevance: tuple[PublicRelevanceMapping, ...] = ()
    preparation: PreparationChecks
    acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
    citations: tuple[SourceCitation, ...] = ()
    limitations: tuple[str, ...] = ()
    context_policy: Literal["preanalysis-v1", "integrated-drafting-v1"] = "integrated-drafting-v1"
    unit_plan: tuple[ReviewUnit, ...] = ()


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
    def deterministic(self):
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


class Operation(Record):
    failure_diagnostic: ModelFailureDiagnostic | None = None
    report_snapshot_id: UUID | None = None
    report_job_id: UUID | None = None
    review_action_id: UUID | None = None
    revision: RevisionNumber = 0
    operation_id: UUID
    session_id: UUID
    request_id: UUID
    kind: Literal[
        "prepare",
        "preparation_continue",
        "context_retry",
        "draft",
        "rewrite",
        "confirm",
        "reopen",
        "assemble",
        "export",
    ]
    expected_session_revision: RevisionNumber
    unit_id: UUID | None = None
    expected_unit_revision: RevisionNumber | None = None
    evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    status: Literal[
        "pending", "running", "awaiting_human", "succeeded", "failed", "uncertain", "obsolete"
    ]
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
    def lifecycle(self):
        if self.status == "running" and (
            not self.ownership_token or not self.started_at or not self.deadline
        ):
            raise ValueError("Running operation requires ownership, start and deadline")
        if self.status in {"failed", "uncertain"} and not self.failure_class:
            raise ValueError("Failed/uncertain operation requires normalized failure class")
        if self.status == "succeeded" and not self.ended_at:
            raise ValueError("Succeeded operation requires completion timestamp")
        return self


class PublicOperation(Record):
    failure_diagnostic: ModelFailureDiagnostic | None = None
    report_snapshot_id: UUID | None = None
    report_job_id: UUID | None = None
    review_action_id: UUID | None = None
    revision: RevisionNumber = 0
    operation_id: UUID
    session_id: UUID
    request_id: UUID
    kind: Literal[
        "prepare",
        "preparation_continue",
        "context_retry",
        "draft",
        "rewrite",
        "confirm",
        "reopen",
        "assemble",
        "export",
    ]
    expected_session_revision: RevisionNumber
    unit_id: UUID | None = None
    expected_unit_revision: RevisionNumber | None = None
    evidence_version_id: UUID | None = None
    dependencies: tuple[RevisionRef, ...] = ()
    status: Literal[
        "pending", "running", "awaiting_human", "succeeded", "failed", "uncertain", "obsolete"
    ]
    attempt: int = Field(ge=1)
    retry_of: UUID | None = None
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    deadline: AwareDatetime | None = None
    failure_class: str | None = None
    external_started: bool = False


class ModelSettingsSnapshot(Record):
    api_backend: BackendSlug | None = None
    api_version: str | None = None
    reasoning_effort: str | None = None
    response_schema_version: str | None = None
    location: str | None = None
    timeout_seconds: int | None = Field(default=None, gt=0)
    sdk_attempts: int = Field(default=1, ge=1, le=1)
    profile: Literal["mfi_draft", "mfi_rewrite"]
    provider_version: Nonempty
    model_id: Nonempty
    temperature: float = Field(ge=0, le=2)
    max_output_tokens: int = Field(gt=0)


class PromptCallRecord(Record):
    failure_diagnostic: ModelFailureDiagnostic | None = None
    call_id: UUID
    operation_id: UUID
    unit_id: UUID | None = None
    context_batch_id: UUID | None = None
    template_version: Nonempty
    model_settings: ModelSettingsSnapshot
    evidence_version_id: UUID
    source_ids: tuple[UUID, ...]
    dependencies: tuple[RevisionRef, ...]
    request_fingerprint: Sha256
    request: ArtifactRef
    response: ArtifactRef | None = None
    attempt: int = Field(ge=1)
    retry_of: UUID | None = None
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    latency_ms: int | None = Field(default=None, ge=0)
    finish_reason: str | None = None
    failure_class: str | None = None

    @model_validator(mode="after")
    def target(self):
        if (self.unit_id is None) == (self.context_batch_id is None):
            raise ValueError("A call has exactly one unit or context batch target")
        return self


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
    assessment_period: AssessmentPeriod
    configuration_version: str
    analytical_version: str
    units: tuple[ReportUnitInput, ...] = Field(min_length=1)
    preparation: AnalyticalPreparation
    citations: tuple[SourceCitation, ...]
    limitations: tuple[str, ...]
    identity_sha256: Sha256
    block_version: Literal["mfi-report-blocks-v1"] = "mfi-report-blocks-v1"
    template_version: Literal["mfi-report-template-v1"] = "mfi-report-template-v1"
    renderer_version: Literal["mfi-docx-v1"] = "mfi-docx-v1"
    created_at: AwareDatetime


class ReportSnapshot(Record):
    snapshot_id: UUID
    session_id: UUID
    report_version: int = Field(ge=1)
    session_revision: RevisionNumber
    evidence_version_id: UUID
    confirmed_revisions: tuple[RevisionRef, ...] = Field(min_length=1)
    report_blocks: ArtifactRef
    citations: tuple[SourceCitation, ...]
    annex_coverage: ArtifactRef
    created_at: AwareDatetime
    exports: tuple[ArtifactRef, ...] = ()
    provenance: ReportInputs | None = None


class ReportExport(Record):
    export_id: UUID
    session_id: UUID
    snapshot_id: UUID
    operation_id: UUID
    artifact: ArtifactRef
    filename: str = Field(pattern=r"^mfi-report-v[1-9][0-9]*-[0-9a-f-]{36}\.docx$")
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


class Issue(Record):
    code: str
    message: str
    field: str | None = None


class ApiError(Record):
    code: str
    message: str
    request_id: UUID | None = None
    retryable: bool = False
    issues: tuple[Issue, ...] = ()
    latest_session_revision: RevisionNumber | None = None
    latest_unit_revision: RevisionNumber | None = None
    implementation_phase: str | None = None


class ErrorResponse(Record):
    error: ApiError


class Command(Record):
    request_id: UUID
    expected_session_revision: RevisionNumber


class UnitCommand(Command):
    expected_unit_revision: RevisionNumber


class SaveDraft(UnitCommand):
    document: CanonicalDocument
    expected_review_id: UUID | None = None
    comment: str = Field(default="", max_length=10_000)


class StartDraft(Command):
    max_units: Literal[1, 2] = 2


class ConfirmUnit(SaveDraft):
    expected_evidence_version_id: UUID
    dependencies: tuple[RevisionRef, ...]


class RewriteUnit(ConfirmUnit):
    comment: str = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def not_blank(self):
        if not self.comment.strip():
            raise ValueError("Rewrite comment cannot be blank")
        return self


class ReopenUnit(UnitCommand):
    confirmed_revision_id: UUID
    expected_evidence_version_id: UUID
    dependencies: tuple[RevisionRef, ...]
    suspended_unit_id: UUID | None = None
    suspended_review: ConfirmUnit | None = None


class ReviewAction(Record):
    action: Literal["confirm", "rewrite", "reopen"]
    request_id: UUID
    review_id: UUID | None
    unit_id: UUID


class FailedSourceVersion(Record):
    outcome_id: UUID
    revision: RevisionNumber


class SourceDecision(Command):
    decision: Literal["retry_failed", "continue_available"]
    failed_sources: tuple[FailedSourceVersion, ...] = Field(min_length=1)


class RetryOperation(Command):
    expected_operation_attempt: int = Field(ge=1)


class ExportRequest(Command):
    report_snapshot_id: UUID
    format: Literal["docx"] = "docx"


class CreateSession(Record):
    report_title: str | None = Field(default=None, max_length=200)
    request_id: UUID
    validated_input_id: UUID
    input_sha256: Sha256


class ValidationPreview(Record):
    validation_id: UUID | None
    valid: bool
    input_sha256: Sha256
    country: str | None = None
    assessment_period: AssessmentPeriod | None = None
    assessed_market_count: int | None = Field(default=None, ge=0)
    market_keys: tuple[MarketKey, ...] = ()
    issues: tuple[Issue, ...] = ()
    warnings: tuple[Issue, ...] = ()
    excluded_market_count: int = Field(default=0, ge=0)


class AcceptedOperation(Record):
    request_id: UUID
    session_id: UUID
    operation_id: UUID
    session_revision: RevisionNumber
    replayed: bool = False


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


class SessionList(Record):
    sessions: tuple[ReportSession, ...]
    next_cursor: str | None = None


class SessionOperations(Record):
    operations: tuple[PublicOperation, ...]
    next_cursor: str | None = None


class UnitDetail(Record):
    unit: ReviewUnit
    working_revision: TextRevision | None
    confirmed_revision: TextRevision | None
    review_id: UUID | None = None
    history: tuple[TextRevision, ...] = ()
    reviewer_warnings: tuple[ReviewerWarning, ...] = ()


class ProofRequest(Record):
    document: CanonicalDocument
    sources: tuple[SourceCitation, ...]

    @model_validator(mode="after")
    def known_sources(self):
        validate_citations(self.document, self.sources)
        return self


class ProofResult(Record):
    scope: Literal["stateless_editor_proof"] = "stateless_editor_proof"
    document: CanonicalDocument
    content_sha256: Sha256
    plain_text: str
    markdown: str
    blocks: tuple[RichReportBlock, ...]


class ContractCatalog(Record):
    """Included in OpenAPI so stored record consumers share the same schema definitions."""

    session: ReportSession
    evidence: EvidenceManifest
    unit: ReviewUnit
    revision: TextRevision
    confirmation: ConfirmationEvent
    operation: Operation
    prompt_call: PromptCallRecord
    snapshot: ReportSnapshot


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
        input_sha256=manifest.input_sha256,
        analytical_profile=manifest.analytical_profile,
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


def to_public_operation(operation: Operation) -> PublicOperation:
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
