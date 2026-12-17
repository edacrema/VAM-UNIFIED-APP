import type { HitlApiErrorLike } from "../../shared-hitl/workspaceClient";
import type { Source } from "../../shared-hitl/codec";
import type { SignalCitationDetailLike } from "../../shared-hitl/EvidencePanel";
import type { ReviewerWarningItem } from "../../shared-hitl/ReviewerWarningsBanner";
import type {
  HitlSessionOperationLike,
  HitlSessionReviewUnit,
  HitlSessionTextRevision,
  HitlSessionUnitDetail,
  HitlSessionViewSchema,
} from "../../shared-hitl/HitlSessionView";

export interface SeasonalCycle {
  season_id: string;
  label: string;
  rainy_months: number[];
  preseason_lead_months?: number;
  closing_review_months?: number;
}

export interface SeasonalRegion {
  region_id: string;
  label: string;
  option_label?: string;
  map_codes: string[];
  optional_map_codes?: string[];
  map_selection_note?: string | null;
  seasons: SeasonalCycle[];
}

export type SeasonMode =
  | "past_and_future"
  | "future_only"
  | "past_only"
  | "excluded";

export interface CalendarSeason extends SeasonalCycle {
  mode: SeasonMode;
}

export interface SeasonalLimits {
  maps: number;
  file_bytes: number;
  total_bytes: number;
  pixels: number;
}

export type ExportFormat = "docx" | "docx_with_maps" | "artifacts_zip";

export interface SeasonalServiceInfo {
  schema_version?: "1";
  service: string;
  enabled: boolean;
  configuration_errors?: string[];
  regions: SeasonalRegion[];
  products: Record<string, string>;
  timeout_presets?: number[];
  default_timeout_seconds?: number;
  max_maps?: number;
  max_image_bytes?: number;
  max_total_bytes?: number;
  max_image_pixels?: number;
  export_formats?: ExportFormat[];
  limits?: SeasonalLimits;
}

export interface ArtifactRef {
  schema_version?: "1";
  artifact_id: string;
  sha256: string;
  byte_length: number;
  mime_type: string;
}

export interface StagedMap {
  schema_version?: "1";
  map_index: number;
  figure_id: string;
  filename: string;
  product: string;
  product_label: string;
  note: string;
  issue_date: string | null;
  mime_type: string;
  byte_length: number;
  sha256: string;
  width: number;
  height: number;
  image: ArtifactRef;
}

export interface PreparedFigure {
  schema_version?: "1";
  figure_id: string;
  status: "ready" | "not_applicable";
  units?: string | null;
  coverage?: Record<string, unknown>;
  filename: string;
  product: string;
  product_label: string;
  note: string;
  issue_date?: string | null;
  mime_type: string;
  byte_length: number;
  width: number;
  height: number;
  image?: ArtifactRef | null;
  reason?: string | null;
}

export interface NumericalTable {
  schema_version?: "1";
  name: string;
  label?: string | null;
  artifact: ArtifactRef;
}

export interface EvidenceVersionSummary {
  schema_version?: "1";
  version_number: number;
  version_id: string;
  stage: "extraction" | "refinement" | "feedback";
  created_at: string;
  bundle_sha256: string;
  map_count: number;
  signal_count: number;
  readable_signal_count: number;
  issue_resolution_count: number;
  feedback_resolution_count: number;
  analyst_comments?: string | null;
}

export interface IssueResolutionItem {
  issue_id: string;
  decision: "corrected" | "declined" | "unresolved";
  visual_basis: string;
}

export interface FeedbackResolutionItem {
  analyst_quote: string;
  decision: "applied" | "partially_applied" | "not_applied" | "unverifiable";
  explanation: string;
  evidence_ids: string[];
}

export interface EvidenceVersionRecord {
  schema_version?: "1";
  session_id: string;
  version_number: number;
  version_id: string;
  stage: "extraction" | "refinement" | "feedback";
  created_at: string;
  bundle_sha256: string;
  bundle_artifact: ArtifactRef;
  bundle: SeasonalEvidenceDocument;
  visual_review?: Record<string, unknown> | null;
  issue_resolutions: IssueResolutionItem[];
  analyst_comments?: string | null;
  feedback_resolutions: FeedbackResolutionItem[];
  allocations?: Array<Record<string, unknown>>;
}

export interface ReportSession {
  schema_version: "1";
  session_id: string;
  revision: number;
  created_at: string;
  updated_at: string;
  country: string;
  report_title: string;
  region_id: string;
  region_label: string;
  report_date: string;
  report_month: string;
  notes: string;
  calendar: CalendarSeason[];
  status: string;
  active_operation_id?: string | null;
  active_unit_id?: string | null;
  evidence_version_id?: string | null;
  latest_evidence_version: number;
  confirmed_evidence_version?: number | null;
  confirmed_evidence_sha256?: string | null;
  input_package_artifact?: ArtifactRef | null;
  ordered_unit_ids: string[];
  current_report_snapshot_id?: string | null;
  limitations: string[];
  available_actions: string[];
}

export interface SessionList {
  schema_version: "1";
  sessions: ReportSession[];
  next_cursor?: string | null;
}

export interface AnalyticalPreparation {
  schema_version: "1";
  session_id: string;
  revision: number;
  status:
    | "configuring"
    | "running"
    | "awaiting_evidence_review"
    | "ready"
    | "failed";
  retrieval: "ready" | "succeeded";
  context_analysis: string;
  frozen_evidence_ready: boolean;
  graph_namespace: string;
  timeout_seconds: number;
  staged_maps: StagedMap[];
  figures: PreparedFigure[];
  numerical_tables: NumericalTable[];
  pack?: Record<string, unknown> | null;
  pack_artifact?: ArtifactRef | null;
  completed_stages: string[];
  latest_evidence_version: number;
  confirmed_evidence_version?: number | null;
  draft_eligible: boolean;
  draft_ineligibility_reason?: string | null;
}

export interface SourceOutcomeView {
  outcome_id: string;
  provider: "seasonal_map" | "reliefweb" | "seerist";
  status: "succeeded" | "no_results" | "failed";
  revision: number;
  sources: Source[];
  diagnostic_code?: string | null;
}

export interface PublicSourceState {
  schema_version: "1";
  outcomes: SourceOutcomeView[];
  retry_providers: string[];
  citations: Source[];
}

export interface PublicEvidenceManifest {
  schema_version: "1";
  evidence_version_id: string;
  session_id: string;
  created_at: string;
  confirmed_evidence_version: number;
  confirmed_evidence_sha256: string;
  confirmed_bundle_artifact: ArtifactRef;
  pack_artifact: ArtifactRef;
  input_package_artifact?: ArtifactRef | null;
  citations: Source[];
  signal_details: SignalCitationDetailLike[];
  figures: Array<{
    figure_id: string;
    status: "ready" | "not_applicable";
    image?: ArtifactRef | null;
    reason?: string | null;
  }>;
  numerical_tables: NumericalTable[];
  relevance: Array<{
    unit_id: string;
    source_ids: string[];
    figure_ids: string[];
    artifact_ids: string[];
  }>;
  source_outcomes: SourceOutcomeView[];
  limitations: string[];
}

export interface ModelAttemptRecord {
  call_id: string;
  revision?: number;
  operation_id: string;
  session_id: string;
  stage: string;
  profile: string;
  attempt: number;
  status: "started" | "validated" | "failed";
  started_at: string;
  ended_at?: string | null;
  request_artifact: ArtifactRef;
  response_artifact?: ArtifactRef | null;
  finish_reason?: string | null;
  input_tokens?: number | null;
  output_tokens?: number | null;
  latency_ms?: number | null;
  failure_code?: string | null;
  error?: string | null;
}

export interface PublicOperation extends HitlSessionOperationLike {
  session_id: string;
  timeout_seconds: number;
  lease_seconds?: number | null;
  retry_of?: string | null;
  unit_id?: string | null;
  created_at: string;
  completed_stages: string[];
  active_stage?: string | null;
  error_message?: string | null;
  calls: ModelAttemptRecord[];
}

export interface SessionOperations {
  schema_version: "1";
  operations: PublicOperation[];
  next_cursor?: string | null;
}

export interface AcceptedOperation {
  schema_version: "1";
  operation_id: string;
  session_id: string;
  request_id: string;
  session_revision: number;
  replayed?: boolean;
}

export interface SeasonalHitlSchema extends HitlSessionViewSchema {
  ApiError: HitlApiErrorLike;
  ErrorResponse: { error: HitlApiErrorLike };
  SessionList: SessionList;
  ReportSession: ReportSession;
  AnalyticalPreparation: AnalyticalPreparation;
  PublicSourceState: PublicSourceState;
  PublicEvidenceManifest: PublicEvidenceManifest;
  ReviewUnit: HitlSessionReviewUnit;
  UnitPlan: { units: HitlSessionReviewUnit[] };
  TextRevision: HitlSessionTextRevision;
  UnitDetail: HitlSessionUnitDetail;
  SavedDraft: {
    session_revision: number;
    unit_revision: number;
    working_revision: HitlSessionTextRevision;
    reviewer_warnings?: ReviewerWarningItem[];
  };
  ConfirmedUnit: {
    session_revision: number;
    unit_revision: number;
    next_operation_id: string | null;
  };
  PublicOperation: PublicOperation;
  SessionOperations: SessionOperations;
  AcceptedOperation: AcceptedOperation;
}

export interface SeasonalEvidenceSignal {
  evidence_id: string;
  geography: string;
  signal: string;
  magnitude_as_read?: string | null;
  legend_class?: string | null;
  location_in_figure: string;
  confidence: string;
  limitations: string[];
}

export interface SeasonalEvidenceMap {
  figure_id: string;
  title_as_read: string;
  product_kind: string;
  variable: string;
  metric: string;
  units?: string | null;
  reference_baseline?: string | null;
  period_as_read: string;
  valid_start?: string | null;
  valid_end?: string | null;
  issue_date?: string | null;
  geographic_coverage: string;
  legend_as_read: string;
  readability: string;
  limitations: string[];
  signals: SeasonalEvidenceSignal[];
}

export interface SeasonalEvidenceDocument {
  maps: SeasonalEvidenceMap[];
}

export interface EvidenceChange {
  figure_id: string;
  target: "metadata" | "signal";
  field?: string;
  evidence_id?: string;
  action?: "added" | "removed" | "modified";
  before: unknown;
  after: unknown;
}

export interface PendingMapItem {
  localId: string;
  file: File;
  sha256: string;
  width: number | null;
  height: number | null;
  decodeError: string | null;
  product: string;
  issueDate: string;
  note: string;
}

// Backward-compatible structural types supported by pure helpers & unit tests.
export interface SeasonalObjectRef {
  key: string;
  sha256: string;
  size: number;
  mime: string;
}

export interface SeasonalMapRecord {
  name: string;
  object: SeasonalObjectRef;
  product: string;
  issue_date: string | null;
  note: string;
}

export interface SeasonalOperationCall {
  stage?: string;
  status?: string;
  started_at?: number | string;
  model?: string;
  requested_model?: string;
  profile?: string;
  duration_seconds?: number;
  latency_ms?: number | null;
  call_id?: string;
  attempt?: number;
  prompt_version?: string;
  finish_reason?: string | null;
  failure_code?: string | null;
  error?: string | null;
}

export interface SeasonalOperation {
  id?: string;
  operation_id?: string;
  phase?: string;
  kind?: string;
  action?: string;
  stages?: string[];
  completed?: string[];
  completed_stages?: string[];
  status: string;
  created_at: number | string;
  deadline?: number;
  timeout?: number;
  timeout_seconds?: number;
  calls: SeasonalOperationCall[];
}
