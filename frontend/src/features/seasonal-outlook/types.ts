export interface SeasonalCycle {
  season_id: string;
  label: string;
  rainy_months: number[];
}

export interface SeasonalRegion {
  region_id: string;
  label: string;
  map_codes: string[];
  seasons: SeasonalCycle[];
}

export type SeasonMode =
  "past_and_future" | "future_only" | "past_only" | "excluded";

export interface CalendarSeason extends SeasonalCycle {
  mode: SeasonMode;
}

export interface SeasonalLimits {
  maps: number;
  file_bytes: number;
  total_bytes: number;
  pixels: number;
}

export interface SeasonalServiceInfo {
  service: string;
  enabled: boolean;
  configuration_errors: string[];
  model?: string;
  location?: string;
  regions: SeasonalRegion[];
  products: Record<string, string>;
  limits: SeasonalLimits;
}

export interface SeasonalRunSummary {
  id: string;
  created_at: number;
  region_id: string;
  region?: string;
  report_date: string;
  status: string;
  revision?: number;
}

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

export interface SeasonalVersionMeta {
  id: string;
  stage: string;
  operation_id: string;
  created_at: number;
  object?: SeasonalObjectRef;
}

export interface SeasonalOperationCall {
  stage?: string;
  status?: string;
  started_at?: number | string;
  model?: string;
  requested_model?: string;
  location?: string;
  duration_seconds?: number;
  timeout_seconds?: number;
  call_id?: string;
  attempt?: number;
  prompt_version?: string;
  contract_version?: string;
  prompt_hash?: string;
  schema_hash?: string;
  token_usage?: Record<string, number>;
  finish_reason?: string;
  failure_code?: string;
  error?: string;
}

export interface SeasonalOperation {
  id: string;
  phase: string;
  action: string;
  retry_of?: string | null;
  stages: string[];
  completed: string[];
  status: string;
  created_at: number;
  started_at?: number;
  finished_at?: number;
  deadline: number;
  timeout: number;
  calls: SeasonalOperationCall[];
  source_evidence?: string | null;
  result_evidence?: string | null;
  error?: string;
  artifacts?: Record<string, SeasonalObjectRef>;
  output?: SeasonalObjectRef | null;
}

export interface SeasonalConfirmation {
  version_id: string;
  evidence_sha256: string;
  confirmed_at: number;
  request_id: string;
}

export interface SeasonalRun {
  id: string;
  revision: number;
  created_at: number;
  updated_at: number;
  region_id: string;
  region: string;
  report_date: string;
  notes: string;
  status: string;
  maps: SeasonalMapRecord[];
  versions: SeasonalVersionMeta[];
  current_evidence: string | null;
  confirmation: SeasonalConfirmation | null;
  active: string | null;
  operations: Record<string, SeasonalOperation>;
  artifacts: Record<string, SeasonalObjectRef>;
  input_artifact?: SeasonalObjectRef | null;
}

export interface SeasonalInputManifest {
  case_id: string;
  report_date: string;
  report_month: string;
  region_id: string;
  region_label: string;
  calendar: CalendarSeason[];
  figure_ids: string[];
  figures: Array<{
    figure_id: string;
    path: string;
    sha256: string;
    metadata_note: string;
  }>;
  availability_note: string;
  limitations: string[];
}

export interface SeasonalEvidenceSignal {
  evidence_id: string;
  geography: string;
  signal: string;
  magnitude_as_read: string;
  legend_class: string;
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
  units: string;
  reference_baseline: string;
  period_as_read: string;
  valid_start: string;
  valid_end: string;
  issue_date: string;
  geographic_coverage: string;
  legend_as_read: string;
  readability: string;
  limitations: string[];
  signals: SeasonalEvidenceSignal[];
}

export interface SeasonalEvidenceDocument {
  maps: SeasonalEvidenceMap[];
}

export interface SeasonalReport {
  headline: string;
  paragraphs: Array<{
    block_id: string;
    text: string;
    evidence_ids: string[];
  }>;
  limitations: string[];
}

export interface SeasonalOperationDetail {
  operation: SeasonalOperation;
  output: {
    report?: SeasonalReport;
    initial_analysis?: unknown;
    review?: unknown;
    draft_review?: unknown;
    issue_resolutions?: unknown;
    feedback_resolutions?: unknown;
    analyst_comments?: string;
    [key: string]: unknown;
  } | null;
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
