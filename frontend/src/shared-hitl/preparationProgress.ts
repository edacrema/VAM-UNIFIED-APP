export type PreparationStageId =
  "analysis" | "charts" | "retrieval" | "assembly";

export type PreparationStageState =
  "pending" | "active" | "done" | "paused" | "failed";

export type PreparationStage = {
  id: PreparationStageId;
  label: string;
  state: PreparationStageState;
};

export type ProviderSummary = {
  provider: "reliefweb" | "seerist" | "seasonal_map";
  displayName: string;
  status: "succeeded" | "no_results" | "failed";
  articleCount: number;
  diagnosticCode: string | null;
};

export type PreparationProgress = {
  isComplete: boolean;
  isPaused: boolean;
  isFailed: boolean;
  percent: number;
  activeStageIndex: number;
  stages: PreparationStage[];
  message: string;
  summaryLabel: string;
  figures: {
    total: number;
    settled: number;
    ready: number;
    notApplicable: number;
    failed: number;
  };
  includedSources: number;
  providerSummaries: ProviderSummary[];
};

export interface PreparationFigureStatusLike {
  figure_id: string;
  status: "pending" | "ready" | "not_applicable" | "failed";
}

export interface PreparationSourceOutcomeLike {
  provider: "reliefweb" | "seerist" | "seasonal_map";
  status: "succeeded" | "no_results" | "failed";
  sources?: ReadonlyArray<unknown>;
  diagnostic_code?: string | null;
}

export interface PreparationEvidenceFigureLike {
  figure_id: string;
  status: "ready" | "not_applicable";
  schema_version?: "1";
  image?: unknown;
  input_data?: unknown;
  metadata?: unknown;
  reason?: string | null;
  section_ids?: ReadonlyArray<string>;
  dimension_ids?: ReadonlyArray<string>;
  market_keys?: ReadonlyArray<string>;
}

export type PreparationProgressOptions = {
  stageLabels?: Partial<Record<PreparationStageId, string>>;
  analysisActiveMessage?: string;
  analysisFailedMessage?: string;
};

export type PreparationProgressInput = PreparationProgressOptions & {
  preparation: {
    status:
      | "pending"
      | "running"
      | "partial"
      | "failed"
      | "ready"
      | "configuring"
      | "awaiting_evidence_review";
    analysis?: "pending" | "succeeded" | "failed";
    figures: ReadonlyArray<PreparationFigureStatusLike>;
    retrieval:
      | "not_implemented"
      | "pending"
      | "running"
      | "succeeded"
      | "awaiting_decision"
      | "limited"
      | "ready";
    context_analysis: string;
    frozen_evidence_ready: boolean;
    graph_namespace: string;
  };
  sources?: {
    outcomes: ReadonlyArray<PreparationSourceOutcomeLike>;
    retry_providers: ReadonlyArray<string>;
  } | null;
  evidence?: {
    citations: ReadonlyArray<unknown>;
    figures: ReadonlyArray<PreparationEvidenceFigureLike>;
    source_outcomes: ReadonlyArray<PreparationSourceOutcomeLike>;
  } | null;
  sessionStatus?: string | null;
  hasActiveOperation?: boolean;
};

const DEFAULT_STAGE_DEFS: ReadonlyArray<{
  id: PreparationStageId;
  label: string;
}> = [
  { id: "analysis", label: "Statistical analysis" },
  { id: "charts", label: "Chart generation" },
  { id: "retrieval", label: "External context" },
  { id: "assembly", label: "Workspace assembly" },
];

const DEFAULT_ANALYSIS_ACTIVE_MESSAGE =
  "Analyzing MFI market data, dimension scores, and annex coverage…";
const DEFAULT_ANALYSIS_FAILED_MESSAGE =
  "Statistical analysis stopped due to an operation failure. Retry the failed operation below.";

export function formatFileSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

function providerDisplayName(
  provider: "reliefweb" | "seerist" | "seasonal_map",
): string {
  if (provider === "seasonal_map") return "Forecast maps";
  return provider === "reliefweb" ? "ReliefWeb" : "Seerist";
}

function buildStages(
  states: [
    PreparationStageState,
    PreparationStageState,
    PreparationStageState,
    PreparationStageState,
  ],
  stageLabels?: Partial<Record<PreparationStageId, string>>,
): PreparationStage[] {
  return DEFAULT_STAGE_DEFS.map((def, index) => ({
    id: def.id,
    label: stageLabels?.[def.id] ?? def.label,
    state: states[index]!,
  }));
}

export function computePreparationProgress({
  preparation,
  sources = null,
  evidence = null,
  sessionStatus = null,
  hasActiveOperation = false,
  stageLabels,
  analysisActiveMessage = DEFAULT_ANALYSIS_ACTIVE_MESSAGE,
  analysisFailedMessage = DEFAULT_ANALYSIS_FAILED_MESSAGE,
}: PreparationProgressInput): PreparationProgress {
  const figureItems = evidence?.figures ?? preparation.figures;
  const totalFigures = preparation.figures.length;
  const readyFigures = figureItems.filter((f) => f.status === "ready").length;
  const notApplicableFigures = figureItems.filter(
    (f) => f.status === "not_applicable",
  ).length;
  const failedFigures = preparation.figures.filter(
    (f) => f.status === "failed",
  ).length;
  const settledFigures = preparation.figures.filter(
    (f) =>
      f.status === "ready" ||
      f.status === "not_applicable" ||
      f.status === "failed",
  ).length;

  const rawOutcomes = evidence?.source_outcomes ?? sources?.outcomes ?? [];
  const providerSummaries: ProviderSummary[] = rawOutcomes.map((o) => ({
    provider: o.provider,
    displayName: providerDisplayName(o.provider),
    status: o.status,
    articleCount: o.sources?.length ?? 0,
    diagnosticCode: o.diagnostic_code ?? null,
  }));

  const includedSources = evidence
    ? evidence.citations.length
    : providerSummaries.reduce((sum, p) => sum + p.articleCount, 0);

  const summaryLabel =
    preparation.graph_namespace === "so-preparation-v1"
      ? `Preparation complete · ${readyFigures} forecast ${
          readyFigures === 1 ? "map" : "maps"
        } ready · ${includedSources} confirmed map ${
          includedSources === 1 ? "signal" : "signals"
        } included`
      : `Preparation complete · ${readyFigures} ${
          readyFigures === 1 ? "chart" : "charts"
        } ready · ${includedSources} external ${
          includedSources === 1 ? "source" : "sources"
        } included`;

  const figures = {
    total: totalFigures,
    settled: settledFigures,
    ready: readyFigures,
    notApplicable: notApplicableFigures,
    failed: failedFigures,
  };

  const isComplete =
    Boolean(evidence) || Boolean(preparation.frozen_evidence_ready);

  if (isComplete) {
    return {
      isComplete: true,
      isPaused: false,
      isFailed: false,
      percent: 100,
      activeStageIndex: 3,
      stages: buildStages(["done", "done", "done", "done"], stageLabels),
      message:
        "All quantitative evidence, charts, and external context have been verified and frozen.",
      summaryLabel,
      figures,
      includedSources,
      providerSummaries,
    };
  }

  const operationFailed = sessionStatus === "operation_failed";

  // Stage 1 (0% -> 15%): Statistical analysis
  if (preparation.analysis !== "succeeded") {
    const failed = preparation.analysis === "failed" || operationFailed;
    const percent =
      failed || preparation.status === "running"
        ? 10
        : preparation.status === "pending"
          ? 5
          : 10;
    return {
      isComplete: false,
      isPaused: false,
      isFailed: failed,
      percent,
      activeStageIndex: 0,
      stages: buildStages(
        [failed ? "failed" : "active", "pending", "pending", "pending"],
        stageLabels,
      ),
      message: failed ? analysisFailedMessage : analysisActiveMessage,
      summaryLabel,
      figures,
      includedSources,
      providerSummaries,
    };
  }

  // Stage 2 (15% -> 65%): Chart generation
  const chartsStillRunning =
    (totalFigures === 0 && preparation.retrieval === "pending") ||
    settledFigures < totalFigures ||
    preparation.graph_namespace === "mfi-preparation-v1" ||
    (failedFigures > 0 &&
      (preparation.status === "failed" || preparation.retrieval === "pending"));

  if (chartsStillRunning) {
    const ratio = totalFigures > 0 ? settledFigures / totalFigures : 0;
    const percent = Math.min(65, 15 + Math.round(ratio * 50));
    const failed = preparation.status === "failed" || operationFailed;
    const paused =
      !failed &&
      sessionStatus === "preparation_incomplete" &&
      !hasActiveOperation;
    const message = failed
      ? `Chart generation stopped (${settledFigures} of ${totalFigures} processed, ${failedFigures} failed). Retry the failed operation below.`
      : paused
        ? `Analytical charts ready (${readyFigures} ready). Continue preparation below to finish workspace setup.`
        : totalFigures > 0
          ? `Generating assessment charts and maps (${settledFigures} of ${totalFigures} processed, ${readyFigures} ready)…`
          : "Preparing assessment chart specifications…";

    return {
      isComplete: false,
      isPaused: paused,
      isFailed: failed,
      percent,
      activeStageIndex: 1,
      stages: buildStages(
        [
          "done",
          failed ? "failed" : paused ? "paused" : "active",
          "pending",
          "pending",
        ],
        stageLabels,
      ),
      message,
      summaryLabel,
      figures,
      includedSources,
      providerSummaries,
    };
  }

  // Stage 3 (65% -> 85%): External context retrieval
  const isAwaitingDecision =
    sessionStatus === "awaiting_context_decision" ||
    (preparation.retrieval === "awaiting_decision" && !hasActiveOperation);
  const retryingCount = sources?.retry_providers?.length ?? 0;
  const retrievalActive =
    isAwaitingDecision ||
    preparation.retrieval === "pending" ||
    preparation.retrieval === "running" ||
    (preparation.retrieval === "awaiting_decision" && retryingCount > 0);

  if (retrievalActive) {
    const settledProviders = Math.max(
      0,
      providerSummaries.length - retryingCount,
    );
    if (isAwaitingDecision) {
      return {
        isComplete: false,
        isPaused: true,
        isFailed: false,
        percent: 80,
        activeStageIndex: 2,
        stages: buildStages(["done", "done", "paused", "pending"], stageLabels),
        message:
          "Preparation paused — external source retrieval needs your decision below (retry failed sources or continue with available evidence).",
        summaryLabel,
        figures,
        includedSources,
        providerSummaries,
      };
    }

    if (operationFailed) {
      return {
        isComplete: false,
        isPaused: false,
        isFailed: true,
        percent: 75,
        activeStageIndex: 2,
        stages: buildStages(["done", "done", "failed", "pending"], stageLabels),
        message:
          "External context retrieval stopped due to an operation failure. Retry the failed operation below.",
        summaryLabel,
        figures,
        includedSources,
        providerSummaries,
      };
    }

    const percent =
      preparation.retrieval === "pending"
        ? 66
        : settledProviders === 0
          ? 70
          : settledProviders === 1
            ? 78
            : 84;

    const finishedProvider =
      settledProviders === 1
        ? providerSummaries.find(
            (p) => !sources?.retry_providers?.includes(p.provider),
          )
        : undefined;

    const message = finishedProvider
      ? `Retrieving humanitarian and security context from ReliefWeb and Seerist (${finishedProvider.displayName} complete)…`
      : "Retrieving humanitarian and security context from ReliefWeb and Seerist…";

    return {
      isComplete: false,
      isPaused: false,
      isFailed: false,
      percent,
      activeStageIndex: 2,
      stages: buildStages(["done", "done", "active", "pending"], stageLabels),
      message,
      summaryLabel,
      figures,
      includedSources,
      providerSummaries,
    };
  }

  // Stage 4 (85% -> 99%): Workspace assembly & evidence freeze
  const failed = operationFailed;
  return {
    isComplete: false,
    isPaused: false,
    isFailed: failed,
    percent: failed ? 90 : 92,
    activeStageIndex: 3,
    stages: buildStages(
      ["done", "done", "done", failed ? "failed" : "active"],
      stageLabels,
    ),
    message: failed
      ? "Workspace assembly stopped due to an operation failure. Retry the failed operation below."
      : "Freezing verified evidence, citations, and assembling the report outline…",
    summaryLabel,
    figures,
    includedSources,
    providerSummaries,
  };
}
