import { describe, expect, it } from "vitest";
import type { Schema } from "../src/api/workspace";
import {
  computePreparationProgress,
  formatFileSize,
  type PreparationProgressInput,
} from "../src/features/mfi-drafter/preparationProgress";

type TestFigure = Schema["PreparedFigure"];
type TestOutcome = Schema["PublicSourceOutcome"];

function makeFigure(
  id: string,
  status: TestFigure["status"] = "pending",
): TestFigure {
  return {
    figure_id: id,
    status,
    coverage: {},
    dimension_ids: [],
    market_keys: [],
    schema_version: "1",
    unit_ids: [],
  };
}

function makeOutcome(
  provider: "reliefweb" | "seerist",
  status: TestOutcome["status"],
  articleCount = 0,
  diagnosticCode: string | null = null,
): TestOutcome {
  return {
    attempt: 1,
    completed_at: "2026-08-01T00:00:00Z",
    diagnostic_code: diagnosticCode,
    outcome_id: `00000000-0000-0000-0000-00000000000${provider === "reliefweb" ? "1" : "2"}`,
    provider,
    revision: 0,
    schema_version: "1",
    sources: Array.from({ length: articleCount }, (_, idx) => ({
      label: `S${idx + 1}`,
      provider,
      schema_version: "1" as const,
      source: provider === "reliefweb" ? "ReliefWeb" : "Seerist",
      source_id: `00000000-0000-0000-0000-00000000010${idx}`,
      title: `Article ${idx}`,
    })),
    status,
  };
}

function basePrep(
  overrides: Partial<PreparationProgressInput["preparation"]> = {},
): PreparationProgressInput["preparation"] {
  return {
    status: "pending",
    analysis: "pending",
    figures: [],
    retrieval: "pending",
    context_analysis: "pending",
    frozen_evidence_ready: false,
    graph_namespace: "mfi-preparation-v3",
    ...overrides,
  };
}

describe("formatFileSize", () => {
  it("formats bytes, kilobytes, and megabytes cleanly", () => {
    expect(formatFileSize(-5)).toBe("0 B");
    expect(formatFileSize(512)).toBe("512 B");
    expect(formatFileSize(1536)).toBe("1.5 KB");
    expect(formatFileSize(4.7 * 1024 * 1024)).toBe("4.7 MB");
  });
});

describe("computePreparationProgress", () => {
  it("advances monotonically from 0% -> 100% across all 4 preparation stages", () => {
    const step1Pending = computePreparationProgress({
      preparation: basePrep({ status: "pending", analysis: "pending" }),
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step1Pending.activeStageIndex).toBe(0);
    expect(step1Pending.percent).toBe(5);
    expect(step1Pending.message).toContain("Analyzing MFI market data");

    const step1Running = computePreparationProgress({
      preparation: basePrep({ status: "running", analysis: "pending" }),
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step1Running.percent).toBe(10);

    const figures0 = [
      makeFigure("f1", "pending"),
      makeFigure("f2", "pending"),
      makeFigure("f3", "pending"),
      makeFigure("f4", "not_applicable"),
    ];
    const step2Early = computePreparationProgress({
      preparation: basePrep({
        status: "running",
        analysis: "succeeded",
        figures: figures0,
      }),
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step2Early.activeStageIndex).toBe(1);
    expect(step2Early.percent).toBe(28);
    expect(step2Early.message).toContain("1 of 4 processed, 0 ready");

    const figuresMid = [
      makeFigure("f1", "ready"),
      makeFigure("f2", "ready"),
      makeFigure("f3", "pending"),
      makeFigure("f4", "not_applicable"),
    ];
    const step2Mid = computePreparationProgress({
      preparation: basePrep({
        status: "running",
        analysis: "succeeded",
        figures: figuresMid,
      }),
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step2Mid.activeStageIndex).toBe(1);
    expect(step2Mid.percent).toBe(53);
    expect(step2Mid.message).toContain("3 of 4 processed, 2 ready");

    const figuresDone = [
      makeFigure("f1", "ready"),
      makeFigure("f2", "ready"),
      makeFigure("f3", "ready"),
      makeFigure("f4", "not_applicable"),
    ];
    const step3Start = computePreparationProgress({
      preparation: basePrep({
        status: "running",
        analysis: "succeeded",
        figures: figuresDone,
        retrieval: "running",
      }),
      sources: { outcomes: [], retry_providers: [] },
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step3Start.activeStageIndex).toBe(2);
    expect(step3Start.percent).toBe(70);
    expect(step3Start.message).toContain("ReliefWeb and Seerist");

    const step3Half = computePreparationProgress({
      preparation: basePrep({
        status: "running",
        analysis: "succeeded",
        figures: figuresDone,
        retrieval: "running",
      }),
      sources: {
        outcomes: [makeOutcome("reliefweb", "succeeded", 4)],
        retry_providers: [],
      },
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step3Half.percent).toBe(78);
    expect(step3Half.message).toContain("ReliefWeb complete");

    const step4 = computePreparationProgress({
      preparation: basePrep({
        status: "running",
        analysis: "succeeded",
        figures: figuresDone,
        retrieval: "succeeded",
      }),
      sources: {
        outcomes: [
          makeOutcome("reliefweb", "succeeded", 4),
          makeOutcome("seerist", "succeeded", 3),
        ],
        retry_providers: [],
      },
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(step4.activeStageIndex).toBe(3);
    expect(step4.percent).toBe(92);
    expect(step4.message).toContain("Freezing verified evidence");

    const completed = computePreparationProgress({
      preparation: basePrep({
        status: "ready",
        analysis: "succeeded",
        figures: figuresDone,
        retrieval: "succeeded",
        context_analysis: "integrated_drafting",
        frozen_evidence_ready: true,
      }),
      evidence: {
        citations: Array.from(
          { length: 7 },
          (_, i) =>
            ({
              label: `S${i + 1}`,
              provider: "reliefweb",
              schema_version: "1",
              source: "ReliefWeb",
              source_id: `id-${i}`,
              title: `T${i}`,
            }) satisfies Schema["SourceCitation"],
        ),
        figures: [
          { figure_id: "f1", status: "ready", schema_version: "1" },
          { figure_id: "f2", status: "ready", schema_version: "1" },
          { figure_id: "f3", status: "ready", schema_version: "1" },
          { figure_id: "f4", status: "not_applicable", schema_version: "1" },
        ],
        source_outcomes: [
          makeOutcome("reliefweb", "succeeded", 4),
          makeOutcome("seerist", "succeeded", 3),
        ],
      },
      sessionStatus: "ready_for_drafting",
      hasActiveOperation: false,
    });
    expect(completed.isComplete).toBe(true);
    expect(completed.percent).toBe(100);
    expect(completed.summaryLabel).toBe(
      "Preparation complete · 3 charts ready · 7 external sources included",
    );
    expect(completed.stages.every((s) => s.state === "done")).toBe(true);

    const sequence = [
      step1Pending.percent,
      step1Running.percent,
      step2Early.percent,
      step2Mid.percent,
      step3Start.percent,
      step3Half.percent,
      step4.percent,
      completed.percent,
    ];
    for (let i = 1; i < sequence.length; i++) {
      expect(sequence[i]).toBeGreaterThan(sequence[i - 1]!);
    }
  });

  it("reflects paused state when awaiting analyst context decision", () => {
    const figuresDone = [makeFigure("f1", "ready")];
    const paused = computePreparationProgress({
      preparation: basePrep({
        status: "partial",
        analysis: "succeeded",
        figures: figuresDone,
        retrieval: "awaiting_decision",
      }),
      sources: {
        outcomes: [
          makeOutcome("reliefweb", "succeeded", 2),
          makeOutcome("seerist", "failed", 0, "provider_timeout"),
        ],
        retry_providers: [],
      },
      sessionStatus: "awaiting_context_decision",
      hasActiveOperation: false,
    });
    expect(paused.isPaused).toBe(true);
    expect(paused.isComplete).toBe(false);
    expect(paused.stages[2]?.state).toBe("paused");
    expect(paused.message).toContain("Preparation paused");
  });

  it("moves to stage 4 when continuing with available evidence after source failure", () => {
    const figuresDone = [makeFigure("f1", "ready")];
    const continuing = computePreparationProgress({
      preparation: basePrep({
        status: "partial",
        analysis: "succeeded",
        figures: figuresDone,
        retrieval: "awaiting_decision",
      }),
      sources: {
        outcomes: [
          makeOutcome("reliefweb", "succeeded", 2),
          makeOutcome("seerist", "failed", 0, "provider_timeout"),
        ],
        retry_providers: [],
      },
      sessionStatus: "preparing",
      hasActiveOperation: true,
    });
    expect(continuing.activeStageIndex).toBe(3);
    expect(continuing.percent).toBe(92);
  });

  it("marks the active stage as failed when session enters operation_failed", () => {
    const failed = computePreparationProgress({
      preparation: basePrep({
        status: "failed",
        analysis: "succeeded",
        figures: [makeFigure("f1", "failed")],
      }),
      sessionStatus: "operation_failed",
      hasActiveOperation: false,
    });
    expect(failed.isFailed).toBe(true);
    expect(failed.activeStageIndex).toBe(1);
    expect(failed.stages[1]?.state).toBe("failed");
    expect(failed.message).toContain("1 failed");
  });
});
