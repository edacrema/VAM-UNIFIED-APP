import { describe, expect, it } from "vitest";
import {
  resolveSectionTransition,
  type TransitionUnit,
} from "../src/features/mfi-drafter/sectionTransition";

function makeUnit(
  index: number,
  title: string,
  status: TransitionUnit["status"] = "pending",
  overrides: Partial<TransitionUnit> = {},
): TransitionUnit {
  return {
    unit_id: `unit-${index}`,
    title,
    status,
    drafting_position: index,
    invalidation_reasons: [],
    summary_refresh_required: false,
    ...overrides,
  };
}

describe("resolveSectionTransition", () => {
  it("skips a just-confirmed active_unit_id during worker handoff and targets the next pending section", () => {
    const units = [
      makeUnit(0, "Availability", "confirmed"),
      makeUnit(1, "Access", "pending"),
      makeUnit(2, "Executive summary", "pending"),
    ];
    const state = resolveSectionTransition({
      session: {
        status: "drafting",
        active_operation_id: "op-2",
        // Backend commit_editor leaves active_unit_id pointing at unit-0 until select_unit runs
        active_unit_id: "unit-0",
        evidence_version_id: "ev-1",
      },
      units,
      detail: null,
      hasDocument: false,
      draftNotice: "",
      pendingTransition: { kind: "confirm" },
    });

    expect(state.mode).toBe("drafting");
    expect(state.targetUnit?.unit_id).toBe("unit-1");
    expect(state.sectionIndex).toBe(2);
    expect(state.totalSections).toBe(3);
    expect(state.emptyHeading).toBe("Drafting: Access…");
    expect(state.cardTitle).toBe("Section 2 of 3 · Generating section draft");
    expect(state.outlineBadgeFor(units[0]!)).toBe("confirmed");
    expect(state.outlineBadgeFor(units[1]!)).toBe("drafting");
  });

  it("shows Finalizing review instead of Preparing your workspace when the final section is confirmed", () => {
    const units = [
      makeUnit(0, "Availability", "confirmed"),
      makeUnit(1, "Executive summary", "confirmed"),
    ];
    const state = resolveSectionTransition({
      session: {
        status: "drafting",
        active_operation_id: "op-final",
        active_unit_id: "unit-1",
        evidence_version_id: "ev-1",
      },
      units,
      detail: null,
      hasDocument: false,
      draftNotice: "",
      pendingTransition: { kind: "confirm" },
    });

    expect(state.mode).toBe("finalizing");
    expect(state.targetUnit).toBeNull();
    expect(state.emptyHeading).toBe("Finalizing review…");
    expect(state.cardTitle).toBe("All 2 sections confirmed");
  });

  it("distinguishes resuming an already-saved suspended draft from generating a new LLM draft", () => {
    const units = [
      makeUnit(0, "Availability", "confirmed"),
      makeUnit(1, "Access", "awaiting_review"),
      makeUnit(2, "Executive summary", "pending"),
    ];
    const state = resolveSectionTransition({
      session: {
        status: "drafting",
        active_operation_id: "op-resume",
        active_unit_id: "unit-0",
        evidence_version_id: "ev-1",
      },
      units,
      detail: null,
      hasDocument: false,
      draftNotice: "",
      pendingTransition: { kind: "confirm" },
    });

    expect(state.mode).toBe("opening");
    expect(state.targetUnit?.unit_id).toBe("unit-1");
    expect(state.emptyHeading).toBe("Opening: Access…");
    expect(state.outlineBadgeFor(units[1]!)).toBe("opening");
  });

  it("handles in-place Rewrite section and Reopen section transitions cleanly", () => {
    const units = [
      makeUnit(0, "Availability", "confirmed"),
      makeUnit(1, "Access", "drafting"),
    ];

    const rewriteState = resolveSectionTransition({
      session: {
        status: "drafting",
        active_operation_id: "op-rewrite",
        active_unit_id: "unit-1",
        evidence_version_id: "ev-1",
      },
      units,
      detail: {
        unit: units[1]! as never,
        working_revision: { revision_id: "rev-1" } as never,
      },
      hasDocument: true,
      draftNotice: "",
      pendingTransition: { kind: "rewrite", targetUnitId: "unit-1" },
    });

    expect(rewriteState.mode).toBe("rewriting");
    expect(rewriteState.targetUnit?.unit_id).toBe("unit-1");
    expect(rewriteState.cardTitle).toBe("Section 2 of 2 · Rewriting section");
    expect(rewriteState.outlineBadgeFor(units[1]!)).toBe("rewriting");

    const reopenState = resolveSectionTransition({
      session: {
        status: "drafting",
        active_operation_id: "op-reopen",
        active_unit_id: "unit-0",
        evidence_version_id: "ev-1",
      },
      units,
      detail: null,
      hasDocument: false,
      draftNotice: "",
      pendingTransition: { kind: "reopen", targetUnitId: "unit-0" },
    });

    expect(reopenState.mode).toBe("reopening");
    expect(reopenState.targetUnit?.unit_id).toBe("unit-0");
    expect(reopenState.emptyHeading).toBe("Reopening: Availability…");
    expect(reopenState.cardTitle).toBe("Section 1 of 2 · Reopening section");
    expect(reopenState.outlineBadgeFor(units[0]!)).toBe("reopening");
  });

  it("never returns Preparing your workspace once evidence_version_id is present", () => {
    const idleWithEvidence = resolveSectionTransition({
      session: {
        status: "awaiting_review",
        active_operation_id: null,
        active_unit_id: null,
        evidence_version_id: "ev-1",
      },
      units: [],
      detail: null,
      hasDocument: false,
      draftNotice: "",
      pendingTransition: null,
    });
    expect(idleWithEvidence.emptyHeading).toBe("Section review");

    const idlePreEvidence = resolveSectionTransition({
      session: {
        status: "preparing",
        active_operation_id: "op-prep",
        active_unit_id: null,
        evidence_version_id: null,
      },
      units: [],
      detail: null,
      hasDocument: false,
      draftNotice: "",
      pendingTransition: null,
    });
    expect(idlePreEvidence.emptyHeading).toBe("Preparing your workspace");
  });
});
