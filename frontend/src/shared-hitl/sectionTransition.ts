export type PendingSectionTransition = {
  kind: "confirm" | "rewrite" | "reopen";
  targetUnitId?: string | null;
};

export type SectionTransitionMode =
  "idle" | "drafting" | "opening" | "rewriting" | "reopening" | "finalizing";

export type TransitionUnit = {
  unit_id: string;
  title: string;
  status:
    | "pending"
    | "drafting"
    | "awaiting_review"
    | "confirmed"
    | "needs_review"
    | "failed";
  drafting_position: number;
  invalidation_reasons: ReadonlyArray<string>;
  summary_refresh_required: boolean;
};

export type TransitionSessionLike = {
  status: string;
  active_operation_id?: string | null;
  active_unit_id?: string | null;
  evidence_version_id?: string | null;
};

export type TransitionUnitDetailLike = {
  unit: TransitionUnit;
  working_revision: unknown | null;
};

export type SectionTransitionInput = {
  session: TransitionSessionLike | null;
  units: ReadonlyArray<TransitionUnit>;
  detail: TransitionUnitDetailLike | null;
  hasDocument: boolean;
  draftNotice: string;
  pendingTransition: PendingSectionTransition | null;
  draftingCardMessage?: string;
};

export type SectionTransitionState = {
  mode: SectionTransitionMode;
  isActive: boolean;
  targetUnit: TransitionUnit | null;
  sectionIndex: number | null;
  totalSections: number;
  emptyHeading: string;
  cardTitle: string | null;
  cardMessage: string | null;
  outlineBadgeFor: (unit: TransitionUnit) => string;
};

const DEFAULT_DRAFTING_CARD_MESSAGE =
  "Drafting section prose from frozen MFI statistics, charts, and cited external sources. Confirmed sections are safely saved.";

function needsWork(unit: TransitionUnit): boolean {
  return unit.status !== "confirmed" || unit.invalidation_reasons.length > 0;
}

function positionOf(
  unit: TransitionUnit | null,
  units: ReadonlyArray<TransitionUnit>,
): number | null {
  if (!unit) return null;
  const idx = units.findIndex((u) => u.unit_id === unit.unit_id);
  return idx >= 0 ? idx + 1 : unit.drafting_position + 1;
}

function idleEmptyHeading(session: SectionTransitionInput["session"]): string {
  const status = session?.status ?? "";
  if (["review_complete", "completed", "assembling"].includes(status)) {
    return "Review complete";
  }
  if (status === "slice_complete") {
    return "Review slice finished";
  }
  if (status === "ready_for_drafting") {
    return "Ready to draft";
  }
  if (status === "operation_failed" && session?.evidence_version_id) {
    return "Drafting paused";
  }
  if (session?.evidence_version_id) {
    return "Section review";
  }
  return "Preparing your workspace";
}

export function resolveSectionTransition({
  session,
  units,
  detail,
  hasDocument,
  draftNotice,
  pendingTransition,
  draftingCardMessage = DEFAULT_DRAFTING_CARD_MESSAGE,
}: SectionTransitionInput): SectionTransitionState {
  const totalSections = units.length;
  const hasDraftingOperation =
    Boolean(draftNotice) ||
    (session?.status === "drafting" && Boolean(session.active_operation_id));
  const isActive = Boolean(pendingTransition) || hasDraftingOperation;

  const defaultBadge = (unit: TransitionUnit) =>
    unit.status.replaceAll("_", " ");

  if (!isActive) {
    return {
      mode: "idle",
      isActive: false,
      targetUnit: null,
      sectionIndex: null,
      totalSections,
      emptyHeading: idleEmptyHeading(session),
      cardTitle: null,
      cardMessage: null,
      outlineBadgeFor: defaultBadge,
    };
  }

  // 1. Rewriting the currently open section in-place
  const isRewriting =
    pendingTransition?.kind === "rewrite" ||
    (hasDocument &&
      detail !== null &&
      detail.unit.status === "drafting" &&
      session?.status === "drafting" &&
      Boolean(session.active_operation_id));

  if (isRewriting) {
    const rewriteTarget =
      (pendingTransition?.targetUnitId
        ? units.find((u) => u.unit_id === pendingTransition.targetUnitId)
        : null) ??
      (detail
        ? (units.find((u) => u.unit_id === detail.unit.unit_id) ?? detail.unit)
        : null);
    const sectionIndex = positionOf(rewriteTarget, units);
    const stepPrefix =
      sectionIndex && totalSections
        ? `Section ${sectionIndex} of ${totalSections} · `
        : "";
    return {
      mode: "rewriting",
      isActive: true,
      targetUnit: rewriteTarget,
      sectionIndex,
      totalSections,
      emptyHeading: rewriteTarget
        ? `Rewriting: ${rewriteTarget.title}…`
        : "Rewriting section…",
      cardTitle: `${stepPrefix}Rewriting section`,
      cardMessage:
        "Incorporating your instructions while keeping your submitted text saved in version history…",
      outlineBadgeFor: (unit) =>
        rewriteTarget?.unit_id === unit.unit_id
          ? "rewriting"
          : defaultBadge(unit),
    };
  }

  // 2. Reopening an earlier confirmed section
  if (pendingTransition?.kind === "reopen") {
    const reopenTarget =
      (pendingTransition.targetUnitId
        ? units.find((u) => u.unit_id === pendingTransition.targetUnitId)
        : null) ?? null;
    const sectionIndex = positionOf(reopenTarget, units);
    const stepPrefix =
      sectionIndex && totalSections
        ? `Section ${sectionIndex} of ${totalSections} · `
        : "";
    return {
      mode: "reopening",
      isActive: true,
      targetUnit: reopenTarget,
      sectionIndex,
      totalSections,
      emptyHeading: reopenTarget
        ? `Reopening: ${reopenTarget.title}…`
        : "Reopening section…",
      cardTitle: `${stepPrefix}Reopening section`,
      cardMessage:
        "Restoring your confirmed text and section context for editing…",
      outlineBadgeFor: (unit) =>
        reopenTarget?.unit_id === unit.unit_id
          ? "reopening"
          : defaultBadge(unit),
    };
  }

  // 3. Confirm handoff, Start report drafting, or active worker drafting
  // Skip session.active_unit_id if that unit is already confirmed (worker handoff gap).
  const activeCandidate = session?.active_unit_id
    ? (units.find((u) => u.unit_id === session.active_unit_id) ?? null)
    : null;
  const nextUnconfirmed = units.find(needsWork) ?? null;
  const targetUnit =
    (activeCandidate && needsWork(activeCandidate) ? activeCandidate : null) ??
    nextUnconfirmed;

  // 3A. All sections are confirmed; worker is completing final review transition
  if (!targetUnit && totalSections > 0 && units.every((u) => !needsWork(u))) {
    return {
      mode: "finalizing",
      isActive: true,
      targetUnit: null,
      sectionIndex: totalSections,
      totalSections,
      emptyHeading: "Finalizing review…",
      cardTitle: `All ${totalSections} ${totalSections === 1 ? "section" : "sections"} confirmed`,
      cardMessage:
        "Verifying section dependencies and finalizing your report workspace…",
      outlineBadgeFor: defaultBadge,
    };
  }

  const sectionIndex = positionOf(targetUnit, units);
  const stepPrefix =
    sectionIndex && totalSections
      ? `Section ${sectionIndex} of ${totalSections} · `
      : "";

  // 3B. Next unconfirmed section already has a saved draft (resuming without LLM call)
  if (
    targetUnit &&
    ["awaiting_review", "needs_review"].includes(targetUnit.status) &&
    !targetUnit.summary_refresh_required
  ) {
    return {
      mode: "opening",
      isActive: true,
      targetUnit,
      sectionIndex,
      totalSections,
      emptyHeading: `Opening: ${targetUnit.title}…`,
      cardTitle: `${stepPrefix}Opening saved draft`,
      cardMessage: "Restoring your saved section draft for review…",
      outlineBadgeFor: (unit) =>
        targetUnit.unit_id === unit.unit_id ? "opening" : defaultBadge(unit),
    };
  }

  // 3C. Generating a new or refreshed LLM section draft
  return {
    mode: "drafting",
    isActive: true,
    targetUnit,
    sectionIndex,
    totalSections,
    emptyHeading: targetUnit
      ? `Drafting: ${targetUnit.title}…`
      : "Starting section draft…",
    cardTitle: `${stepPrefix}Generating section draft`,
    cardMessage: draftingCardMessage,
    outlineBadgeFor: (unit) =>
      targetUnit?.unit_id === unit.unit_id ? "drafting" : defaultBadge(unit),
  };
}
