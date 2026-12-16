import { useEffect, useRef, useState, type ReactNode } from "react";
import type { CanonicalDocument, Source } from "./codec";
import EvidencePanel, {
  type EvidenceManifestLike,
  type PreparationLike,
  type SourceOutcomeLike,
} from "./EvidencePanel";
import ReviewerWarningsBanner, {
  type ReviewerWarningItem,
} from "./ReviewerWarningsBanner";
import {
  modelFailureMessage,
  type FailureDiagnosticOperationLike,
} from "./modelFailure";
import {
  computePreparationProgress,
  type PreparationProgressInput,
  type PreparationProgressOptions,
  type PreparationSourceOutcomeLike,
} from "./preparationProgress";
import ReportPanel, { type ExportFormatOption } from "./ReportPanel";
import SectionEditor from "./SectionEditor";
import {
  resolveSectionTransition,
  type PendingSectionTransition,
  type TransitionUnit,
} from "./sectionTransition";
import {
  ApiFailure,
  requestId,
  type DraftSubmissionResult,
  type HitlWorkspaceClient,
  type HitlWorkspaceSchemaConstraint,
} from "./workspaceClient";

export type DraftCommand = {
  request_id: string;
  expected_session_revision: number;
  max_units?: number;
  expected_operation_attempt?: number;
  timeout_seconds?: number;
};

type DraftSubmission = {
  path: string;
  body: DraftCommand;
  acknowledgement: Promise<DraftSubmissionResult>;
};

export interface HitlSessionReviewUnit extends TransitionUnit {
  revision: number;
  confirmed_revision_id?: string | null;
  dependencies: unknown[];
  working_comment: string;
}

export interface HitlSessionTextRevision {
  revision_id: string;
  origin: string;
  created_at: string;
  plain_text: string;
  document: CanonicalDocument;
  comment?: string | null;
}

export interface HitlSessionUnitDetail<
  TUnit extends HitlSessionReviewUnit = HitlSessionReviewUnit,
  TRevision extends HitlSessionTextRevision = HitlSessionTextRevision,
> {
  unit: TUnit;
  working_revision: TRevision | null;
  confirmed_revision: TRevision | null;
  review_id?: string | null;
  history: TRevision[];
  reviewer_warnings?: ReviewerWarningItem[];
}

export interface HitlSessionOperationLike extends FailureDiagnosticOperationLike {
  operation_id: string;
  request_id: string;
  kind: string;
  status: string;
  attempt: number;
  started_at?: string | null;
  ended_at?: string | null;
}

export interface HitlSessionViewSchema extends HitlWorkspaceSchemaConstraint {
  ReportSession: HitlWorkspaceSchemaConstraint["ReportSession"] & {
    country: string;
    report_title?: string | null;
    status: string;
    active_operation_id?: string | null;
    limitations: string[];
  };
  AnalyticalPreparation: HitlWorkspaceSchemaConstraint["AnalyticalPreparation"] &
    PreparationProgressInput["preparation"] &
    PreparationLike;
  PublicSourceState: {
    outcomes: Array<
      PreparationSourceOutcomeLike &
        SourceOutcomeLike & {
          outcome_id: string;
          revision: number;
        }
    >;
    retry_providers: string[];
  };
  PublicEvidenceManifest: EvidenceManifestLike &
    NonNullable<PreparationProgressInput["evidence"]> & {
      citations: Source[];
    };
  ReviewUnit: HitlSessionReviewUnit;
  UnitPlan: {
    units: HitlSessionReviewUnit[];
  };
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
  PublicOperation: HitlSessionOperationLike;
  SessionOperations: {
    operations: HitlSessionOperationLike[];
    next_cursor?: string | null;
  };
}

export interface HitlSessionViewProps<TSchema extends HitlSessionViewSchema> {
  sessionId: string;
  client: HitlWorkspaceClient<TSchema>;
  startDraftPath: string;
  isFullReview: (session: TSchema["ReportSession"]) => boolean;
  supportsContinuePreparation?: boolean;
  supportsSliceContinue?: boolean;
  renderSessionMeta: (session: TSchema["ReportSession"] | null) => ReactNode;
  preparationHeaderTitle?: string;
  preparationProgressOptions?: PreparationProgressOptions;
  draftingCardMessage?: string;
  coverageCaption?: string;
  figureAltFallback?: string;
  chartsTabLabel?: string;
  sourcesTabLabel?: string;
  reportBlockingReasonOverrides?: Record<string, string>;
  exportFormats?: ReadonlyArray<ExportFormatOption>;
  headerExtras?: (session: TSchema["ReportSession"] | null) => ReactNode;
  retryTimeoutOptions?: ReadonlyArray<number>;
  onDirtyChange?: (dirty: boolean) => void;
}

export default function HitlSessionView<TSchema extends HitlSessionViewSchema>({
  sessionId,
  client,
  startDraftPath,
  isFullReview,
  supportsContinuePreparation = false,
  supportsSliceContinue = false,
  renderSessionMeta,
  preparationHeaderTitle = "Preparing assessment workspace",
  preparationProgressOptions,
  draftingCardMessage,
  coverageCaption = "Assessment coverage",
  figureAltFallback = "assessment values",
  chartsTabLabel,
  sourcesTabLabel,
  reportBlockingReasonOverrides,
  exportFormats,
  headerExtras,
  retryTimeoutOptions,
  onDirtyChange,
}: HitlSessionViewProps<TSchema>) {
  const [session, setSession] = useState<TSchema["ReportSession"] | null>(null);
  const [preparation, setPreparation] = useState<
    TSchema["AnalyticalPreparation"] | null
  >(null);
  const [sources, setSources] = useState<TSchema["PublicSourceState"] | null>(
    null,
  );
  const [evidence, setEvidence] = useState<
    TSchema["PublicEvidenceManifest"] | null
  >(null);
  const [units, setUnits] = useState<TSchema["ReviewUnit"][]>([]);
  const [detail, setDetail] = useState<TSchema["UnitDetail"] | null>(null);
  const [prior, setPrior] = useState<TSchema["UnitDetail"] | null>(null);
  const [selectedSource, setSelectedSource] = useState<string | null>(null);
  const [actionBusy, setBusy] = useState(false);
  const [draftSubmission, setDraftSubmission] =
    useState<DraftSubmission | null>(null);
  const [draftNotice, setDraftNotice] = useState("");
  const [pendingTransition, setPendingTransition] =
    useState<PendingSectionTransition | null>(null);
  const [canResend, setCanResend] = useState(false);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const busy = actionBusy || !!draftNotice;
  const [saveState, setSaveState] = useState("No working draft yet");
  const [error, setError] = useState("");
  const [document, setDocument] = useState<CanonicalDocument | null>(null);
  const [comment, setComment] = useState("");
  const localComment = useRef("");
  const [historyVersion, setHistoryVersion] =
    useState<HitlSessionTextRevision | null>(null);
  const local = useRef<CanonicalDocument | null>(null);
  const dirty = useRef(false);
  const dirtyCallbackRef = useRef(onDirtyChange);
  const version = useRef(0);
  const authority = useRef<{
    session: TSchema["ReportSession"];
    detail: TSchema["UnitDetail"];
  } | null>(null);
  const saving = useRef<Promise<void> | null>(null);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const locked = useRef(false);
  const poll = useRef<ReturnType<typeof setTimeout> | null>(null);
  const heading = useRef<HTMLHeadingElement>(null);

  useEffect(() => {
    dirtyCallbackRef.current = onDirtyChange;
  }, [onDirtyChange]);

  function setDirty(nextDirty: boolean) {
    dirty.current = nextDirty;
    dirtyCallbackRef.current?.(nextDirty);
  }

  useEffect(() => {
    const warn = (event: BeforeUnloadEvent) => {
      if (dirty.current) {
        event.preventDefault();
        event.returnValue = "";
      }
    };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, []);

  useEffect(
    () => () => {
      if (timer.current) clearTimeout(timer.current);
      dirtyCallbackRef.current?.(false);
    },
    [],
  );

  useEffect(() => {
    let alive = true;
    const controller = new AbortController();
    const signal = controller.signal;
    let tracking = draftSubmission;
    let replayed = false;
    let operationId: string | undefined;
    let rejection = "";
    async function restore() {
      try {
        if (tracking) {
          const acknowledgement = await tracking.acknowledgement;
          if (!alive) return;
          if (acknowledgement.rejection) {
            rejection = acknowledgement.rejection;
            setError(rejection);
          } else {
            operationId ??= acknowledgement.operationId;
            if (!operationId)
              setDraftNotice(
                "Checking whether the drafting request was accepted…",
              );
            const operation = operationId
              ? await client.read<"PublicOperation">(
                  client.sessionPath(sessionId) + "/operations/" + operationId,
                  signal,
                )
              : await client.findDraftOperation(
                  sessionId,
                  tracking.body.request_id,
                  signal,
                );
            if (!alive) return;
            if (!operation) {
              if (!replayed) {
                replayed = true;
                setDraftNotice("Confirming the same drafting request…");
                tracking = {
                  ...tracking,
                  acknowledgement: client.submitDraft(
                    client.sessionPath(sessionId) + tracking.path,
                    tracking.body,
                  ),
                };
                poll.current = setTimeout(() => void restore(), 0);
                return;
              }
              setCanResend(true);
              setDraftNotice("Drafting request not yet found. Checking again…");
              setError(acknowledgement.unconfirmed ?? "");
              poll.current = setTimeout(() => void restore(), 5000);
              return;
            }
            setCanResend(false);
            operationId = operation.operation_id;
            setError("");
            if (
              operation.status === "pending" ||
              operation.status === "running"
            ) {
              setDraftNotice(
                operation.status === "pending"
                  ? "Section draft queued…"
                  : "Generating section draft…",
              );
              poll.current = setTimeout(() => void restore(), 1000);
              return;
            }
            setDraftNotice("Loading the saved section…");
          }
          tracking = null;
        }
        const snapshot = await client.loadWorkspaceSnapshot(sessionId, signal);
        const next = snapshot.session;
        if (!alive) return;
        setPreparation(snapshot.preparation);
        setSources(snapshot.sources);
        setEvidence(snapshot.evidence);
        setUnits((snapshot.plan?.units ?? []) as TSchema["ReviewUnit"][]);
        const isStaleConfirmedDuringDraft =
          next.status === "drafting" &&
          Boolean(next.active_operation_id) &&
          snapshot.detail?.unit.status === "confirmed";
        if (snapshot.detail && !isStaleConfirmedDuringDraft) {
          const target = snapshot.detail;
          setDetail(target);
          if (target.working_revision && !dirty.current && !saving.current) {
            authority.current = { session: next, detail: target };
            local.current = target.working_revision.document;
            setDocument(target.working_revision.document);
            localComment.current = target.unit.working_comment;
            setComment(target.unit.working_comment);
            setSaveState(
              next.status === "operation_failed"
                ? "Operation failed · submitted text retained"
                : target.unit.status === "confirmed"
                  ? "Confirmed"
                  : "Saved",
            );
          }
        } else if (!dirty.current) {
          authority.current = null;
          local.current = null;
          setDetail(null);
          setDocument(null);
          if (!next.active_operation_id) {
            setSaveState("No active review");
          }
        }
        if (!next.active_operation_id) {
          setPendingTransition(null);
        }
        setSession(next);
        setError(rejection);
        setCanResend(false);
        setDraftNotice("");
        if (next.active_operation_id && alive)
          poll.current = setTimeout(() => void restore(), 700);
        else heading.current?.focus();
      } catch (e) {
        if (alive) {
          if (
            draftSubmission &&
            (e instanceof TypeError ||
              (e instanceof Error && e.name === "TimeoutError"))
          ) {
            setDraftNotice("Reconnecting to the saved session…");
          } else {
            setError(String(e));
          }
          poll.current = setTimeout(() => void restore(), 2500);
        }
      }
    }
    void restore();
    return () => {
      alive = false;
      controller.abort();
      if (poll.current) clearTimeout(poll.current);
    };
  }, [client, sessionId, draftSubmission, refreshNonce]);

  function transitionWorkspace(clearEditor = false) {
    setDraftSubmission(null);
    setPrior(null);
    setHistoryVersion(null);
    setSelectedSource(null);
    setError("");
    if (clearEditor) {
      authority.current = null;
      local.current = null;
      localComment.current = "";
      setDetail(null);
      setDocument(null);
      setComment("");
    }
    setRefreshNonce((n) => n + 1);
  }

  function startDraft(path: string, body: DraftCommand) {
    setCanResend(false);
    setDraftNotice("Starting section draft…");
    setError("");
    setDraftSubmission({
      path,
      body,
      acknowledgement: client.submitDraft(
        client.sessionPath(sessionId) + path,
        body,
      ),
    });
  }

  async function refresh() {
    const snapshot = await client.loadWorkspaceSnapshot(sessionId);
    const latest = snapshot.session;
    setPreparation(snapshot.preparation);
    setSources(snapshot.sources);
    setEvidence(snapshot.evidence);
    setUnits((snapshot.plan?.units ?? []) as TSchema["ReviewUnit"][]);
    setSession(latest);
    if (snapshot.detail) {
      const target = snapshot.detail;
      authority.current = { session: latest, detail: target };
      setDetail(target);
    } else {
      authority.current = null;
    }
  }

  async function acceptAction(path: string, body: unknown) {
    if (busy) return;
    setBusy(true);
    setError("");
    try {
      await client.command<"AcceptedOperation">(
        client.sessionPath(sessionId) + path,
        body,
        sessionId,
      );
      transitionWorkspace(false);
    } catch (e) {
      setError(String(e));
      await refresh();
    } finally {
      setBusy(false);
    }
  }

  async function save() {
    if (!dirty.current || locked.current) return;
    if (saving.current) return saving.current;
    const visible = local.current;
    const captured = version.current;
    const state = authority.current;
    if (!visible || !state) return;
    setSaveState("Saving");
    const work = (async () => {
      try {
        const result = await client.command<"SavedDraft">(
          client.sessionPath(sessionId) +
            "/units/" +
            state.detail.unit.unit_id +
            "/draft",
          {
            request_id: requestId(),
            expected_session_revision: state.session.revision,
            expected_unit_revision: state.detail.unit.revision,
            expected_review_id: state.detail.review_id,
            document: visible,
            comment: localComment.current,
          },
          sessionId,
          "PUT",
        );
        const nextSession = {
          ...state.session,
          revision: result.session_revision,
        };
        const nextDetail: TSchema["UnitDetail"] = {
          ...state.detail,
          unit: { ...state.detail.unit, revision: result.unit_revision },
          working_revision: result.working_revision,
          reviewer_warnings:
            result.reviewer_warnings ?? state.detail.reviewer_warnings ?? [],
        };
        authority.current = { session: nextSession, detail: nextDetail };
        setSession(nextSession);
        setDetail(nextDetail);
        setDirty(captured !== version.current);
        setSaveState(dirty.current ? "Unsaved" : "Saved");
      } catch (e) {
        setSaveState(
          e instanceof ApiFailure && e.status === 409
            ? "Conflict"
            : "Save failed",
        );
        setError(`${String(e)}. Local text is preserved.`);
        throw e;
      }
    })();
    saving.current = work;
    try {
      await work;
    } finally {
      saving.current = null;
    }
    if (dirty.current && !locked.current) {
      if (timer.current) clearTimeout(timer.current);
      timer.current = setTimeout(() => void save().catch(() => {}), 600);
    }
  }

  function changed(value: CanonicalDocument) {
    local.current = value;
    setDirty(true);
    version.current++;
    setSaveState("Unsaved");
    if (timer.current) clearTimeout(timer.current);
    timer.current = setTimeout(() => void save().catch(() => {}), 600);
  }

  async function confirm(action: "confirm" | "rewrite" = "confirm") {
    if (busy || !local.current) return;
    locked.current = true;
    setBusy(true);
    if (timer.current) clearTimeout(timer.current);
    setSaveState(action === "confirm" ? "Confirming" : "Submitting rewrite");
    const exact = local.current;
    const exactComment = localComment.current;
    try {
      if (saving.current) await saving.current;
      const state = authority.current;
      if (!state) throw new Error("Restore current review first");
      const confirmedUnitId = state.detail.unit.unit_id;
      const payload = {
        request_id: requestId(),
        expected_session_revision: state.session.revision,
        expected_unit_revision: state.detail.unit.revision,
        expected_review_id: state.detail.review_id,
        expected_evidence_version_id: state.session.evidence_version_id,
        dependencies: state.detail.unit.dependencies,
        document: exact,
        comment: exactComment,
      };
      const result =
        action === "confirm"
          ? await client.command<"ConfirmedUnit">(
              client.sessionPath(sessionId) +
                "/units/" +
                confirmedUnitId +
                "/confirm",
              payload,
              sessionId,
            )
          : await client.command<"AcceptedOperation">(
              client.sessionPath(sessionId) +
                "/units/" +
                confirmedUnitId +
                "/rewrite",
              payload,
              sessionId,
            );
      setDirty(false);
      const opId =
        "next_operation_id" in result
          ? result.next_operation_id
          : result.operation_id;
      if (action === "confirm") {
        setUnits((prev) =>
          prev.map((u) =>
            u.unit_id === confirmedUnitId
              ? {
                  ...u,
                  status: "confirmed",
                  invalidation_reasons: [],
                  summary_refresh_required: false,
                  revision:
                    "unit_revision" in result
                      ? result.unit_revision
                      : u.revision,
                }
              : u,
          ),
        );
        setSession({
          ...state.session,
          revision: result.session_revision,
          status: "drafting",
          active_operation_id: opId,
          active_unit_id: null,
        });
        setPendingTransition({ kind: "confirm" });
      } else {
        setUnits((prev) =>
          prev.map((u) =>
            u.unit_id === confirmedUnitId ? { ...u, status: "drafting" } : u,
          ),
        );
        setDetail((prev) =>
          prev && prev.unit.unit_id === confirmedUnitId
            ? { ...prev, unit: { ...prev.unit, status: "drafting" } }
            : prev,
        );
        setSession({
          ...state.session,
          revision: result.session_revision,
          status: "drafting",
          active_operation_id: opId,
        });
        setPendingTransition({
          kind: "rewrite",
          targetUnitId: confirmedUnitId,
        });
      }
      setSaveState(
        action === "confirm"
          ? "Confirmation accepted · next section queued"
          : "Rewrite accepted · submitted text and comment saved",
      );
      transitionWorkspace(action === "confirm");
    } catch (e) {
      setSaveState(
        e instanceof ApiFailure && e.status === 409
          ? "Conflict"
          : action === "confirm"
            ? "Confirmation failed"
            : "Rewrite submission failed",
      );
      setError(`${String(e)}. Local text is preserved.`);
    } finally {
      locked.current = false;
      setBusy(false);
    }
  }

  async function reopen(target: string) {
    if (busy || !session) return;
    locked.current = true;
    setBusy(true);
    if (timer.current) clearTimeout(timer.current);
    const exact = local.current;
    const exactComment = localComment.current;
    try {
      if (saving.current) await saving.current;
      const state = authority.current;
      const latest = session.active_unit_id
        ? (state?.session ?? session)
        : session;
      const targetDetail = await client.read<"UnitDetail">(
        client.sessionPath(sessionId) + "/units/" + target,
      );
      const accepted = await client.command<"AcceptedOperation">(
        client.sessionPath(sessionId) + "/units/" + target + "/reopen",
        {
          request_id: requestId(),
          expected_session_revision: latest.revision,
          expected_unit_revision: targetDetail.unit.revision,
          confirmed_revision_id: targetDetail.unit.confirmed_revision_id,
          expected_evidence_version_id: latest.evidence_version_id,
          dependencies: targetDetail.unit.dependencies,
          suspended_unit_id: latest.active_unit_id,
          suspended_review:
            latest.active_unit_id && state
              ? {
                  request_id: requestId(),
                  expected_session_revision: latest.revision,
                  expected_unit_revision: state.detail.unit.revision,
                  expected_review_id: state.detail.review_id,
                  expected_evidence_version_id: latest.evidence_version_id,
                  dependencies: state.detail.unit.dependencies,
                  document: exact,
                  comment: exactComment,
                }
              : null,
        },
        sessionId,
      );
      setDirty(false);
      setSession({
        ...latest,
        revision: accepted.session_revision,
        status: "drafting",
        active_operation_id: accepted.operation_id,
        active_unit_id: target,
      });
      setPendingTransition({ kind: "reopen", targetUnitId: target });
      transitionWorkspace(true);
    } catch (e) {
      setError(`${String(e)}. Local text and comment are preserved.`);
    } finally {
      locked.current = false;
      setBusy(false);
    }
  }

  async function recoverLocal() {
    try {
      await refresh();
      setError(
        "Server revision restored. Your local text remains visible; review it before Retry save.",
      );
      setSaveState("Unsaved");
    } catch (e) {
      setError(String(e));
    }
  }

  const fullReviewEnabled = session ? isFullReview(session) : false;

  const transition = resolveSectionTransition({
    session,
    units,
    detail,
    hasDocument: Boolean(document && detail?.working_revision),
    draftNotice,
    pendingTransition,
    draftingCardMessage,
  });
  const activeOutlineUnitId = transition.isActive
    ? (transition.targetUnit?.unit_id ?? null)
    : (session?.active_unit_id ?? null);

  const continueDraftingAction = supportsSliceContinue &&
    session &&
    !fullReviewEnabled &&
    !session.active_operation_id &&
    ["awaiting_review", "slice_complete"].includes(session.status) && (
      <button
        className="primary"
        disabled={busy}
        onClick={() =>
          void (async () => {
            if (saving.current) await saving.current;
            if (dirty.current) await save();
            startDraft(startDraftPath, {
              request_id: requestId(),
              expected_session_revision:
                authority.current?.session.revision ?? session.revision,
            });
          })().catch((e) => setError(String(e)))
        }
      >
        Continue report drafting
      </button>
    );

  const prepProgress = preparation
    ? computePreparationProgress({
        preparation,
        sources,
        evidence,
        sessionStatus: session?.status ?? null,
        hasActiveOperation: Boolean(session?.active_operation_id),
        ...preparationProgressOptions,
      })
    : null;

  const baseSessionPath = client.sessionPath(sessionId);

  return (
    <>
      <h2 ref={heading} tabIndex={-1}>
        {session?.report_title ?? session?.country ?? "Restoring session…"}
      </h2>
      {renderSessionMeta(session)}
      <p role="status" className="connection">
        {draftNotice || (session?.status.replaceAll("_", " ") ?? "Loading")}
        {!draftNotice && session?.active_operation_id
          ? " · operation active"
          : ""}
      </p>
      {canResend && draftSubmission && (
        <button
          onClick={() => startDraft(draftSubmission.path, draftSubmission.body)}
        >
          Resend same drafting request
        </button>
      )}
      {error && <p role="alert">{error}</p>}
      {prepProgress && !prepProgress.isComplete && (
        <section
          className={`panel prep-card${
            prepProgress.isPaused
              ? " prep-card-paused"
              : prepProgress.isFailed
                ? " prep-card-failed"
                : ""
          }`}
          aria-label="Workspace preparation"
        >
          <div className="prep-header">
            <strong>{preparationHeaderTitle}</strong>
            <span className="prep-percent">{prepProgress.percent}%</span>
          </div>
          <div
            className="progress-track prep-progress-track"
            role="progressbar"
            aria-label="Workspace preparation progress"
            aria-valuenow={prepProgress.percent}
            aria-valuemin={0}
            aria-valuemax={100}
          >
            <div
              className={`progress-fill${
                prepProgress.isFailed
                  ? " progress-fill-failed"
                  : prepProgress.isPaused
                    ? " progress-fill-paused"
                    : " progress-fill-active"
              }`}
              style={{ width: `${prepProgress.percent}%` }}
            />
          </div>
          <ol className="prep-stepper" aria-label="Preparation stages">
            {prepProgress.stages.map((stage, idx) => (
              <li
                key={stage.id}
                className={`prep-step prep-step-${stage.state}`}
                aria-current={stage.state === "active" ? "step" : undefined}
              >
                <span className="prep-step-indicator" aria-hidden="true">
                  {stage.state === "done"
                    ? "✓"
                    : stage.state === "failed"
                      ? "!"
                      : idx + 1}
                </span>
                <span className="prep-step-label">{stage.label}</span>
              </li>
            ))}
          </ol>
          <p className="prep-message">{prepProgress.message}</p>
          {prepProgress.providerSummaries.length > 0 && (
            <div className="source-outcomes">
              {prepProgress.providerSummaries.map((p) => (
                <span key={p.provider} className="source-outcome-pill">
                  <strong>{p.displayName}:</strong>{" "}
                  {p.status.replaceAll("_", " ")} · {p.articleCount}{" "}
                  {p.provider === "seasonal_map"
                    ? p.articleCount === 1
                      ? "signal"
                      : "signals"
                    : p.articleCount === 1
                      ? "article"
                      : "articles"}
                  {p.diagnosticCode ? ` (${p.diagnosticCode})` : ""}
                </span>
              ))}
            </div>
          )}
        </section>
      )}
      {prepProgress && prepProgress.isComplete && (
        <details className="prep-complete-pill">
          <summary>
            <span className="prep-complete-check" aria-hidden="true">
              ✓
            </span>
            <span>{prepProgress.summaryLabel}</span>
          </summary>
          <div className="prep-complete-body">
            <p>
              Figures: {prepProgress.figures.ready} ready ·{" "}
              {prepProgress.figures.notApplicable} not applicable ·{" "}
              {prepProgress.figures.failed} failed
            </p>
            {prepProgress.providerSummaries.length > 0 && (
              <div className="source-outcomes">
                {prepProgress.providerSummaries.map((p) => (
                  <span key={p.provider} className="source-outcome-pill">
                    <strong>{p.displayName}:</strong>{" "}
                    {p.status.replaceAll("_", " ")} · {p.articleCount}{" "}
                    {p.provider === "seasonal_map"
                      ? p.articleCount === 1
                        ? "signal"
                        : "signals"
                      : p.articleCount === 1
                        ? "article"
                        : "articles"}
                    {p.diagnosticCode ? ` (${p.diagnosticCode})` : ""}
                  </span>
                ))}
              </div>
            )}
            {preparation?.context_analysis === "integrated_drafting" && (
              <p className="field-hint">
                External context is included in section drafting and analyst
                review.
              </p>
            )}
          </div>
        </details>
      )}
      {headerExtras?.(session)}
      {session?.limitations
        .filter(
          (l) =>
            l !== "Explicit start enables the limited P07 review slice" &&
            (l !==
              "Article retrieval (P05) and context/readiness (P06) are not implemented" ||
              preparation?.graph_namespace === "mfi-preparation-v1") &&
            (!session.active_operation_id ||
              !l.startsWith("Context analysis:")),
        )
        .map((l, n) => (
          <p key={n} className="limitation">
            {l}
          </p>
        ))}
      {session?.status === "awaiting_context_decision" && (
        <section className="notice">
          <h3>Source retrieval needs your decision</h3>
          <p>
            Retry failed sources, or explicitly accept the available evidence
            and recorded limitations.
          </p>
          {["retry_failed", "continue_available"].map((action) => (
            <button
              disabled={busy || !!session.active_operation_id}
              key={action}
              onClick={() =>
                void acceptAction("/context-decision", {
                  request_id: requestId(),
                  expected_session_revision: session.revision,
                  decision: action,
                  failed_sources: sources?.outcomes
                    .filter((o) => o.status === "failed")
                    .map((o) => ({
                      outcome_id: o.outcome_id,
                      revision: o.revision,
                    })),
                })
              }
            >
              {action === "retry_failed"
                ? "Retry failed sources"
                : "Continue with available evidence"}
            </button>
          ))}
        </section>
      )}
      {supportsContinuePreparation &&
        session?.status === "preparation_incomplete" &&
        !session.active_operation_id && (
          <button
            disabled={busy}
            onClick={() =>
              void acceptAction("/preparation/continue", {
                request_id: requestId(),
                expected_session_revision: session.revision,
              })
            }
          >
            Continue preparation
          </button>
        )}
      {session?.status === "ready_for_drafting" &&
        !session.active_operation_id && (
          <section className="notice">
            <p>
              Evidence and charts are ready. Start drafting to generate and
              review each report section in order.
            </p>
            <button
              className="primary"
              disabled={busy}
              onClick={() =>
                startDraft(startDraftPath, {
                  request_id: requestId(),
                  expected_session_revision:
                    authority.current?.session.revision ?? session.revision,
                })
              }
            >
              Start report drafting
            </button>
          </section>
        )}
      {session?.status === "awaiting_review" && continueDraftingAction}
      {session?.status === "review_complete" && (
        <p className="notice">
          All sections are confirmed and current. Assemble the report below, or
          select a section to inspect or reopen it.
        </p>
      )}
      {session?.status === "operation_failed" && (
        <FailureRecovery
          session={session}
          client={client}
          onRetry={(path, body, kind) =>
            kind === "draft" ? startDraft(path, body) : acceptAction(path, body)
          }
          busy={busy}
          retryTimeoutOptions={retryTimeoutOptions}
        />
      )}
      {session?.evidence_version_id && (
        <ReportPanel
          session={session}
          busy={busy}
          apiBase={client.apiBase}
          sessionPath={client.sessionPath}
          artifactUrl={client.artifactUrl}
          read={client.read}
          blockingReasonOverrides={reportBlockingReasonOverrides}
          exportFormats={exportFormats}
          onAction={(path, body) => {
            const rel = path.startsWith(baseSessionPath)
              ? path.slice(baseSessionPath.length)
              : path;
            return acceptAction(rel, body);
          }}
        />
      )}
      <div className="analyst-workspace">
        <nav className="panel outline" aria-label="Report outline">
          <h2>Outline</h2>
          {units.map((u) => (
            <button
              className={u.unit_id === activeOutlineUnitId ? "active" : ""}
              key={u.unit_id}
              onClick={() =>
                void client
                  .read<"UnitDetail">(baseSessionPath + "/units/" + u.unit_id)
                  .then(setPrior)
                  .catch((e) => setError(String(e)))
              }
            >
              {u.title}
              <small>{transition.outlineBadgeFor(u)}</small>
            </button>
          ))}
          {!units.length && (
            <p>The full outline appears after evidence is frozen.</p>
          )}
        </nav>
        <section className="panel editor-panel" aria-label="Section review">
          <h2>{detail?.unit.title ?? transition.emptyHeading}</h2>
          {transition.isActive && transition.cardTitle && (
            <div className="notice draft-progress-card">
              <div className="validation-notice-header">
                <span className="spinner" aria-hidden="true" />
                <strong>{transition.cardTitle}</strong>
              </div>
              {transition.cardMessage && <p>{transition.cardMessage}</p>}
              <div className="progress-track" aria-hidden="true">
                <div className="progress-fill progress-indeterminate" />
              </div>
            </div>
          )}
          {detail?.reviewer_warnings && detail.reviewer_warnings.length > 0 && (
            <ReviewerWarningsBanner warnings={detail.reviewer_warnings} />
          )}
          {document && detail?.working_revision && (
            <SectionEditor
              key={detail.unit.unit_id}
              document={document}
              sources={evidence?.citations ?? []}
              locked={
                busy ||
                !!session?.active_operation_id ||
                !["awaiting_review", "needs_review"].includes(
                  detail.unit.status,
                )
              }
              onChange={changed}
              onSource={setSelectedSource}
            />
          )}
          {!document && !transition.isActive && (
            <p>
              {["review_complete", "completed", "assembling"].includes(
                session?.status ?? "",
              )
                ? "Select a confirmed section in the outline to inspect its text or reopen it."
                : supportsSliceContinue && session?.status === "slice_complete"
                  ? "The review slice is complete. Continue to draft the next pending section, then review the remaining sections in order. Your confirmed text is retained."
                  : "Prepared evidence and a saved draft will appear here. No draft is generated by opening this URL."}
            </p>
          )}
          {session?.status === "slice_complete" && continueDraftingAction}
          <p role="status" aria-live="polite" data-testid="save-state">
            {saveState}
          </p>
          {detail?.unit.invalidation_reasons.map((reason) => (
            <p className="notice" key={reason}>
              {reason}
            </p>
          ))}
          {detail?.working_revision && (
            <p>Working revision: {detail.working_revision.revision_id}</p>
          )}
          {document && session && fullReviewEnabled && (
            <label>
              What should change?
              <textarea
                value={comment}
                maxLength={10000}
                disabled={
                  busy ||
                  !!session.active_operation_id ||
                  session.status === "operation_failed"
                }
                onChange={(event) => {
                  setComment(event.target.value);
                  localComment.current = event.target.value;
                  if (local.current) changed(local.current);
                }}
              />
            </label>
          )}
          {detail &&
            ["awaiting_review", "needs_review"].includes(detail.unit.status) &&
            ["awaiting_review", "needs_review"].includes(
              session?.status ?? "",
            ) &&
            !session?.active_operation_id && (
              <div className="actions">
                <button
                  disabled={busy || saveState === "Conflict"}
                  onClick={() => void save().catch(() => {})}
                >
                  Retry save
                </button>
                {fullReviewEnabled && (
                  <button
                    disabled={
                      busy || saveState === "Conflict" || !comment.trim()
                    }
                    onClick={() => void confirm("rewrite")}
                  >
                    Rewrite section
                  </button>
                )}
                <button
                  className="primary"
                  disabled={busy || saveState === "Conflict"}
                  onClick={() => void confirm()}
                >
                  Confirm exact visible section
                </button>
              </div>
            )}
          {(saveState === "Conflict" || saveState === "Save failed") && (
            <button disabled={busy} onClick={() => void recoverLocal()}>
              Restore server revision · keep local text
            </button>
          )}
          {prior && (
            <details open>
              <summary>
                {prior.unit.title} · {prior.unit.status.replaceAll("_", " ")}
              </summary>
              <p className="article-text">
                {prior.confirmed_revision?.plain_text ??
                  prior.working_revision?.plain_text ??
                  "Pending: no text generated"}
              </p>
              {prior.unit.status === "confirmed" &&
                session &&
                fullReviewEnabled &&
                [
                  "awaiting_review",
                  "needs_review",
                  "review_complete",
                  "completed",
                  "assembling",
                ].includes(session.status) && (
                  <button
                    disabled={
                      busy ||
                      (!!session.active_operation_id &&
                        !["assembling", "completed"].includes(
                          session.status,
                        )) ||
                      saveState === "Conflict"
                    }
                    onClick={() => void reopen(prior.unit.unit_id)}
                  >
                    Reopen section
                  </button>
                )}
            </details>
          )}
          {!!detail?.history.length && (
            <details>
              <summary>Prior versions</summary>
              <select
                aria-label="Prior version"
                value={historyVersion?.revision_id ?? ""}
                onChange={(e) =>
                  setHistoryVersion(
                    detail.history.find(
                      (r) => r.revision_id === e.target.value,
                    ) ?? null,
                  )
                }
              >
                <option value="">Choose a version</option>
                {detail.history.map((r) => (
                  <option key={r.revision_id} value={r.revision_id}>
                    {r.origin.replaceAll("_", " ")} · {r.created_at} ·{" "}
                    {r.revision_id.slice(0, 8)}
                  </option>
                ))}
              </select>
              {historyVersion && (
                <>
                  <SectionEditor
                    key={historyVersion.revision_id}
                    document={historyVersion.document}
                    sources={evidence?.citations ?? []}
                    locked
                    onChange={() => {}}
                    onSource={setSelectedSource}
                  />
                  <p>{historyVersion.comment}</p>
                  <button
                    disabled={
                      busy ||
                      !!session?.active_operation_id ||
                      !["awaiting_review", "needs_review"].includes(
                        session?.status ?? "",
                      )
                    }
                    onClick={() => {
                      setDocument(historyVersion.document);
                      changed(historyVersion.document);
                      setComment(historyVersion.comment ?? "");
                      localComment.current = historyVersion.comment ?? "";
                    }}
                  >
                    Restore this version as working text
                  </button>
                </>
              )}
            </details>
          )}
        </section>
        <EvidencePanel
          session={sessionId}
          artifactUrl={client.artifactUrl}
          evidence={evidence}
          preparation={preparation}
          sources={sources}
          unitId={
            transition.isActive
              ? (transition.targetUnit?.unit_id ?? session?.active_unit_id)
              : session?.active_unit_id
          }
          selectedSource={selectedSource}
          onSource={setSelectedSource}
          coverageCaption={coverageCaption}
          figureAltFallback={figureAltFallback}
          chartsTabLabel={chartsTabLabel}
          sourcesTabLabel={sourcesTabLabel}
        />
      </div>
    </>
  );
}

function FailureRecovery<TSchema extends HitlSessionViewSchema>({
  session,
  client,
  onRetry,
  busy,
  retryTimeoutOptions,
}: {
  session: TSchema["ReportSession"];
  client: HitlWorkspaceClient<TSchema>;
  onRetry: (path: string, body: DraftCommand, kind: string) => void;
  busy: boolean;
  retryTimeoutOptions?: ReadonlyArray<number>;
}) {
  const [failed, setFailed] = useState<HitlSessionOperationLike | null>(null);
  const [failureReadError, setFailureReadError] = useState("");
  const [retryTimeout, setRetryTimeout] = useState<number | undefined>(
    retryTimeoutOptions?.[0],
  );
  useEffect(() => {
    let alive = true;
    async function restoreFailure() {
      try {
        const operations: HitlSessionOperationLike[] = [];
        let cursor: string | null = null;
        do {
          const page: TSchema["SessionOperations"] =
            await client.read<"SessionOperations">(
              client.sessionPath(session.session_id) +
                "/operations" +
                (cursor ? `?cursor=${encodeURIComponent(cursor)}` : ""),
            );
          if (!alive) return;
          operations.push(...page.operations);
          cursor = page.next_cursor ?? null;
        } while (cursor);
        setFailureReadError("");
        setFailed(
          operations
            .filter((o) => ["failed", "uncertain"].includes(o.status))
            .sort((a, b) =>
              (b.ended_at ?? b.started_at ?? "").localeCompare(
                a.ended_at ?? a.started_at ?? "",
              ),
            )[0] ?? null,
        );
      } catch (error) {
        if (alive) setFailureReadError(String(error));
      }
    }
    void restoreFailure();
    return () => {
      alive = false;
    };
  }, [client, session.session_id, session.revision]);
  return (
    <section className="notice">
      <h3>Operation failed · saved work retained</h3>
      {modelFailureMessage(failed) && <p>{modelFailureMessage(failed)}</p>}
      {failureReadError && <p role="alert">{failureReadError}</p>}
      <p>
        {failed?.failure_class}
        {failed?.status === "uncertain"
          ? " · External outcome is uncertain; retry creates a distinct attempt."
          : ""}
      </p>
      {failed && (
        <div className="actions">
          {retryTimeoutOptions && retryTimeoutOptions.length > 0 && (
            <label>
              Timeout budget{" "}
              <select
                aria-label="Retry timeout budget"
                value={retryTimeout ?? retryTimeoutOptions[0]}
                disabled={busy}
                onChange={(e) => setRetryTimeout(Number(e.target.value))}
              >
                {retryTimeoutOptions.map((sec) => (
                  <option key={sec} value={sec}>
                    {sec}s
                  </option>
                ))}
              </select>
            </label>
          )}
          <button
            disabled={busy}
            onClick={() =>
              void onRetry(
                "/operations/" + failed.operation_id + "/retry",
                {
                  request_id: requestId(),
                  expected_session_revision: session.revision,
                  expected_operation_attempt: failed.attempt,
                  ...(retryTimeout ? { timeout_seconds: retryTimeout } : {}),
                },
                failed.kind,
              )
            }
          >
            Retry operation
          </button>
        </div>
      )}
    </section>
  );
}
