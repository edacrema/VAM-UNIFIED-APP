import { useEffect, useRef, useState } from "react";
import {
  ApiFailure,
  command,
  findDraftOperation,
  read,
  requestId,
  sessionPath,
  submitDraft,
  upload,
  type Schema,
} from "../../api/workspace";
import SectionEditor from "./SectionEditor";
import EvidencePanel from "./EvidencePanel";
import ReportPanel from "./ReportPanel";
import type { CanonicalDocument } from "./codec";
import { modelFailureMessage } from "./modelFailure";
import {
  computePreparationProgress,
  formatFileSize,
} from "./preparationProgress";
import {
  resolveSectionTransition,
  type PendingSectionTransition,
} from "./sectionTransition";

type DraftCommand = {
  request_id: string;
  expected_session_revision: number;
  max_units?: number;
  expected_operation_attempt?: number;
};

type DraftSubmission = {
  path: string;
  body: DraftCommand;
  acknowledgement: ReturnType<typeof submitDraft>;
};

async function loadWorkspace(id: string, signal?: AbortSignal) {
  // A worker can publish between separate HTTP reads. Only expose commands and
  // editor authority from one coherent session revision; these retries are reads.
  for (let attempt = 0; attempt < 3; attempt++) {
    const path = sessionPath(id);
    const session = await read<"ReportSession">(path, signal);
    const preparation = await read<"AnalyticalPreparation">(
      path + "/preparation",
      signal,
    );
    const sources =
      preparation.retrieval !== "pending" &&
      preparation.retrieval !== "not_implemented"
        ? await read<"PublicSourceState">(path + "/sources", signal)
        : null;
    const [evidence, plan, detail] = await Promise.all([
      session.evidence_version_id
        ? read<"PublicEvidenceManifest">(path + "/evidence", signal)
        : null,
      session.evidence_version_id
        ? read<"UnitPlan">(path + "/unit-plan", signal)
        : null,
      session.active_unit_id
        ? read<"UnitDetail">(path + "/units/" + session.active_unit_id, signal)
        : null,
    ]);
    const final = await read<"ReportSession">(path, signal);
    if (final.revision === session.revision)
      return { session, preparation, sources, evidence, plan, detail };
  }
  throw new Error("Workspace is changing; restoring the latest saved state");
}

export default function Workspace() {
  const initialId =
    /^\/(?:mfi\/)?sessions\/([0-9a-f-]+)$/.exec(location.pathname)?.[1] ?? null;
  const [id] = useState<string | null>(initialId);
  const [sessions, setSessions] = useState<Schema["ReportSession"][]>([]);
  const [session, setSession] = useState<Schema["ReportSession"] | null>(null);
  const [preparation, setPreparation] = useState<
    Schema["AnalyticalPreparation"] | null
  >(null);
  const [sources, setSources] = useState<Schema["PublicSourceState"] | null>(
    null,
  );
  const [evidence, setEvidence] = useState<
    Schema["PublicEvidenceManifest"] | null
  >(null);
  const [units, setUnits] = useState<Schema["ReviewUnit"][]>([]);
  const [detail, setDetail] = useState<Schema["UnitDetail"] | null>(null);
  const [prior, setPrior] = useState<Schema["UnitDetail"] | null>(null);
  const [selectedSource, setSelectedSource] = useState<string | null>(null);
  const [preview, setPreview] = useState<Schema["ValidationPreview"] | null>(
    null,
  );
  const [title, setTitle] = useState("");
  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [validating, setValidating] = useState(false);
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
  const [historyVersion, setHistoryVersion] = useState<
    Schema["TextRevision"] | null
  >(null);
  const local = useRef<CanonicalDocument | null>(null);
  const dirty = useRef(false);
  const version = useRef(0);
  const authority = useRef<{
    session: Schema["ReportSession"];
    detail: Schema["UnitDetail"];
  } | null>(null);
  const saving = useRef<Promise<void> | null>(null);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const locked = useRef(false);
  const poll = useRef<ReturnType<typeof setTimeout> | null>(null);
  const heading = useRef<HTMLHeadingElement>(null);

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
  useEffect(() => {
    if (id) return;
    let alive = true;
    void read<"SessionList">("/api/v1/mfi/sessions")
      .then((v) => {
        if (alive) setSessions(v.sessions);
      })
      .catch((e) => {
        if (alive) setError(String(e));
      });
    return () => {
      alive = false;
    };
  }, [id]);
  useEffect(() => {
    if (!id) return;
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
              ? await read<"PublicOperation">(
                  sessionPath(id!) + "/operations/" + operationId,
                  signal,
                )
              : await findDraftOperation(id!, tracking.body.request_id, signal);
            if (!alive) return;
            if (!operation) {
              if (!replayed) {
                replayed = true;
                setDraftNotice("Confirming the same drafting request…");
                tracking = {
                  ...tracking,
                  acknowledgement: submitDraft(
                    sessionPath(id!) + tracking.path,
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
        const snapshot = await loadWorkspace(id!, signal);
        const next = snapshot.session;
        if (!alive) return;
        setPreparation(snapshot.preparation);
        setSources(snapshot.sources);
        setEvidence(snapshot.evidence);
        setUnits(snapshot.plan?.units ?? []);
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
  }, [id, draftSubmission, refreshNonce]);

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
    if (!id) return;
    setCanResend(false);
    setDraftNotice("Starting section draft…");
    setError("");
    setDraftSubmission({
      path,
      body,
      acknowledgement: submitDraft(sessionPath(id) + path, body),
    });
  }

  function navigate(target: string) {
    if (dirty.current) return;
    location.assign(`/sessions/${target}`);
  }
  async function refresh() {
    if (!id) return;
    const snapshot = await loadWorkspace(id);
    const latest = snapshot.session;
    setPreparation(snapshot.preparation);
    setSources(snapshot.sources);
    setEvidence(snapshot.evidence);
    setUnits(snapshot.plan?.units ?? []);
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
    if (!id || busy) return;
    setBusy(true);
    setError("");
    try {
      await command<"AcceptedOperation">(sessionPath(id) + path, body, id);
      transitionWorkspace(false);
    } catch (e) {
      setError(String(e));
      await refresh();
    } finally {
      setBusy(false);
    }
  }
  async function save() {
    if (!id || !dirty.current || locked.current) return;
    if (saving.current) return saving.current;
    const visible = local.current;
    const captured = version.current;
    const state = authority.current;
    if (!visible || !state) return;
    setSaveState("Saving");
    const work = (async () => {
      try {
        const result = await command<"SavedDraft">(
          sessionPath(id) + "/units/" + state.detail.unit.unit_id + "/draft",
          {
            request_id: requestId(),
            expected_session_revision: state.session.revision,
            expected_unit_revision: state.detail.unit.revision,
            expected_review_id: state.detail.review_id,
            document: visible,
            comment: localComment.current,
          },
          id,
          "PUT",
        );
        const nextSession = {
          ...state.session,
          revision: result.session_revision,
        };
        const nextDetail = {
          ...state.detail,
          unit: { ...state.detail.unit, revision: result.unit_revision },
          working_revision: result.working_revision,
        };
        authority.current = { session: nextSession, detail: nextDetail };
        setSession(nextSession);
        setDetail(nextDetail);
        dirty.current = captured !== version.current;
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
    dirty.current = true;
    version.current++;
    setSaveState("Unsaved");
    if (timer.current) clearTimeout(timer.current);
    timer.current = setTimeout(() => void save().catch(() => {}), 600);
  }
  async function confirm(action: "confirm" | "rewrite" = "confirm") {
    if (!id || busy || !local.current) return;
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
      const result = await command<"ConfirmedUnit" | "AcceptedOperation">(
        sessionPath(id) + "/units/" + confirmedUnitId + "/" + action,
        {
          request_id: requestId(),
          expected_session_revision: state.session.revision,
          expected_unit_revision: state.detail.unit.revision,
          expected_review_id: state.detail.review_id,
          expected_evidence_version_id: state.session.evidence_version_id,
          dependencies: state.detail.unit.dependencies,
          document: exact,
          comment: exactComment,
        },
        id,
      );
      dirty.current = false;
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
    if (!id || busy || !session) return;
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
      const targetDetail = await read<"UnitDetail">(
        sessionPath(id) + "/units/" + target,
      );
      const accepted = await command<"AcceptedOperation">(
        sessionPath(id) + "/units/" + target + "/reopen",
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
        id,
      );
      dirty.current = false;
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
  async function selectFile(file: File | undefined) {
    setSelectedFile(file ?? null);
    setPreview(null);
    setError("");
    if (!file) return;
    setBusy(true);
    setValidating(true);
    try {
      setPreview(await upload(file));
    } catch (e) {
      setError(
        e instanceof Error && e.name === "TimeoutError"
          ? "CSV validation timed out. Your file and title are retained. Retry validation; no report has been started."
          : `CSV validation failed: ${String(e)}. Retry validation or choose another file.`,
      );
    } finally {
      setValidating(false);
      setBusy(false);
    }
  }
  async function create() {
    if (!preview?.validation_id) return;
    setBusy(true);
    try {
      const result = await command<"AcceptedOperation">(
        "/api/v1/mfi/sessions",
        {
          request_id: requestId(),
          validated_input_id: preview.validation_id,
          input_sha256: preview.input_sha256,
          report_title: title || null,
        },
      );
      navigate(result.session_id);
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }
  useEffect(
    () => () => {
      if (timer.current) clearTimeout(timer.current);
    },
    [],
  );

  if (!id)
    return (
      <section
        className="panel setup"
        aria-label="Session setup"
        aria-busy={busy}
      >
        <h2>New assessment report</h2>
        <p>
          Upload the processed MFI CSV to validate its country, dates and market
          coverage.
        </p>
        <label>
          Processed CSV
          <input
            type="file"
            accept=".csv,text/csv"
            disabled={busy}
            onChange={(e) => void selectFile(e.target.files?.[0])}
          />
        </label>
        <label>
          Report title
          <input
            value={title}
            maxLength={200}
            onChange={(e) => setTitle(e.target.value)}
          />
        </label>
        {error && <p role="alert">{error}</p>}
        {validating ? (
          <div
            className="notice validation-notice"
            role="status"
            aria-live="polite"
          >
            <div className="validation-notice-header">
              <span className="spinner" aria-hidden="true" />
              <strong>
                Uploading and validating{" "}
                {selectedFile
                  ? `${selectedFile.name} (${formatFileSize(selectedFile.size)})`
                  : "CSV"}
              </strong>
            </div>
            <p>
              Checking country, collection dates, and market coverage. This can
              take up to two minutes.
            </p>
            <div className="progress-track" aria-hidden="true">
              <div className="progress-fill progress-indeterminate" />
            </div>
          </div>
        ) : (
          <p role="status">
            {!selectedFile
              ? "Choose a CSV to enable Create session."
              : !preview
                ? "Validation is required before creating a session."
                : preview.valid
                  ? "CSV validated. You can now create the session."
                  : "Correct the CSV and choose it again to continue."}
          </p>
        )}
        {preview && (
          <div>
            <h3>
              {preview.valid ? "Validated assessment" : "CSV needs correction"}
            </h3>
            <p>
              {preview.country} · {preview.assessment_period?.start} –{" "}
              {preview.assessment_period?.end}
            </p>
            <p>
              {preview.assessed_market_count} assessed markets ·{" "}
              {preview.excluded_market_count} excluded
            </p>
            {[...(preview.issues ?? []), ...(preview.warnings ?? [])].map(
              (i, n) => (
                <p key={n}>{i.message}</p>
              ),
            )}
          </div>
        )}
        <div className="actions">
          {selectedFile && !busy && !preview && (
            <button onClick={() => void selectFile(selectedFile)}>
              Retry validation
            </button>
          )}
          <button
            disabled={busy || !preview?.valid}
            className="primary button-with-spinner"
            onClick={() => void create()}
          >
            {busy && !validating ? (
              <>
                <span className="spinner spinner-light" aria-hidden="true" />
                Creating session…
              </>
            ) : (
              "Create session"
            )}
          </button>
        </div>
        <h3>Saved sessions</h3>
        {!sessions.length && <p>No saved assessments yet.</p>}
        {sessions.map((s) => (
          <p key={s.session_id}>
            <a href={`/sessions/${s.session_id}`}>
              {s.report_title ?? s.country} · {s.assessment_period.start} ·{" "}
              {s.status.replaceAll("_", " ")}
            </a>
          </p>
        ))}
      </section>
    );
  const transition = resolveSectionTransition({
    session,
    units,
    detail,
    hasDocument: Boolean(document && detail?.working_revision),
    draftNotice,
    pendingTransition,
  });
  const activeOutlineUnitId = transition.isActive
    ? (transition.targetUnit?.unit_id ?? null)
    : (session?.active_unit_id ?? null);
  const continueDraftingAction = session &&
    session.review_policy !== "full" &&
    !session.active_operation_id &&
    ["awaiting_review", "slice_complete"].includes(session.status) && (
      <button
        className="primary"
        disabled={busy}
        onClick={() =>
          void (async () => {
            if (saving.current) await saving.current;
            if (dirty.current) await save();
            startDraft("/drafting/continue", {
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
      })
    : null;
  return (
    <>
      <h2 ref={heading} tabIndex={-1}>
        {session?.report_title ?? session?.country ?? "Restoring session…"}
      </h2>
      <p>
        {session?.assessment_period.start} – {session?.assessment_period.end}
      </p>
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
            <strong>Preparing assessment workspace</strong>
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
                  {p.articleCount === 1 ? "article" : "articles"}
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
                    {p.articleCount === 1 ? "article" : "articles"}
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
      {session?.status === "preparation_incomplete" &&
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
                startDraft("/drafting/continue", {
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
          onRetry={(path, body, kind) =>
            kind === "draft" ? startDraft(path, body) : acceptAction(path, body)
          }
          busy={busy}
        />
      )}
      {session?.evidence_version_id && (
        <ReportPanel
          session={session}
          busy={busy}
          onAction={(path, body) =>
            acceptAction(path.slice(sessionPath(id).length), body)
          }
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
                void read<"UnitDetail">(sessionPath(id) + "/units/" + u.unit_id)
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
                : session?.status === "slice_complete"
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
          {document && session?.review_policy === "full" && (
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
                {session?.review_policy === "full" && (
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
                session?.review_policy === "full" &&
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
          session={id}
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
        />
      </div>
    </>
  );
}
function FailureRecovery({
  session,
  onRetry,
  busy,
}: {
  session: Schema["ReportSession"];
  onRetry: (
    path: string,
    body: DraftCommand,
    kind: Schema["PublicOperation"]["kind"],
  ) => void;
  busy: boolean;
}) {
  const [failed, setFailed] = useState<Schema["PublicOperation"] | null>(null);
  const [failureReadError, setFailureReadError] = useState("");
  useEffect(() => {
    let alive = true;
    async function restoreFailure() {
      try {
        const operations: Schema["PublicOperation"][] = [];
        let cursor: string | null = null;
        do {
          const page: Schema["SessionOperations"] =
            await read<"SessionOperations">(
              sessionPath(session.session_id) +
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
  }, [session.session_id, session.revision]);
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
        <button
          disabled={busy}
          onClick={() =>
            void onRetry(
              "/operations/" + failed.operation_id + "/retry",
              {
                request_id: requestId(),
                expected_session_revision: session.revision,
                expected_operation_attempt: failed.attempt,
              },
              failed.kind,
            )
          }
        >
          Retry operation
        </button>
      )}
    </section>
  );
}
