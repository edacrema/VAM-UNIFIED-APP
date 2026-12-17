import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import HitlSessionView from "../../shared-hitl/HitlSessionView";
import { modelFailureMessage } from "../../shared-hitl/modelFailure";
import type { ExportFormatOption } from "../../shared-hitl/ReportPanel";
import LlmDiagnosticsPanel from "../../shared-ui/LlmDiagnosticsPanel";
import MapUploadPanel from "./MapUploadPanel";
import {
  ApiFailure,
  confirmSeasonalEvidence,
  createSeasonalSession,
  getSeasonalEvidenceVersion,
  getSeasonalInfo,
  getSeasonalPreparation,
  getSeasonalSession,
  listSeasonalEvidenceVersions,
  listSeasonalOperations,
  listSeasonalSessions,
  requestId,
  retrySeasonalOperation,
  seasonalArtifactUrl,
  seasonalWorkspaceClient,
  startSeasonalExtraction,
  submitSeasonalEvidenceFeedback,
} from "./api";
import {
  PRODUCTS,
  calendarFor,
  checklist,
  evidenceDiff,
  orderedOperations,
  parseMonthFromIsoDate,
  regionOption,
  resolveLimits,
  seasonalLlmDiagnostics,
} from "./seasonalHelpers";
import type {
  AnalyticalPreparation,
  ArtifactRef,
  EvidenceVersionRecord,
  EvidenceVersionSummary,
  PreparedFigure,
  PublicOperation,
  ReportSession,
  SeasonalServiceInfo,
  StagedMap,
} from "./types";

const TIMEOUT_OPTIONS = [600, 1200, 1800] as const;

const SEASONAL_EXPORT_FORMATS: ReadonlyArray<ExportFormatOption> = [
  {
    format: "docx",
    createLabel: "Create report.docx",
    downloadLabel: "Download report.docx",
  },
  {
    format: "docx_with_maps",
    createLabel: "Create report-with-maps.docx",
    downloadLabel: "Download report-with-maps.docx",
  },
  {
    format: "artifacts_zip",
    createLabel: "Create artifacts.zip",
    downloadLabel: "Download artifacts.zip",
  },
];

const SEASONAL_BLOCKING_REASONS: Record<string, string> = {
  full_review_required:
    "Confirm map evidence and draft the Seasonal Outlook before assembling.",
  review_incomplete:
    "Review and confirm the Seasonal Outlook text before assembling a current report.",
  report_unit_not_current:
    "The Seasonal Outlook draft is currently reopened for revision. Confirm the visible text to assemble an updated report.",
};

function todayIso(): string {
  return new Date().toISOString().slice(0, 10);
}

function statusBadgeClass(status: string): string {
  if (
    status === "completed" ||
    status === "review_complete" ||
    status === "ready_for_drafting" ||
    status === "awaiting_review" ||
    status === "awaiting_evidence_review"
  ) {
    return "badge badge-ready";
  }
  if (status === "operation_failed") {
    return "badge badge-warn";
  }
  return "badge badge-muted";
}

function findFigureImage(
  figureId: string,
  stagedMaps: ReadonlyArray<StagedMap>,
  figures: ReadonlyArray<PreparedFigure>,
): { image: ArtifactRef; label: string } | null {
  const staged = stagedMaps.find((m) => m.figure_id === figureId);
  if (staged) {
    return { image: staged.image, label: staged.filename };
  }
  const fig = figures.find((f) => f.figure_id === figureId);
  if (fig?.image) {
    return { image: fig.image, label: fig.filename || fig.figure_id };
  }
  return null;
}

function EvidenceVersionsInspector({
  sessionId,
  versions,
  stagedMaps,
  figures,
  inputPackageArtifact,
  selectedVersionNumber,
  onSelectVersionNumber,
  compareVersionNumber,
  onSelectCompareVersionNumber,
  selectedRecord,
  compareRecord,
  loadingVersion,
}: {
  sessionId: string;
  versions: EvidenceVersionSummary[];
  stagedMaps: ReadonlyArray<StagedMap>;
  figures: ReadonlyArray<PreparedFigure>;
  inputPackageArtifact?: ArtifactRef | null;
  selectedVersionNumber: number | null;
  onSelectVersionNumber: (ver: number) => void;
  compareVersionNumber: number | null;
  onSelectCompareVersionNumber: (ver: number | null) => void;
  selectedRecord: EvidenceVersionRecord | null;
  compareRecord: EvidenceVersionRecord | null;
  loadingVersion: boolean;
}) {
  const [selectedMapIdx, setSelectedMapIdx] = useState(0);

  useEffect(() => {
    setSelectedMapIdx(0);
  }, [selectedVersionNumber]);

  const changes = useMemo(() => {
    if (!compareRecord?.bundle || !selectedRecord?.bundle) return null;
    return evidenceDiff(compareRecord.bundle, selectedRecord.bundle);
  }, [compareRecord, selectedRecord]);

  const maps = selectedRecord?.bundle?.maps ?? [];
  const activeMap = maps[selectedMapIdx] ?? maps[0] ?? null;
  const activeImage = activeMap
    ? findFigureImage(activeMap.figure_id, stagedMaps, figures)
    : null;

  return (
    <div className="stack">
      <div className="panel-heading">
        <div>
          <strong>Extracted map evidence versions ({versions.length})</strong>
          {selectedRecord && (
            <p className="field-hint">
              V{selectedRecord.version_number} ({selectedRecord.stage}) · SHA-256{" "}
              <code>{selectedRecord.bundle_sha256.slice(0, 12)}…</code>
            </p>
          )}
        </div>
        {inputPackageArtifact && (
          <a
            className="button-link"
            href={seasonalArtifactUrl(sessionId, inputPackageArtifact.artifact_id)}
            download="input-package.zip"
          >
            Download input-package.zip
          </a>
        )}
      </div>

      {versions.length > 0 && (
        <div className="form-grid">
          <div className="field">
            <label htmlFor={`ev-ver-select-${sessionId}`}>
              Inspecting evidence version
            </label>
            <select
              id={`ev-ver-select-${sessionId}`}
              aria-label="Inspecting evidence version"
              value={selectedVersionNumber ?? ""}
              onChange={(e) => onSelectVersionNumber(Number(e.target.value))}
            >
              {versions.map((v) => (
                <option key={v.version_number} value={v.version_number}>
                  V{v.version_number} · {v.stage} ({v.readable_signal_count}{" "}
                  readable signals)
                </option>
              ))}
            </select>
          </div>

          {versions.length >= 2 && (
            <div className="field">
              <label htmlFor={`ev-ver-compare-${sessionId}`}>
                Compare mechanically against
              </label>
              <select
                id={`ev-ver-compare-${sessionId}`}
                aria-label="Compare mechanically against"
                value={compareVersionNumber ?? ""}
                onChange={(e) =>
                  onSelectCompareVersionNumber(
                    e.target.value ? Number(e.target.value) : null,
                  )
                }
              >
                <option value="">— No comparison —</option>
                {versions
                  .filter((v) => v.version_number !== selectedVersionNumber)
                  .map((v) => (
                    <option key={v.version_number} value={v.version_number}>
                      V{v.version_number} · {v.stage}
                    </option>
                  ))}
              </select>
            </div>
          )}
        </div>
      )}

      {loadingVersion && <p role="status">Loading map evidence version…</p>}

      {changes && (
        <details className="signal-card" open={changes.length > 0}>
          <summary>
            <strong>Mechanical version diff ({changes.length} changes)</strong>
          </summary>
          {changes.length === 0 ? (
            <p className="field-hint">
              No metadata or signal differences between V{compareVersionNumber}{" "}
              and V{selectedVersionNumber}.
            </p>
          ) : (
            <div className="data-table-wrap" style={{ marginTop: 8 }}>
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Figure</th>
                    <th>Target</th>
                    <th>Change</th>
                    <th>Before</th>
                    <th>After</th>
                  </tr>
                </thead>
                <tbody>
                  {changes.map((ch, idx) => (
                    <tr key={idx}>
                      <td>{ch.figure_id}</td>
                      <td>
                        {ch.target === "metadata"
                          ? `metadata.${ch.field}`
                          : `signal ${ch.evidence_id}`}
                      </td>
                      <td>{ch.action ?? "modified"}</td>
                      <td>
                        <code>{JSON.stringify(ch.before)}</code>
                      </td>
                      <td>
                        <code>{JSON.stringify(ch.after)}</code>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </details>
      )}

      {selectedRecord &&
        (selectedRecord.issue_resolutions.length > 0 ||
          selectedRecord.feedback_resolutions.length > 0) && (
          <details className="signal-card">
            <summary>
              <strong>
                Review &amp; feedback resolutions (
                {selectedRecord.issue_resolutions.length +
                  selectedRecord.feedback_resolutions.length}
                )
              </strong>
            </summary>
            <div className="stack" style={{ marginTop: 8 }}>
              {selectedRecord.analyst_comments && (
                <p className="field-hint">
                  <strong>Analyst feedback submitted:</strong>{" "}
                  {selectedRecord.analyst_comments}
                </p>
              )}
              {selectedRecord.issue_resolutions.map((res, idx) => (
                <div key={`ir-${idx}`} className="notice">
                  <strong>
                    Visual review {res.issue_id} ·{" "}
                    {(res.decision ?? "").replaceAll("_", " ")}:
                  </strong>{" "}
                  {res.visual_basis}
                </div>
              ))}
              {selectedRecord.feedback_resolutions.map((res, idx) => (
                <div key={`fr-${idx}`} className="notice">
                  <strong>{(res.decision ?? "").replaceAll("_", " ")}</strong> —{" "}
                  <em>&ldquo;{res.analyst_quote}&rdquo;</em>
                  <br />
                  {res.explanation}
                  {res.evidence_ids && res.evidence_ids.length > 0 && (
                    <span className="field-hint">
                      {" "}
                      ({res.evidence_ids.join(", ")})
                    </span>
                  )}
                </div>
              ))}
            </div>
          </details>
        )}

      {maps.length > 0 && activeMap && (
        <div className="stack">
          {maps.length > 1 && (
            <div
              className="toolbar"
              role="group"
              aria-label="Inspect map figures"
            >
              {maps.map((m, idx) => (
                <button
                  key={m.figure_id}
                  type="button"
                  aria-pressed={idx === selectedMapIdx}
                  onClick={() => setSelectedMapIdx(idx)}
                >
                  #{idx + 1} · {m.product_kind} ({m.signals.length} signals)
                </button>
              ))}
            </div>
          )}

          <div className="form-grid">
            <div className="signal-card stack">
              <div className="panel-heading">
                <h4>{activeImage?.label ?? activeMap.figure_id}</h4>
                <span
                  className={
                    activeMap.readability === "unreadable"
                      ? "badge badge-warn"
                      : "badge badge-ready"
                  }
                >
                  {activeMap.readability}
                </span>
              </div>
              {activeImage && (
                <img
                  alt={`${activeImage.label} (${activeMap.title_as_read})`}
                  src={seasonalArtifactUrl(
                    sessionId,
                    activeImage.image.artifact_id,
                  )}
                  style={{ maxWidth: "100%", borderRadius: 6 }}
                />
              )}
              <table className="data-table">
                <tbody>
                  <tr>
                    <th scope="row">Title as read</th>
                    <td>{activeMap.title_as_read}</td>
                  </tr>
                  <tr>
                    <th scope="row">Product &amp; metric</th>
                    <td>
                      {activeMap.product_kind} · {activeMap.variable} (
                      {activeMap.metric}
                      {activeMap.units ? `, ${activeMap.units}` : ""})
                    </td>
                  </tr>
                  <tr>
                    <th scope="row">Valid period</th>
                    <td>
                      {activeMap.period_as_read}
                      {activeMap.issue_date
                        ? ` · issued ${activeMap.issue_date}`
                        : ""}
                    </td>
                  </tr>
                  <tr>
                    <th scope="row">Coverage &amp; legend</th>
                    <td>
                      {activeMap.geographic_coverage} ·{" "}
                      {activeMap.legend_as_read}
                    </td>
                  </tr>
                </tbody>
              </table>
              {activeMap.limitations.length > 0 && (
                <p className="field-hint">
                  Map limitations: {activeMap.limitations.join("; ")}
                </p>
              )}
            </div>

            <div className="stack">
              <h4>Extracted signals ({activeMap.signals.length})</h4>
              {activeMap.signals.length === 0 ? (
                <p className="field-hint">
                  No geographic signals extracted for this figure.
                </p>
              ) : (
                activeMap.signals.map((sig) => (
                  <div key={sig.evidence_id} className="signal-card stack">
                    <div className="panel-heading">
                      <strong>{sig.geography}</strong>
                      <span className="badge badge-muted">
                        {sig.confidence} confidence
                      </span>
                    </div>
                    <p>
                      <strong>{sig.signal}</strong>
                      {sig.magnitude_as_read
                        ? ` (${sig.magnitude_as_read})`
                        : ""}
                      {sig.legend_class ? ` · ${sig.legend_class}` : ""}
                    </p>
                    <small className="field-hint">
                      Location: {sig.location_in_figure} · ID:{" "}
                      <code>{sig.evidence_id}</code>
                    </small>
                    {sig.limitations.length > 0 && (
                      <small className="field-hint">
                        Caveats: {sig.limitations.join("; ")}
                      </small>
                    )}
                  </div>
                ))
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export default function SeasonalWorkspace({
  sessionIdFromPath = null,
  onNavigate = (to: string) => location.assign(to),
  onDirtyChange,
}: {
  sessionIdFromPath?: string | null;
  onNavigate?: (to: string) => void;
  onDirtyChange?: (dirty: boolean) => void;
} = {}) {
  const [info, setInfo] = useState<SeasonalServiceInfo | null>(null);
  const [infoError, setInfoError] = useState("");

  // Stage 1: Setup & saved sessions list
  const [newRegionId, setNewRegionId] = useState("");
  const [newReportDate, setNewReportDate] = useState(todayIso);
  const [newNotes, setNewNotes] = useState("");
  const [creating, setCreating] = useState(false);
  const [createError, setCreateError] = useState("");

  const [savedSessions, setSavedSessions] = useState<ReportSession[]>([]);
  const [sessionsCursor, setSessionsCursor] = useState<string | null>(null);
  const [sessionsLoading, setSessionsLoading] = useState(false);
  const [sessionsError, setSessionsError] = useState("");
  const [filterRegion, setFilterRegion] = useState("");
  const [filterDate, setFilterDate] = useState("");
  const [filterStatus, setFilterStatus] = useState("");

  // Stage 2 & Provenance Drawer state
  const [session, setSession] = useState<ReportSession | null>(null);
  const [preparation, setPreparation] = useState<AnalyticalPreparation | null>(
    null,
  );
  const [operations, setOperations] = useState<PublicOperation[]>([]);
  const [versions, setVersions] = useState<EvidenceVersionSummary[]>([]);
  const [selectedVersionNumber, setSelectedVersionNumber] = useState<
    number | null
  >(null);
  const [compareVersionNumber, setCompareVersionNumber] = useState<
    number | null
  >(null);
  const [selectedVersionRecord, setSelectedVersionRecord] =
    useState<EvidenceVersionRecord | null>(null);
  const [compareVersionRecord, setCompareVersionRecord] =
    useState<EvidenceVersionRecord | null>(null);
  const [loadingVersion, setLoadingVersion] = useState(false);
  const prevLatestRef = useRef<number>(0);

  const [sessionLoadError, setSessionLoadError] = useState("");
  const [pendingMapCount, setPendingMapCount] = useState(0);
  const [timeoutBudget, setTimeoutBudget] = useState<number>(600);
  const [feedbackComments, setFeedbackComments] = useState("");
  const [confirmChecked, setConfirmChecked] = useState(false);
  const [actionBusy, setActionBusy] = useState(false);
  const [actionError, setActionError] = useState("");
  const [actionNotice, setActionNotice] = useState("");

  // Load service info
  useEffect(() => {
    const controller = new AbortController();
    getSeasonalInfo(controller.signal)
      .then((res) => {
        setInfo(res);
        setInfoError("");
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) {
          setInfoError(err instanceof Error ? err.message : String(err));
        }
      });
    return () => controller.abort();
  }, []);

  const refreshSavedSessions = useCallback(
    async (cursor: string | null = null) => {
      setSessionsLoading(true);
      setSessionsError("");
      try {
        const res = await listSeasonalSessions(cursor, 50);
        setSavedSessions((prev) =>
          cursor ? [...prev, ...res.sessions] : [...res.sessions],
        );
        setSessionsCursor(res.next_cursor ?? null);
      } catch (err: unknown) {
        setSessionsError(err instanceof Error ? err.message : String(err));
      } finally {
        setSessionsLoading(false);
      }
    },
    [],
  );

  useEffect(() => {
    if (sessionIdFromPath) return;
    void refreshSavedSessions(null);
  }, [sessionIdFromPath, refreshSavedSessions]);

  const loadPreparationState = useCallback(async (targetId: string) => {
    try {
      const [sess, prep, verList, opsResp] = await Promise.all([
        getSeasonalSession(targetId),
        getSeasonalPreparation(targetId),
        listSeasonalEvidenceVersions(targetId),
        listSeasonalOperations(targetId),
      ]);
      setSession(sess);
      setPreparation(prep);
      setVersions(verList);
      setOperations(opsResp.operations);
      setSessionLoadError("");

      if (verList.length > 0) {
        const highestAvailable = verList[verList.length - 1]!.version_number;
        const latestNum =
          sess.confirmed_evidence_version ?? highestAvailable;
        const prevCandidate =
          verList
            .filter((v) => v.version_number < latestNum)
            .slice(-1)[0]?.version_number ?? null;
        if (highestAvailable > prevLatestRef.current) {
          prevLatestRef.current = highestAvailable;
          setSelectedVersionNumber(latestNum);
          setCompareVersionNumber(latestNum > 1 ? prevCandidate : null);
        } else {
          setSelectedVersionNumber((prev) =>
            prev && verList.some((v) => v.version_number === prev)
              ? prev
              : latestNum,
          );
          if (verList.length >= 2) {
            setCompareVersionNumber((prev) =>
              prev && verList.some((v) => v.version_number === prev)
                ? prev
                : prevCandidate,
            );
          }
        }
      } else {
        prevLatestRef.current = 0;
        setSelectedVersionNumber(null);
        setCompareVersionNumber(null);
      }
    } catch (err: unknown) {
      setSessionLoadError(err instanceof Error ? err.message : String(err));
    }
  }, []);

  useEffect(() => {
    prevLatestRef.current = 0;
    if (!sessionIdFromPath) {
      setSession(null);
      setPreparation(null);
      setVersions([]);
      setOperations([]);
      setSelectedVersionNumber(null);
      setCompareVersionNumber(null);
      setSelectedVersionRecord(null);
      setCompareVersionRecord(null);
      setSessionLoadError("");
      return;
    }
    setPendingMapCount(0);
    setConfirmChecked(false);
    setActionError("");
    setActionNotice("");
    void loadPreparationState(sessionIdFromPath);
  }, [sessionIdFromPath, loadPreparationState]);

  // Poll while map preparation / feedback / freeze operation is active (before HitlSessionView takes over)
  useEffect(() => {
    if (!sessionIdFromPath || !session || session.evidence_version_id) return;
    if (!session.active_operation_id && session.status !== "preparing") return;
    const timer = window.setInterval(() => {
      void loadPreparationState(sessionIdFromPath);
    }, 1000);
    return () => window.clearInterval(timer);
  }, [sessionIdFromPath, session, loadPreparationState]);

  // Load selected & compare EvidenceVersionRecord bodies
  useEffect(() => {
    if (!sessionIdFromPath || !selectedVersionNumber) {
      setSelectedVersionRecord(null);
      return;
    }
    const controller = new AbortController();
    setLoadingVersion(true);
    getSeasonalEvidenceVersion(
      sessionIdFromPath,
      selectedVersionNumber,
      controller.signal,
    )
      .then((rec) => setSelectedVersionRecord(rec))
      .catch(() => setSelectedVersionRecord(null))
      .finally(() => {
        if (!controller.signal.aborted) setLoadingVersion(false);
      });
    return () => controller.abort();
  }, [sessionIdFromPath, selectedVersionNumber]);

  useEffect(() => {
    if (
      !sessionIdFromPath ||
      !compareVersionNumber ||
      compareVersionNumber === selectedVersionNumber
    ) {
      setCompareVersionRecord(null);
      return;
    }
    const controller = new AbortController();
    getSeasonalEvidenceVersion(
      sessionIdFromPath,
      compareVersionNumber,
      controller.signal,
    )
      .then((rec) => setCompareVersionRecord(rec))
      .catch(() => setCompareVersionRecord(null));
    return () => controller.abort();
  }, [sessionIdFromPath, compareVersionNumber, selectedVersionNumber]);

  const selectedNewRegion = useMemo(
    () => info?.regions.find((r) => r.region_id === newRegionId) ?? null,
    [info, newRegionId],
  );
  const previewCalendar = useMemo(
    () => calendarFor(selectedNewRegion, newReportDate),
    [selectedNewRegion, newReportDate],
  );
  const previewChecklist = useMemo(
    () => checklist(previewCalendar),
    [previewCalendar],
  );
  const allPreviewExcluded =
    previewCalendar.length > 0 &&
    previewCalendar.every((s) => s.mode === "excluded");

  const activeSessionChecklist = useMemo(
    () => (session ? checklist(session.calendar ?? []) : []),
    [session],
  );

  const filteredSessions = useMemo(
    () =>
      savedSessions.filter((row) => {
        if (filterRegion && row.region_id !== filterRegion) return false;
        if (filterDate && row.report_date !== filterDate) return false;
        if (filterStatus && row.status !== filterStatus) return false;
        return true;
      }),
    [savedSessions, filterRegion, filterDate, filterStatus],
  );

  const orderedOps = useMemo(
    () => orderedOperations(operations),
    [operations],
  );
  const diagnostics = useMemo(
    () => seasonalLlmDiagnostics(orderedOps),
    [orderedOps],
  );
  const latestFailedOp = useMemo(() => {
    const latest = operations[0];
    return latest && ["failed", "uncertain"].includes(latest.status)
      ? latest
      : null;
  }, [operations]);
  const failedOp = latestFailedOp;
  const activeOp = useMemo(
    () =>
      session?.active_operation_id
        ? (operations.find(
            (op) => op.operation_id === session.active_operation_id,
          ) ?? null)
        : null,
    [operations, session?.active_operation_id],
  );

  async function handleCreateSession(e: React.FormEvent) {
    e.preventDefault();
    setCreateError("");
    if (!newRegionId) {
      setCreateError("Select a region explicitly before creating a session.");
      return;
    }
    if (parseMonthFromIsoDate(newReportDate) === null) {
      setCreateError(
        "Enter a valid ISO report date (YYYY-MM-DD) before creating a session.",
      );
      return;
    }
    if (allPreviewExcluded) {
      setCreateError(
        "All seasonal cycles are excluded for the selected cutoff month.",
      );
      return;
    }
    setCreating(true);
    try {
      const created = await createSeasonalSession({
        request_id: requestId(),
        region_id: newRegionId,
        report_date: newReportDate,
        notes: newNotes,
      });
      onNavigate(`/seasonal-outlook/sessions/${created.session_id}`);
    } catch (err: unknown) {
      setCreateError(err instanceof Error ? err.message : String(err));
    } finally {
      setCreating(false);
    }
  }

  async function handleStartExtraction() {
    if (!session || !sessionIdFromPath) return;
    setActionBusy(true);
    setActionError("");
    setActionNotice("");
    try {
      await startSeasonalExtraction(sessionIdFromPath, {
        request_id: requestId(),
        expected_session_revision: session.revision,
        timeout_seconds: timeoutBudget,
      });
      setActionNotice(
        "Map extraction started (extraction → visual review → refinement)…",
      );
      await loadPreparationState(sessionIdFromPath);
    } catch (err: unknown) {
      setActionError(err instanceof Error ? err.message : String(err));
      if (err instanceof ApiFailure && err.status === 409) {
        void loadPreparationState(sessionIdFromPath);
      }
    } finally {
      setActionBusy(false);
    }
  }

  async function handleSubmitFeedback() {
    if (!session || !sessionIdFromPath || !feedbackComments.trim()) return;
    setActionBusy(true);
    setActionError("");
    setActionNotice("");
    try {
      const latestVer = session.latest_evidence_version;
      await submitSeasonalEvidenceFeedback(sessionIdFromPath, {
        request_id: requestId(),
        expected_session_revision: session.revision,
        version_number: latestVer,
        comments: feedbackComments.trim(),
        timeout_seconds: timeoutBudget,
      });
      setFeedbackComments("");
      setConfirmChecked(false);
      setActionNotice(
        `Revising map evidence V${latestVer} with analyst feedback…`,
      );
      await loadPreparationState(sessionIdFromPath);
    } catch (err: unknown) {
      setActionError(err instanceof Error ? err.message : String(err));
      if (err instanceof ApiFailure && err.status === 409) {
        void loadPreparationState(sessionIdFromPath);
      }
    } finally {
      setActionBusy(false);
    }
  }

  async function handleConfirmEvidence() {
    if (!session || !sessionIdFromPath || !confirmChecked) return;
    setActionBusy(true);
    setActionError("");
    setActionNotice("");
    try {
      await confirmSeasonalEvidence(sessionIdFromPath, {
        request_id: requestId(),
        expected_session_revision: session.revision,
        version_number: session.latest_evidence_version,
        confirmed: true,
      });
      setConfirmChecked(false);
      setActionNotice("Freezing confirmed map evidence manifest…");
      await loadPreparationState(sessionIdFromPath);
    } catch (err: unknown) {
      setActionError(err instanceof Error ? err.message : String(err));
      if (err instanceof ApiFailure && err.status === 409) {
        void loadPreparationState(sessionIdFromPath);
      }
    } finally {
      setActionBusy(false);
    }
  }

  async function handleRetryPreparationOp() {
    if (!session || !sessionIdFromPath || !failedOp) return;
    setActionBusy(true);
    setActionError("");
    setActionNotice("");
    try {
      await retrySeasonalOperation(sessionIdFromPath, failedOp.operation_id, {
        request_id: requestId(),
        expected_session_revision: session.revision,
        expected_operation_attempt: failedOp.attempt,
        timeout_seconds: timeoutBudget,
      });
      setActionNotice("Retrying map preparation operation…");
      await loadPreparationState(sessionIdFromPath);
    } catch (err: unknown) {
      setActionError(err instanceof Error ? err.message : String(err));
      if (err instanceof ApiFailure && err.status === 409) {
        void loadPreparationState(sessionIdFromPath);
      }
    } finally {
      setActionBusy(false);
    }
  }

  // Stage 3: Frozen EvidenceManifest -> Shared <HitlSessionView /> prose review & 3-format export!
  if (sessionIdFromPath && session?.evidence_version_id) {
    return (
      <HitlSessionView
        sessionId={sessionIdFromPath}
        client={seasonalWorkspaceClient}
        startDraftPath="/drafting/start"
        isFullReview={() => true}
        supportsContinuePreparation={false}
        supportsSliceContinue={false}
        preparationHeaderTitle="Preparing seasonal outlook workspace"
        draftingCardMessage="Executing the 3-stage scientific prose chain (draft → report review → redraft) strictly from confirmed map evidence, or applying your requested AI rewrite."
        coverageCaption="Map metadata"
        figureAltFallback="forecast map"
        chartsTabLabel="Forecast maps"
        sourcesTabLabel="Map signals"
        reportBlockingReasonOverrides={SEASONAL_BLOCKING_REASONS}
        exportFormats={SEASONAL_EXPORT_FORMATS}
        retryTimeoutOptions={TIMEOUT_OPTIONS}
        renderSessionMeta={(liveSess) =>
          liveSess ? (
            <p>
              <strong>{liveSess.region_label}</strong> · Cutoff{" "}
              {liveSess.report_date} ({liveSess.report_month}) · Confirmed map
              evidence{" "}
              <span className="badge badge-ready">
                V{liveSess.confirmed_evidence_version ?? "—"}
              </span>
            </p>
          ) : null
        }
        headerExtras={(liveSess) => (
          <details className="panel stack" style={{ marginBottom: 16 }}>
            <summary>
              <strong>
                Map Evidence History &amp; Provenance (V1–V
                {liveSess?.latest_evidence_version ?? versions.length} ·
                confirmed V{liveSess?.confirmed_evidence_version ?? "—"})
              </strong>
            </summary>
            <div style={{ marginTop: 12 }}>
              <EvidenceVersionsInspector
                sessionId={sessionIdFromPath}
                versions={versions}
                stagedMaps={preparation?.staged_maps ?? []}
                figures={preparation?.figures ?? []}
                inputPackageArtifact={
                  liveSess?.input_package_artifact ??
                  session.input_package_artifact
                }
                selectedVersionNumber={selectedVersionNumber}
                onSelectVersionNumber={setSelectedVersionNumber}
                compareVersionNumber={compareVersionNumber}
                onSelectCompareVersionNumber={setCompareVersionNumber}
                selectedRecord={selectedVersionRecord}
                compareRecord={compareVersionRecord}
                loadingVersion={loadingVersion}
              />
            </div>
          </details>
        )}
        onDirtyChange={onDirtyChange}
      />
    );
  }

  // Stage 1: Setup & Saved Sessions View
  if (!sessionIdFromPath) {
    return (
      <div className="stack">
        {infoError && (
          <p role="alert">
            Seasonal Outlook service info unavailable: {infoError}
          </p>
        )}
        {info && !info.enabled && (
          <div className="warning-box" role="status">
            <strong>Seasonal processing is not enabled in this runtime.</strong>{" "}
            {info.configuration_errors?.length
              ? info.configuration_errors.join("; ")
              : "Saved sessions remain accessible when storage is configured."}
          </div>
        )}

        <div className="form-grid">
          <section className="panel stack" aria-label="New seasonal analysis">
            <h2>Prepare new Seasonal Outlook</h2>
            <form
              className="stack"
              onSubmit={(e) => void handleCreateSession(e)}
            >
              <div className="field">
                <label htmlFor="seasonal-region">
                  Region (explicit choice required)
                </label>
                <select
                  id="seasonal-region"
                  value={newRegionId}
                  onChange={(e) => setNewRegionId(e.target.value)}
                >
                  <option value="">— Select region —</option>
                  {(info?.regions ?? []).map((r) => (
                    <option key={r.region_id} value={r.region_id}>
                      {regionOption(r)}
                    </option>
                  ))}
                </select>
                {selectedNewRegion && (
                  <p className="field-hint">
                    Map codes:{" "}
                    <strong>{selectedNewRegion.map_codes.join(", ")}</strong>
                    {selectedNewRegion.optional_map_codes?.length
                      ? ` (optional: ${selectedNewRegion.optional_map_codes.join(", ")})`
                      : ""}
                    {selectedNewRegion.map_selection_note
                      ? ` — ${selectedNewRegion.map_selection_note}`
                      : ""}
                  </p>
                )}
              </div>

              <div className="field">
                <label htmlFor="seasonal-cutoff-date">
                  Report date &amp; availability cutoff
                </label>
                <input
                  id="seasonal-cutoff-date"
                  type="date"
                  max={todayIso()}
                  value={newReportDate}
                  onChange={(e) => setNewReportDate(e.target.value)}
                />
              </div>

              {previewCalendar.length > 0 && (
                <div className="stack">
                  <strong>Seasonal calendar for {newReportDate}:</strong>
                  <div className="data-table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Season</th>
                          <th>Rainy months</th>
                          <th>Mode</th>
                        </tr>
                      </thead>
                      <tbody>
                        {previewCalendar.map((s) => (
                          <tr key={s.season_id}>
                            <td>{s.label}</td>
                            <td>{s.rainy_months.join(", ")}</td>
                            <td>
                              <span className="badge badge-muted">
                                {s.mode.replaceAll("_", " ")}
                              </span>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                  {allPreviewExcluded ? (
                    <div className="warning-box">
                      All seasonal cycles are excluded for this cutoff month.
                      Choose an active seasonal month.
                    </div>
                  ) : (
                    <p className="field-hint">
                      Expected map products:{" "}
                      {previewChecklist.map((k) => PRODUCTS[k] || k).join(", ")}
                    </p>
                  )}
                </div>
              )}

              <div className="field">
                <label htmlFor="seasonal-notes">
                  Analyst availability, scoping &amp; verified context notes
                  (optional)
                </label>
                <textarea
                  id="seasonal-notes"
                  value={newNotes}
                  maxLength={10000}
                  placeholder="Optional framing notes, product gaps, or verified external context (e.g. ENSO/IOD, RCOF, crop status — attributed separately from map readings)…"
                  onChange={(e) => setNewNotes(e.target.value)}
                />
              </div>

              {createError && <p role="alert">{createError}</p>}

              <div className="actions">
                <button
                  type="submit"
                  className="primary"
                  disabled={
                    creating ||
                    !newRegionId ||
                    allPreviewExcluded ||
                    Boolean(info && !info.enabled)
                  }
                >
                  {creating ? "Creating session…" : "Create analysis package"}
                </button>
              </div>
            </form>
          </section>

          <section
            className="panel stack"
            aria-label="Saved seasonal outlook sessions"
          >
            <div className="panel-heading">
              <h2>Saved seasonal sessions</h2>
              <button
                type="button"
                disabled={sessionsLoading}
                onClick={() => void refreshSavedSessions(null)}
              >
                Refresh
              </button>
            </div>

            <div className="form-grid">
              <div className="field">
                <label htmlFor="hist-region">Filter region</label>
                <select
                  id="hist-region"
                  value={filterRegion}
                  onChange={(e) => setFilterRegion(e.target.value)}
                >
                  <option value="">All regions</option>
                  {(info?.regions ?? []).map((r) => (
                    <option key={r.region_id} value={r.region_id}>
                      {regionOption(r)}
                    </option>
                  ))}
                </select>
                {selectedNewRegion && (
                  <p className="field-hint">
                    Map codes:{" "}
                    <strong>{selectedNewRegion.map_codes.join(", ")}</strong>
                    {selectedNewRegion.optional_map_codes?.length
                      ? ` (optional: ${selectedNewRegion.optional_map_codes.join(", ")})`
                      : ""}
                    {selectedNewRegion.map_selection_note
                      ? ` — ${selectedNewRegion.map_selection_note}`
                      : ""}
                  </p>
                )}
              </div>
              <div className="field">
                <label htmlFor="hist-date">Filter cutoff date</label>
                <input
                  id="hist-date"
                  type="date"
                  value={filterDate}
                  onChange={(e) => setFilterDate(e.target.value)}
                />
              </div>
              <div className="field">
                <label htmlFor="hist-status">Filter status</label>
                <select
                  id="hist-status"
                  value={filterStatus}
                  onChange={(e) => setFilterStatus(e.target.value)}
                >
                  <option value="">All statuses</option>
                  <option value="configuring">configuring</option>
                  <option value="preparing">preparing</option>
                  <option value="awaiting_evidence_review">
                    awaiting_evidence_review
                  </option>
                  <option value="ready_for_drafting">ready_for_drafting</option>
                  <option value="drafting">drafting</option>
                  <option value="awaiting_review">awaiting_review</option>
                  <option value="review_complete">review_complete</option>
                  <option value="completed">completed</option>
                  <option value="operation_failed">operation_failed</option>
                </select>
              </div>
            </div>

            {sessionsError && <p className="field-hint">{sessionsError}</p>}

            {filteredSessions.length === 0 ? (
              <p>No saved seasonal sessions match the current filters.</p>
            ) : (
              <div className="data-table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Region</th>
                      <th>Cutoff date</th>
                      <th>Status</th>
                      <th>Action</th>
                    </tr>
                  </thead>
                  <tbody>
                    {filteredSessions.map((row) => (
                      <tr key={row.session_id}>
                        <td>{row.region_label || row.region_id}</td>
                        <td>{row.report_date}</td>
                        <td>
                          <span className={statusBadgeClass(row.status)}>
                            {row.status.replaceAll("_", " ")}
                          </span>
                        </td>
                        <td>
                          <a
                            href={`/seasonal-outlook/sessions/${row.session_id}`}
                            className="button-link"
                            onClick={(e) => {
                              e.preventDefault();
                              onNavigate(
                                `/seasonal-outlook/sessions/${row.session_id}`,
                              );
                            }}
                          >
                            Open
                          </a>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {sessionsCursor && (
              <div className="actions">
                <button
                  type="button"
                  disabled={sessionsLoading}
                  onClick={() => void refreshSavedSessions(sessionsCursor)}
                >
                  Load older sessions
                </button>
              </div>
            )}
          </section>
        </div>
      </div>
    );
  }

  // Stage 2: Map Upload & Iterative Map Evidence Review Gate (`so-preparation-v1`)
  const stagedMaps = preparation?.staged_maps ?? [];
  const completedStages =
    (activeOp ?? latestFailedOp)?.completed_stages ??
    preparation?.completed_stages ??
    [];
  const isPrepRunning =
    Boolean(session?.active_operation_id) || session?.status === "preparing";
  const isViewingLatestVersion =
    session !== null &&
    selectedVersionNumber === session.latest_evidence_version;

  return (
    <div className="stack">
      {sessionLoadError && <p role="alert">{sessionLoadError}</p>}

      {!session && !sessionLoadError && (
        <section className="panel">
          <p role="status">Loading Seasonal Outlook session…</p>
        </section>
      )}

      {session && (
        <>
          <section
            className="panel stack"
            aria-label="Seasonal session preparation header"
          >
            <div className="panel-heading">
              <div>
                <h2>{session.report_title}</h2>
                <small>
                  {session.region_label} · Cutoff {session.report_date} ·
                  Session <code>{session.session_id.slice(0, 8)}</code> ·
                  Revision {session.revision}
                </small>
              </div>
              <span className={statusBadgeClass(session.status)}>
                {session.status.replaceAll("_", " ")}
              </span>
            </div>

            {actionNotice && (
              <p role="status" className="notice">
                {actionNotice}
              </p>
            )}
            {actionError && <p role="alert">{actionError}</p>}

            {session.calendar.length > 0 && (
              <div className="field-hint">
                <strong>Active seasonal cycles:</strong>{" "}
                {session.calendar
                  .map(
                    (c) =>
                      `${c.label} (${c.mode.replaceAll("_", " ")})`,
                  )
                  .join(" · ")}
              </div>
            )}

            {session.limitations.length > 0 && (
              <div className="warning-box" role="note">
                <strong>Scope &amp; calendar caveats:</strong>
                <ul>
                  {session.limitations.map((lim, idx) => (
                    <li key={idx}>{lim}</li>
                  ))}
                </ul>
              </div>
            )}

            {(isPrepRunning ||
              session.latest_evidence_version > 0 ||
              session.status === "operation_failed") && (
              <div className="prep-card stack">
                <div className="prep-header">
                  <strong>
                    Map Evidence Preparation (so-preparation-v1)
                  </strong>
                  <span>
                    {isPrepRunning
                      ? `Running (${activeOp?.active_stage ?? "processing"})…`
                      : session.status === "awaiting_evidence_review"
                        ? `Paused for analyst review · V${session.latest_evidence_version}`
                        : session.status.replaceAll("_", " ")}
                  </span>
                </div>
                <ol className="prep-stepper" aria-label="Map extraction stages">
                  {[
                    { id: "extraction", label: "Map extraction" },
                    { id: "review", label: "Visual review" },
                    { id: "refinement", label: "Evidence refinement" },
                  ].map((st, idx) => {
                    const done =
                      completedStages.includes(st.id) ||
                      session.latest_evidence_version >= 2;
                    const active =
                      isPrepRunning && activeOp?.active_stage === st.id;
                    const state = done ? "done" : active ? "active" : "pending";
                    return (
                      <li
                        key={st.id}
                        className={`prep-step prep-step-${state}`}
                      >
                        <span className="prep-step-indicator">
                          {done ? "✓" : idx + 1}
                        </span>
                        <span className="prep-step-label">{st.label}</span>
                      </li>
                    );
                  })}
                  {(session.latest_evidence_version >= 3 ||
                    activeOp?.kind === "evidence_feedback") && (
                    <li
                      className={`prep-step prep-step-${
                        activeOp?.kind === "evidence_feedback" && isPrepRunning
                          ? "active"
                          : "done"
                      }`}
                    >
                      <span className="prep-step-indicator">
                        {activeOp?.kind === "evidence_feedback" && isPrepRunning
                          ? "…"
                          : "✓"}
                      </span>
                      <span className="prep-step-label">
                        Analyst feedback (V{session.latest_evidence_version})
                      </span>
                    </li>
                  )}
                </ol>
              </div>
            )}

            {session.status === "operation_failed" && failedOp && (
              <div className="warning-box stack" role="alert">
                <strong>
                  {failedOp.status === "uncertain"
                    ? `Map preparation outcome uncertain (${failedOp.failure_class ?? "external_outcome_unknown"})`
                    : `Map preparation failed (${failedOp.failure_class ?? "error"})`}
                </strong>
                <p>
                  {modelFailureMessage(failedOp) ||
                    failedOp.error_message ||
                    "An operation failed while processing forecast maps. Saved maps and completed stage receipts are retained."}
                  {failedOp.status === "uncertain"
                    ? " External outcome is uncertain; retrying reuses completed stage receipts without repeating finished stages."
                    : ""}
                </p>
                <div className="actions">
                  <label>
                    Timeout budget{" "}
                    <select
                      aria-label="Preparation retry timeout"
                      value={timeoutBudget}
                      disabled={actionBusy}
                      onChange={(e) => setTimeoutBudget(Number(e.target.value))}
                    >
                      {TIMEOUT_OPTIONS.map((sec) => (
                        <option key={sec} value={sec}>
                          {sec}s
                        </option>
                      ))}
                    </select>
                  </label>
                  <button
                    type="button"
                    className="primary"
                    disabled={actionBusy}
                    onClick={() => void handleRetryPreparationOp()}
                  >
                    Retry failed operation
                  </button>
                </div>
              </div>
            )}
          </section>

          {session.status === "configuring" && (
            <>
              <MapUploadPanel
                sessionId={session.session_id}
                reportDate={session.report_date}
                stagedMaps={stagedMaps}
                limits={resolveLimits(info)}
                expectedChecklist={activeSessionChecklist}
                onPreparationUpdated={async (updated) => {
                  setPreparation(updated);
                  const latestSession = await getSeasonalSession(
                    session.session_id,
                  );
                  setSession(latestSession);
                }}
                onPendingCountChange={setPendingMapCount}
              />

              <section
                className="panel stack"
                aria-label="Start map evidence extraction"
              >
                <h3>Start multimodal map extraction</h3>
                <p className="field-hint">
                  Runs the 3-stage scientific vision pipeline (
                  <code>extraction → review → refinement</code>) and pauses at
                  the Map Evidence Review Gate so you can inspect, revise, and
                  confirm extracted signals before report drafting.
                </p>
                {pendingMapCount > 0 && (
                  <p className="notice">
                    Save or clear {pendingMapCount} pending map file(s) above
                    before starting extraction.
                  </p>
                )}
                <div className="actions">
                  <label>
                    Timeout budget{" "}
                    <select
                      aria-label="Extraction timeout budget"
                      value={timeoutBudget}
                      disabled={actionBusy}
                      onChange={(e) => setTimeoutBudget(Number(e.target.value))}
                    >
                      {TIMEOUT_OPTIONS.map((sec) => (
                        <option key={sec} value={sec}>
                          {sec}s
                        </option>
                      ))}
                    </select>
                  </label>
                  <button
                    type="button"
                    className="primary"
                    disabled={
                      actionBusy ||
                      pendingMapCount > 0 ||
                      stagedMaps.length === 0
                    }
                    onClick={() => void handleStartExtraction()}
                  >
                    Start evidence extraction
                  </button>
                </div>
              </section>
            </>
          )}

          {versions.length > 0 && (
            <section
              className="panel stack"
              aria-label="Map evidence inspector"
            >
              <EvidenceVersionsInspector
                sessionId={session.session_id}
                versions={versions}
                stagedMaps={stagedMaps}
                figures={preparation?.figures ?? []}
                inputPackageArtifact={session.input_package_artifact}
                selectedVersionNumber={selectedVersionNumber}
                onSelectVersionNumber={setSelectedVersionNumber}
                compareVersionNumber={compareVersionNumber}
                onSelectCompareVersionNumber={setCompareVersionNumber}
                selectedRecord={selectedVersionRecord}
                compareRecord={compareVersionRecord}
                loadingVersion={loadingVersion}
              />
            </section>
          )}

          {session.status === "awaiting_evidence_review" &&
            !session.active_operation_id && (
              <div className="form-grid">
                <section
                  className="panel stack"
                  aria-label="Request map evidence revision"
                >
                  <h3>Revise extracted map evidence (optional)</h3>
                  <p className="field-hint">
                    Submit free-text analyst comments to re-inspect the uploaded
                    forecast maps and publish a new evidence version (V
                    {session.latest_evidence_version + 1}). Prose drafting
                    stages remain strictly isolated from raw map comments.
                  </p>
                  <div className="field">
                    <label htmlFor="seasonal-feedback-comments">
                      Request evidence revision (analyst comments)
                    </label>
                    <textarea
                      id="seasonal-feedback-comments"
                      value={feedbackComments}
                      maxLength={20000}
                      disabled={actionBusy}
                      placeholder="Describe corrections to legend classes, geographic signal boundaries, magnitudes, or missed anomalies…"
                      onChange={(e) => setFeedbackComments(e.target.value)}
                    />
                  </div>
                  <div className="actions">
                    <label>
                      Timeout{" "}
                      <select
                        aria-label="Feedback timeout budget"
                        value={timeoutBudget}
                        disabled={actionBusy}
                        onChange={(e) =>
                          setTimeoutBudget(Number(e.target.value))
                        }
                      >
                        {TIMEOUT_OPTIONS.map((sec) => (
                          <option key={sec} value={sec}>
                            {sec}s
                          </option>
                        ))}
                      </select>
                    </label>
                    <button
                      type="button"
                      disabled={actionBusy || !feedbackComments.trim()}
                      onClick={() => void handleSubmitFeedback()}
                    >
                      Revise evidence
                    </button>
                  </div>
                </section>

                <section
                  className="panel stack"
                  aria-label="Confirm map evidence and freeze workspace"
                >
                  <h3>Confirm map evidence (V{session.latest_evidence_version})</h3>
                  <p className="field-hint">
                    Confirming V{session.latest_evidence_version} permanently
                    freezes the session&apos;s immutable{" "}
                    <code>EvidenceManifest</code>, binds every readable signal
                    to an inline <code>[S1..Sn]</code> citation pill, and opens
                    the HITL 2.0 rich-text report drafting workspace.
                  </p>
                  {preparation && !preparation.draft_eligible && (
                    <div className="warning-box" role="alert">
                      {preparation.draft_ineligibility_reason ||
                        "Current map evidence is not eligible for report drafting (ensure at least one readable map signal and eligible season)."}
                    </div>
                  )}
                  {!isViewingLatestVersion && (
                    <p className="notice">
                      Switch the inspector above to the latest version (V
                      {session.latest_evidence_version}) before confirming.
                    </p>
                  )}
                  <label>
                    <input
                      type="checkbox"
                      checked={confirmChecked}
                      disabled={
                        actionBusy ||
                        !isViewingLatestVersion ||
                        Boolean(preparation && !preparation.draft_eligible)
                      }
                      onChange={(e) => setConfirmChecked(e.target.checked)}
                    />{" "}
                    I confirm that evidence version V
                    {session.latest_evidence_version} accurately reflects the
                    uploaded forecast maps and is ready to freeze for report
                    drafting.
                  </label>
                  <div className="actions">
                    <button
                      type="button"
                      className="primary"
                      disabled={
                        actionBusy ||
                        !confirmChecked ||
                        !isViewingLatestVersion ||
                        Boolean(preparation && !preparation.draft_eligible)
                      }
                      onClick={() => void handleConfirmEvidence()}
                    >
                      Confirm evidence and freeze workspace
                    </button>
                  </div>
                </section>
              </div>
            )}

          {diagnostics && <LlmDiagnosticsPanel diagnostics={diagnostics} />}
        </>
      )}
    </div>
  );
}
