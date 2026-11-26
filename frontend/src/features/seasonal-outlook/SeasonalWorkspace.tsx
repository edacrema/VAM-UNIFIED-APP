import { useCallback, useEffect, useMemo, useState } from "react";
import LlmDiagnosticsPanel from "../../shared-ui/LlmDiagnosticsPanel";
import MapUploadPanel from "./MapUploadPanel";
import {
  SeasonalApiError,
  createSeasonalRun,
  getSeasonalDownloadLink,
  getSeasonalInfo,
  getSeasonalInputManifest,
  getSeasonalInputPackageLink,
  getSeasonalOperationDetail,
  getSeasonalRun,
  getSeasonalVersion,
  listSeasonalRuns,
  resolveDownloadHref,
  runSeasonalAction,
  seasonalMapImageUrl,
} from "./api";
import {
  PRODUCTS,
  calendarFor,
  checklist,
  evidenceDiff,
  orderedOperations,
  randomRequestId,
  regionOption,
  seasonalLlmDiagnostics,
} from "./seasonalHelpers";
import type {
  SeasonalEvidenceDocument,
  SeasonalInputManifest,
  SeasonalOperationDetail,
  SeasonalRun,
  SeasonalRunSummary,
  SeasonalServiceInfo,
} from "./types";

type WorkspaceTab = "input" | "evidence" | "report";

function todayIso(): string {
  return new Date().toISOString().slice(0, 10);
}

function statusBadgeClass(status: string): string {
  if (status === "completed" || status === "awaiting_review") {
    return "badge badge-ready";
  }
  if (status === "failed" || status === "interrupted") {
    return "badge badge-warn";
  }
  return "badge badge-muted";
}

export default function SeasonalWorkspace({
  runIdFromPath,
  onNavigate,
}: {
  runIdFromPath: string | null;
  onNavigate: (to: string) => void;
}) {
  const [info, setInfo] = useState<SeasonalServiceInfo | null>(null);
  const [infoError, setInfoError] = useState("");

  // Create run form
  const [newRegionId, setNewRegionId] = useState("");
  const [newReportDate, setNewReportDate] = useState(todayIso);
  const [newNotes, setNewNotes] = useState("");
  const [creating, setCreating] = useState(false);
  const [createError, setCreateError] = useState("");

  // History list & filters
  const [historyRows, setHistoryRows] = useState<SeasonalRunSummary[]>([]);
  const [historyLoading, setHistoryLoading] = useState(false);
  const [historyError, setHistoryError] = useState("");
  const [filterRegion, setFilterRegion] = useState("");
  const [filterDate, setFilterDate] = useState("");
  const [filterStatus, setFilterStatus] = useState("");
  const [hasMoreHistory, setHasMoreHistory] = useState(false);

  // Active selected run
  const [run, setRun] = useState<SeasonalRun | null>(null);
  const [runError, setRunError] = useState("");
  const [runGoneMessage, setRunGoneMessage] = useState("");
  const [activeTab, setActiveTab] = useState<WorkspaceTab>("input");
  const [pendingMapCount, setPendingMapCount] = useState(0);
  const [inputManifest, setInputManifest] =
    useState<SeasonalInputManifest | null>(null);

  // Evidence viewer & diff
  const [selectedVersionId, setSelectedVersionId] = useState("");
  const [compareVersionId, setCompareVersionId] = useState("");
  const [selectedEvidence, setSelectedEvidence] =
    useState<SeasonalEvidenceDocument | null>(null);
  const [compareEvidence, setCompareEvidence] =
    useState<SeasonalEvidenceDocument | null>(null);
  const [selectedMapIdx, setSelectedMapIdx] = useState(0);
  const [evidenceLoading, setEvidenceLoading] = useState(false);

  // Analyst actions (extract / feedback / confirm / retry)
  const [feedbackComments, setFeedbackComments] = useState("");
  const [confirmChecked, setConfirmChecked] = useState(false);
  const [retryTimeout, setRetryTimeout] = useState<600 | 1200 | 1800>(600);
  const [actionBusy, setActionBusy] = useState(false);
  const [actionMessage, setActionMessage] = useState("");
  const [actionError, setActionError] = useState("");

  // Operation details cache (for report & review resolutions)
  const [operationDetails, setOperationDetails] = useState<
    Record<string, SeasonalOperationDetail>
  >({});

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

  const refreshHistory = useCallback(
    async (beforeCursor?: number) => {
      setHistoryLoading(true);
      setHistoryError("");
      try {
        const rows = await listSeasonalRuns({
          region_id: filterRegion || undefined,
          report_date: filterDate || undefined,
          status: filterStatus || undefined,
          before: beforeCursor,
          limit: 20,
        });
        setHistoryRows((prev) =>
          beforeCursor !== undefined ? [...prev, ...rows] : rows,
        );
        setHasMoreHistory(rows.length === 20);
      } catch (err: unknown) {
        setHistoryError(err instanceof Error ? err.message : String(err));
      } finally {
        setHistoryLoading(false);
      }
    },
    [filterRegion, filterDate, filterStatus],
  );

  useEffect(() => {
    void refreshHistory();
  }, [refreshHistory]);

  const loadRun = useCallback(async (targetId: string, preserveTab = false) => {
    setRunError("");
    setRunGoneMessage("");
    try {
      const loaded = await getSeasonalRun(targetId);
      setRun(loaded);
      if (!preserveTab) {
        if (loaded.status === "completed") {
          setActiveTab("report");
        } else if (
          loaded.status === "awaiting_review" ||
          loaded.versions.length > 0
        ) {
          setActiveTab("evidence");
        } else {
          setActiveTab("input");
        }
      }
    } catch (err: unknown) {
      setRun(null);
      if (err instanceof SeasonalApiError && err.status === 410) {
        setRunGoneMessage(err.detail);
      } else {
        setRunError(err instanceof Error ? err.message : String(err));
      }
    }
  }, []);

  useEffect(() => {
    if (!runIdFromPath) {
      setRun(null);
      setRunError("");
      setRunGoneMessage("");
      return;
    }
    setPendingMapCount(0);
    setConfirmChecked(false);
    setActionError("");
    setActionMessage("");
    void loadRun(runIdFromPath, false);
  }, [runIdFromPath, loadRun]);

  // Poll every 5s while an operation is active
  useEffect(() => {
    if (!run) return;
    const isRunning =
      Boolean(run.active) ||
      run.status === "queued" ||
      run.status === "running";
    if (!isRunning) return;
    const timer = window.setInterval(() => {
      void loadRun(run.id, true);
    }, 5000);
    return () => window.clearInterval(timer);
  }, [run, loadRun]);

  // Load input manifest when maps exist
  useEffect(() => {
    if (!run || run.maps.length === 0) {
      setInputManifest(null);
      return;
    }
    const controller = new AbortController();
    getSeasonalInputManifest(run.id, controller.signal)
      .then((manifest) => setInputManifest(manifest))
      .catch(() => setInputManifest(null));
    return () => controller.abort();
  }, [run?.id, run?.maps.length, run?.revision]);

  // Keep selectedVersionId pointed to current_evidence when new versions arrive
  useEffect(() => {
    if (!run || run.versions.length === 0) {
      setSelectedVersionId("");
      setCompareVersionId("");
      setSelectedEvidence(null);
      setCompareEvidence(null);
      return;
    }
    const target =
      run.current_evidence || run.versions[run.versions.length - 1].id;
    setSelectedVersionId((prev) =>
      prev && run.versions.some((v) => v.id === prev) ? prev : target,
    );
    if (run.versions.length >= 2) {
      const idx = run.versions.findIndex((v) => v.id === target);
      const prevVer = idx > 0 ? run.versions[idx - 1].id : "";
      setCompareVersionId((prev) =>
        prev && run.versions.some((v) => v.id === prev) ? prev : prevVer,
      );
    } else {
      setCompareVersionId("");
    }
  }, [run?.id, run?.current_evidence, run?.versions.length]);

  // Fetch selected & comparison evidence JSON
  useEffect(() => {
    if (!run || !selectedVersionId) {
      setSelectedEvidence(null);
      return;
    }
    const controller = new AbortController();
    setEvidenceLoading(true);
    getSeasonalVersion(run.id, selectedVersionId, controller.signal)
      .then((doc) => {
        setSelectedEvidence(doc);
        setSelectedMapIdx(0);
      })
      .catch(() => setSelectedEvidence(null))
      .finally(() => {
        if (!controller.signal.aborted) setEvidenceLoading(false);
      });
    return () => controller.abort();
  }, [run?.id, selectedVersionId]);

  useEffect(() => {
    if (!run || !compareVersionId || compareVersionId === selectedVersionId) {
      setCompareEvidence(null);
      return;
    }
    const controller = new AbortController();
    getSeasonalVersion(run.id, compareVersionId, controller.signal)
      .then((doc) => setCompareEvidence(doc))
      .catch(() => setCompareEvidence(null));
    return () => controller.abort();
  }, [run?.id, compareVersionId, selectedVersionId]);

  const ops = useMemo(
    () => orderedOperations(run?.operations),
    [run?.operations],
  );

  // Automatically load operation detail for latest completed report operation
  useEffect(() => {
    if (!run) return;
    const completedOps = ops.filter(
      (o) => o.status === "completed" && o.output && !operationDetails[o.id],
    );
    for (const op of completedOps) {
      void getSeasonalOperationDetail(run.id, op.id)
        .then((detail) =>
          setOperationDetails((prev) => ({ ...prev, [op.id]: detail })),
        )
        .catch(() => undefined);
    }
  }, [run, ops, operationDetails]);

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

  const activeRunRegion = useMemo(
    () => info?.regions.find((r) => r.region_id === run?.region_id) ?? null,
    [info, run?.region_id],
  );
  const activeCalendar = useMemo(
    () =>
      inputManifest?.calendar ??
      (run ? calendarFor(activeRunRegion, run.report_date) : []),
    [inputManifest, activeRunRegion, run],
  );
  const activeChecklist = useMemo(
    () => checklist(activeCalendar),
    [activeCalendar],
  );

  const versionChanges = useMemo(() => {
    if (!compareEvidence || !selectedEvidence) return null;
    return evidenceDiff(compareEvidence, selectedEvidence);
  }, [compareEvidence, selectedEvidence]);

  const latestReportDetail = useMemo(() => {
    for (let i = ops.length - 1; i >= 0; i -= 1) {
      const op = ops[i];
      const detail = operationDetails[op.id];
      if (
        op.phase === "report" &&
        op.status === "completed" &&
        detail?.output?.report
      ) {
        return detail;
      }
    }
    return null;
  }, [ops, operationDetails]);

  const diagnostics = useMemo(() => seasonalLlmDiagnostics(ops), [ops]);
  const latestOp = ops.length > 0 ? ops[ops.length - 1] : null;

  async function handleCreateAnalysis(e: React.FormEvent) {
    e.preventDefault();
    setCreateError("");
    if (!newRegionId) {
      setCreateError("Select a region explicitly before creating an analysis.");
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
      const created = await createSeasonalRun({
        region_id: newRegionId,
        report_date: newReportDate,
        notes: newNotes,
        request_id: randomRequestId("create"),
      });
      setRun(created);
      setActiveTab("input");
      onNavigate(`/seasonal-outlook/runs/${created.id}`);
      void refreshHistory();
    } catch (err: unknown) {
      setCreateError(err instanceof Error ? err.message : String(err));
    } finally {
      setCreating(false);
    }
  }

  async function triggerAction(
    action: "extract" | "feedback" | "confirm" | "retry",
    extraBody: Record<string, unknown> = {},
  ) {
    if (!run) return;
    setActionBusy(true);
    setActionError("");
    setActionMessage("");
    try {
      const updated = await runSeasonalAction(run.id, action, {
        request_id: randomRequestId(action),
        expected_revision: run.revision,
        ...extraBody,
      });
      setRun(updated);
      if (action === "feedback") setFeedbackComments("");
      if (action === "confirm") setConfirmChecked(false);
      setActionMessage(`Phase '${action}' queued.`);
      void refreshHistory();
    } catch (err: unknown) {
      setActionError(err instanceof Error ? err.message : String(err));
    } finally {
      setActionBusy(false);
    }
  }

  async function handleDownloadArtifact(
    artifactName: string,
    isInputPackage = false,
  ) {
    if (!run) return;
    setActionError("");
    try {
      const link = isInputPackage
        ? await getSeasonalInputPackageLink(run.id)
        : await getSeasonalDownloadLink(run.id, artifactName);
      const href = resolveDownloadHref(link.url);
      const anchor = document.createElement("a");
      anchor.href = href;
      anchor.download = artifactName;
      anchor.target = "_blank";
      anchor.rel = "noopener noreferrer";
      anchor.click();
    } catch (err: unknown) {
      setActionError(err instanceof Error ? err.message : String(err));
    }
  }

  const currentMapEvidence =
    selectedEvidence?.maps[selectedMapIdx] ?? selectedEvidence?.maps[0] ?? null;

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
            : "History and saved downloads remain accessible when storage is configured."}
        </div>
      )}

      {!runIdFromPath && (
        <div className="form-grid">
          <section className="panel stack" aria-label="New seasonal analysis">
            <h2>Prepare new Seasonal Outlook</h2>
            <form
              className="stack"
              onSubmit={(e) => void handleCreateAnalysis(e)}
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
                  Analyst availability &amp; scoping notes (optional)
                </label>
                <textarea
                  id="seasonal-notes"
                  value={newNotes}
                  maxLength={10000}
                  placeholder="Optional framing notes or known product availability gaps…"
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
                  {creating ? "Creating package…" : "Create analysis package"}
                </button>
              </div>
            </form>
          </section>

          <section className="panel stack" aria-label="Shared seasonal history">
            <div className="panel-heading">
              <h2>Shared analysis history</h2>
              <button
                type="button"
                disabled={historyLoading}
                onClick={() => void refreshHistory()}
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
                  <option value="preparing">preparing</option>
                  <option value="queued">queued</option>
                  <option value="running">running</option>
                  <option value="awaiting_review">awaiting_review</option>
                  <option value="completed">completed</option>
                  <option value="failed">failed</option>
                  <option value="interrupted">interrupted</option>
                </select>
              </div>
            </div>

            {historyError && <p className="field-hint">{historyError}</p>}

            {historyRows.length === 0 ? (
              <p>No saved seasonal analyses match the current filters.</p>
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
                    {historyRows.map((row) => (
                      <tr key={row.id}>
                        <td>{row.region || row.region_id}</td>
                        <td>{row.report_date}</td>
                        <td>
                          <span className={statusBadgeClass(row.status)}>
                            {row.status}
                          </span>
                        </td>
                        <td>
                          <a
                            href={`/seasonal-outlook/runs/${row.id}`}
                            className="button-link"
                            onClick={(e) => {
                              e.preventDefault();
                              onNavigate(`/seasonal-outlook/runs/${row.id}`);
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

            {hasMoreHistory && historyRows.length > 0 && (
              <div className="actions">
                <button
                  type="button"
                  disabled={historyLoading}
                  onClick={() =>
                    void refreshHistory(
                      historyRows[historyRows.length - 1].created_at,
                    )
                  }
                >
                  Load older analyses
                </button>
              </div>
            )}
          </section>
        </div>
      )}

      {runIdFromPath && (
        <div className="actions">
          <a
            href="/seasonal-outlook"
            className="button-link"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/seasonal-outlook");
            }}
          >
            ← Back to New Analysis &amp; Shared History
          </a>
          {run && (
            <button type="button" onClick={() => void loadRun(run.id, true)}>
              Refresh analysis
            </button>
          )}
        </div>
      )}

      {runGoneMessage && (
        <section className="panel warning-box" role="alert">
          <h3>Legacy Seasonal Outlook run</h3>
          <p>{runGoneMessage}</p>
        </section>
      )}

      {runError && <p role="alert">{runError}</p>}

      {run && (
        <>
          <section
            className="panel stack"
            aria-label="Seasonal analysis header"
          >
            <div className="panel-heading">
              <div>
                <h2>
                  {run.region} · {run.report_date}
                </h2>
                <small>
                  Run ID: <code>{run.id}</code> · Revision {run.revision}
                </small>
              </div>
              <span className={statusBadgeClass(run.status)}>{run.status}</span>
            </div>

            {(run.active ||
              run.status === "queued" ||
              run.status === "running") && (
              <div className="notice" role="status">
                <strong>Background phase in progress:</strong>{" "}
                {run.active && run.operations[run.active]
                  ? `${run.operations[run.active].phase} (${run.operations[run.active].status} · completed stages: ${run.operations[run.active].completed.join(", ") || "starting"})`
                  : run.status}{" "}
                — polling automatically every 5 seconds.
              </div>
            )}

            {actionMessage && (
              <p role="status" className="notice">
                {actionMessage}
              </p>
            )}
            {actionError && <p role="alert">{actionError}</p>}

            <div
              className="tab-bar"
              role="tablist"
              aria-label="Seasonal workflow stages"
            >
              <button
                type="button"
                role="tab"
                aria-selected={activeTab === "input"}
                onClick={() => setActiveTab("input")}
              >
                1. Input package ({run.maps.length} maps)
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={activeTab === "evidence"}
                onClick={() => setActiveTab("evidence")}
              >
                2. Evidence and analyst review ({run.versions.length} versions)
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={activeTab === "report"}
                onClick={() => setActiveTab("report")}
              >
                3. Report and downloads
              </button>
            </div>
          </section>

          {activeTab === "input" && (
            <div className="stack">
              {run.status === "preparing" && (
                <MapUploadPanel
                  run={run}
                  limits={info?.limits}
                  expectedChecklist={activeChecklist}
                  onRunUpdated={(updated) => setRun(updated)}
                  onPendingCountChange={setPendingMapCount}
                />
              )}

              <section
                className="panel stack"
                aria-label="Input package details"
              >
                <div className="panel-heading">
                  <h3>Saved package maps &amp; calendar</h3>
                  {run.input_artifact && (
                    <button
                      type="button"
                      onClick={() =>
                        void handleDownloadArtifact("input-package.zip", true)
                      }
                    >
                      Download input-package.zip
                    </button>
                  )}
                </div>

                {run.notes && (
                  <p>
                    <strong>Analyst notes:</strong> {run.notes}
                  </p>
                )}

                {inputManifest?.limitations &&
                  inputManifest.limitations.length > 0 && (
                    <div className="warning-box">
                      <strong>Package checklist &amp; scope notes:</strong>
                      <ul>
                        {inputManifest.limitations.map((lim, i) => (
                          <li key={i}>{lim}</li>
                        ))}
                      </ul>
                    </div>
                  )}

                {run.maps.length === 0 ? (
                  <p>
                    No forecast maps saved yet. Upload at least one map above.
                  </p>
                ) : (
                  <div className="data-table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Figure</th>
                          <th>Filename</th>
                          <th>Product</th>
                          <th>Declared issue date</th>
                          <th>Note</th>
                        </tr>
                      </thead>
                      <tbody>
                        {run.maps.map((m, idx) => (
                          <tr key={`${m.object.sha256}-${idx}`}>
                            <td>Figure {idx + 1}</td>
                            <td>{m.name}</td>
                            <td>{PRODUCTS[m.product] || m.product}</td>
                            <td>{m.issue_date || "—"}</td>
                            <td>{m.note || "—"}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}

                {run.status === "preparing" && (
                  <div className="actions">
                    <button
                      type="button"
                      className="primary"
                      disabled={
                        actionBusy ||
                        run.maps.length === 0 ||
                        pendingMapCount > 0 ||
                        Boolean(run.active)
                      }
                      onClick={() => void triggerAction("extract")}
                    >
                      {actionBusy
                        ? "Starting extraction…"
                        : "Start evidence extraction"}
                    </button>
                    {pendingMapCount > 0 && (
                      <span className="field-hint">
                        Save or clear your {pendingMapCount} pending map(s)
                        before starting extraction.
                      </span>
                    )}
                  </div>
                )}
              </section>
            </div>
          )}

          {activeTab === "evidence" && (
            <div className="stack">
              {run.versions.length === 0 ? (
                <section className="panel">
                  <p>
                    No extracted evidence versions are available yet. Start
                    extraction from the Input package tab and wait for the
                    extraction phase to complete.
                  </p>
                </section>
              ) : (
                <>
                  <section
                    className="panel stack"
                    aria-label="Evidence version controls"
                  >
                    <div className="form-grid">
                      <div className="field">
                        <label htmlFor="seasonal-version-select">
                          Inspecting evidence version
                        </label>
                        <select
                          id="seasonal-version-select"
                          value={selectedVersionId}
                          onChange={(e) => setSelectedVersionId(e.target.value)}
                        >
                          {run.versions.map((v, idx) => (
                            <option key={v.id} value={v.id}>
                              v{idx + 1} · {v.stage} ({v.id.slice(0, 12)})
                              {v.id === run.current_evidence ? " — latest" : ""}
                            </option>
                          ))}
                        </select>
                      </div>

                      {run.versions.length > 1 && (
                        <div className="field">
                          <label htmlFor="seasonal-compare-select">
                            Compare mechanically against
                          </label>
                          <select
                            id="seasonal-compare-select"
                            value={compareVersionId}
                            onChange={(e) =>
                              setCompareVersionId(e.target.value)
                            }
                          >
                            <option value="">— No comparison —</option>
                            {run.versions
                              .filter((v) => v.id !== selectedVersionId)
                              .map((v, idx) => (
                                <option key={v.id} value={v.id}>
                                  v{idx + 1} · {v.stage} ({v.id.slice(0, 12)})
                                </option>
                              ))}
                          </select>
                        </div>
                      )}

                      {selectedEvidence && selectedEvidence.maps.length > 0 && (
                        <div className="field">
                          <label htmlFor="seasonal-figure-select">
                            Map figure
                          </label>
                          <select
                            id="seasonal-figure-select"
                            value={selectedMapIdx}
                            onChange={(e) =>
                              setSelectedMapIdx(Number(e.target.value))
                            }
                          >
                            {selectedEvidence.maps.map((m, idx) => (
                              <option key={m.figure_id} value={idx}>
                                Figure {idx + 1}:{" "}
                                {run.maps[idx]?.name || m.figure_id}
                              </option>
                            ))}
                          </select>
                        </div>
                      )}
                    </div>

                    {versionChanges && (
                      <details open={versionChanges.length > 0}>
                        <summary>
                          <strong>
                            Mechanical version diff ({versionChanges.length}{" "}
                            change{versionChanges.length === 1 ? "" : "s"})
                          </strong>
                        </summary>
                        {versionChanges.length === 0 ? (
                          <p>No differences between the selected versions.</p>
                        ) : (
                          <div className="data-table-wrap">
                            <table className="data-table">
                              <thead>
                                <tr>
                                  <th>Figure</th>
                                  <th>Target</th>
                                  <th>Field / Signal</th>
                                  <th>Before</th>
                                  <th>After</th>
                                </tr>
                              </thead>
                              <tbody>
                                {versionChanges.map((ch, i) => (
                                  <tr key={i}>
                                    <td>{ch.figure_id}</td>
                                    <td>{ch.target}</td>
                                    <td>
                                      {ch.target === "metadata"
                                        ? ch.field
                                        : `${ch.evidence_id} (${ch.action})`}
                                    </td>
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
                  </section>

                  {evidenceLoading && (
                    <p role="status">Loading structured evidence…</p>
                  )}

                  {currentMapEvidence && (
                    <section
                      className="panel split-inspector"
                      aria-label="Side-by-side map and evidence inspector"
                    >
                      <div className="stack">
                        <h3>
                          Figure {selectedMapIdx + 1}:{" "}
                          {run.maps[selectedMapIdx]?.name ||
                            currentMapEvidence.figure_id}
                        </h3>
                        <div className="map-frame">
                          <img
                            src={seasonalMapImageUrl(run.id, selectedMapIdx)}
                            alt={
                              currentMapEvidence.title_as_read ||
                              `Forecast map ${selectedMapIdx + 1}`
                            }
                          />
                        </div>
                        <div className="signal-card stack">
                          <h4>Extracted map metadata</h4>
                          <p>
                            <strong>Title as read:</strong>{" "}
                            {currentMapEvidence.title_as_read}
                          </p>
                          <p>
                            <strong>Product / Variable / Metric:</strong>{" "}
                            {currentMapEvidence.product_kind} ·{" "}
                            {currentMapEvidence.variable} ·{" "}
                            {currentMapEvidence.metric} (
                            {currentMapEvidence.units})
                          </p>
                          <p>
                            <strong>Valid period:</strong>{" "}
                            {currentMapEvidence.period_as_read} (
                            {currentMapEvidence.valid_start} to{" "}
                            {currentMapEvidence.valid_end}) · Issue:{" "}
                            {currentMapEvidence.issue_date}
                          </p>
                          <p>
                            <strong>Baseline &amp; Coverage:</strong>{" "}
                            {currentMapEvidence.reference_baseline} ·{" "}
                            {currentMapEvidence.geographic_coverage}
                          </p>
                          <p>
                            <strong>Legend &amp; Readability:</strong>{" "}
                            {currentMapEvidence.legend_as_read} (Readability:{" "}
                            {currentMapEvidence.readability})
                          </p>
                          {currentMapEvidence.limitations.length > 0 && (
                            <div className="warning-box">
                              <strong>Map limitations:</strong>
                              <ul>
                                {currentMapEvidence.limitations.map((l, i) => (
                                  <li key={i}>{l}</li>
                                ))}
                              </ul>
                            </div>
                          )}
                        </div>
                      </div>

                      <div className="stack">
                        <h3>
                          Extracted signals ({currentMapEvidence.signals.length}
                          )
                        </h3>
                        <div className="signal-scroll">
                          {currentMapEvidence.signals.length === 0 ? (
                            <p>
                              No regional signals extracted for this figure.
                            </p>
                          ) : (
                            currentMapEvidence.signals.map((sig) => (
                              <div
                                key={sig.evidence_id}
                                className="signal-card"
                              >
                                <div className="panel-heading">
                                  <strong>
                                    <code>{sig.evidence_id}</code> ·{" "}
                                    {sig.geography}
                                  </strong>
                                  <span className="badge badge-muted">
                                    {sig.confidence}
                                  </span>
                                </div>
                                <p>
                                  <strong>Signal:</strong> {sig.signal} —{" "}
                                  {sig.magnitude_as_read} (Legend:{" "}
                                  {sig.legend_class})
                                </p>
                                <p className="field-hint">
                                  Location in figure: {sig.location_in_figure}
                                </p>
                                {sig.limitations.length > 0 && (
                                  <ul>
                                    {sig.limitations.map((l, idx) => (
                                      <li key={idx}>{l}</li>
                                    ))}
                                  </ul>
                                )}
                              </div>
                            ))
                          )}
                        </div>
                      </div>
                    </section>
                  )}

                  {selectedVersionId === run.current_evidence &&
                    !run.active && (
                      <section
                        className="panel stack"
                        aria-label="Analyst review actions"
                      >
                        <h3>Analyst review decision</h3>
                        {(run.status === "awaiting_review" ||
                          run.status === "completed") && (
                          <div className="stack">
                            <div className="field">
                              <label htmlFor="seasonal-feedback-text">
                                Request evidence revision (analyst comments)
                              </label>
                              <textarea
                                id="seasonal-feedback-text"
                                value={feedbackComments}
                                maxLength={20000}
                                placeholder="Describe misread legend classes, missing sub-regions, or date corrections…"
                                onChange={(e) =>
                                  setFeedbackComments(e.target.value)
                                }
                              />
                            </div>
                            <div className="actions">
                              <button
                                type="button"
                                disabled={
                                  actionBusy || !feedbackComments.trim()
                                }
                                onClick={() =>
                                  void triggerAction("feedback", {
                                    version_id: run.current_evidence,
                                    comments: feedbackComments,
                                  })
                                }
                              >
                                Revise evidence
                              </button>
                            </div>
                          </div>
                        )}

                        {run.status === "awaiting_review" && (
                          <div
                            className="stack"
                            style={{
                              borderTop: "1px solid #d3deda",
                              paddingTop: 14,
                            }}
                          >
                            <label className="checkbox-inline">
                              <input
                                type="checkbox"
                                checked={confirmChecked}
                                onChange={(e) =>
                                  setConfirmChecked(e.target.checked)
                                }
                              />
                              I confirm that evidence version{" "}
                              <code>{run.current_evidence.slice(0, 12)}</code>{" "}
                              is verified for report drafting.
                            </label>
                            <div className="actions">
                              <button
                                type="button"
                                className="primary"
                                disabled={actionBusy || !confirmChecked}
                                onClick={() =>
                                  void triggerAction("confirm", {
                                    version_id: run.current_evidence,
                                    confirmed: true,
                                  })
                                }
                              >
                                Confirm evidence and draft report
                              </button>
                            </div>
                          </div>
                        )}
                      </section>
                    )}
                </>
              )}
            </div>
          )}

          {activeTab === "report" && (
            <div className="stack">
              <section
                className="panel delivery-card stack"
                aria-label="Seasonal exports"
              >
                <h3>Seasonal Outlook deliverables</h3>
                {run.confirmation ? (
                  <p>
                    Confirmed evidence version:{" "}
                    <code>{run.confirmation.version_id}</code> (SHA-256{" "}
                    <code>
                      {run.confirmation.evidence_sha256.slice(0, 16)}…
                    </code>
                    )
                  </p>
                ) : (
                  <p>
                    Confirm the latest extracted evidence version in Tab 2 to
                    generate the Seasonal Outlook report and exports.
                  </p>
                )}

                {Object.keys(run.artifacts ?? {}).length > 0 && (
                  <div className="actions">
                    {run.artifacts["report.docx"] && (
                      <button
                        type="button"
                        className="primary"
                        onClick={() =>
                          void handleDownloadArtifact("report.docx")
                        }
                      >
                        Download report (.docx)
                      </button>
                    )}
                    {run.artifacts["report-with-maps.docx"] && (
                      <button
                        type="button"
                        onClick={() =>
                          void handleDownloadArtifact("report-with-maps.docx")
                        }
                      >
                        Download report with maps (.docx)
                      </button>
                    )}
                    {run.artifacts["artifacts.zip"] && (
                      <button
                        type="button"
                        onClick={() =>
                          void handleDownloadArtifact("artifacts.zip")
                        }
                      >
                        Download audit package (.zip)
                      </button>
                    )}
                    {run.input_artifact && (
                      <button
                        type="button"
                        onClick={() =>
                          void handleDownloadArtifact("input-package.zip", true)
                        }
                      >
                        Download input-package.zip
                      </button>
                    )}
                  </div>
                )}
              </section>

              {latestReportDetail?.output?.report && (
                <section
                  className="panel stack"
                  aria-label="Seasonal report preview"
                >
                  <h3>{latestReportDetail.output.report.headline}</h3>
                  {latestReportDetail.output.report.paragraphs.map((p) => (
                    <div key={p.block_id} className="signal-card">
                      <p>{p.text}</p>
                      <small>
                        Block <code>{p.block_id}</code> · Evidence IDs:{" "}
                        <code>{p.evidence_ids.join(", ")}</code>
                      </small>
                    </div>
                  ))}
                  {latestReportDetail.output.report.limitations.length > 0 && (
                    <div className="warning-box">
                      <strong>Limitations:</strong>
                      <ul>
                        {latestReportDetail.output.report.limitations.map(
                          (lim, idx) => (
                            <li key={idx}>{lim}</li>
                          ),
                        )}
                      </ul>
                    </div>
                  )}
                </section>
              )}
            </div>
          )}

          <details className="panel">
            <summary>
              <strong>
                Operations, review decisions &amp; LLM diagnostics ({ops.length}{" "}
                operation{ops.length === 1 ? "" : "s"})
              </strong>
            </summary>
            <div className="stack" style={{ marginTop: 14 }}>
              {latestOp &&
                (latestOp.status === "failed" ||
                  latestOp.status === "interrupted") &&
                !run.active && (
                  <div className="warning-box stack">
                    <div>
                      <strong>
                        Latest phase ({latestOp.phase}) {latestOp.status}:
                      </strong>{" "}
                      {latestOp.error || "Retry available."}
                    </div>
                    <div className="actions">
                      <label htmlFor="seasonal-retry-timeout">
                        Per-call timeout:
                      </label>
                      <select
                        id="seasonal-retry-timeout"
                        value={retryTimeout}
                        onChange={(e) =>
                          setRetryTimeout(
                            Number(e.target.value) as 600 | 1200 | 1800,
                          )
                        }
                      >
                        <option value={600}>600 seconds (default)</option>
                        <option value={1200}>1200 seconds</option>
                        <option value={1800}>1800 seconds</option>
                      </select>
                      <button
                        type="button"
                        className="primary"
                        disabled={actionBusy}
                        onClick={() =>
                          void triggerAction("retry", {
                            operation_id: latestOp.id,
                            timeout: retryTimeout,
                          })
                        }
                      >
                        Retry {latestOp.phase} phase
                      </button>
                    </div>
                  </div>
                )}

              {ops.length > 0 && (
                <div className="data-table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Operation</th>
                        <th>Phase</th>
                        <th>Status</th>
                        <th>Completed stages</th>
                        <th>Timeout</th>
                        <th>Inspect</th>
                      </tr>
                    </thead>
                    <tbody>
                      {ops.map((op) => (
                        <tr key={op.id}>
                          <td>
                            <code>{op.id.slice(0, 10)}</code>
                          </td>
                          <td>{op.phase}</td>
                          <td>
                            <span className={statusBadgeClass(op.status)}>
                              {op.status}
                            </span>
                          </td>
                          <td>
                            {op.completed.join(", ") || "—"} /{" "}
                            {op.stages.join(", ")}
                          </td>
                          <td>{op.timeout}s</td>
                          <td>
                            {op.output && !operationDetails[op.id] ? (
                              <button
                                type="button"
                                onClick={() =>
                                  void getSeasonalOperationDetail(
                                    run.id,
                                    op.id,
                                  ).then((d) =>
                                    setOperationDetails((prev) => ({
                                      ...prev,
                                      [op.id]: d,
                                    })),
                                  )
                                }
                              >
                                Load decisions
                              </button>
                            ) : operationDetails[op.id] ? (
                              <span>Loaded</span>
                            ) : (
                              <span>—</span>
                            )}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              {Object.values(operationDetails).map((detail) => {
                const out = detail.output;
                if (!out) return null;
                const hasResolutions =
                  Boolean(out.issue_resolutions) ||
                  Boolean(out.feedback_resolutions) ||
                  Boolean(out.review) ||
                  Boolean(out.draft_review);
                if (!hasResolutions) return null;
                return (
                  <details key={detail.operation.id} className="signal-card">
                    <summary>
                      Review &amp; resolution audit · {detail.operation.phase} (
                      <code>{detail.operation.id.slice(0, 10)}</code>)
                    </summary>
                    <pre style={{ overflowX: "auto", fontSize: 12 }}>
                      {JSON.stringify(
                        {
                          analyst_comments: out.analyst_comments,
                          review: out.review,
                          issue_resolutions: out.issue_resolutions,
                          feedback_resolutions: out.feedback_resolutions,
                          draft_review: out.draft_review,
                        },
                        null,
                        2,
                      )}
                    </pre>
                  </details>
                );
              })}

              <LlmDiagnosticsPanel
                diagnostics={diagnostics}
                live={Boolean(run.active)}
              />
            </div>
          </details>
        </>
      )}
    </div>
  );
}
