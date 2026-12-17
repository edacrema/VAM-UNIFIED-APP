import { useRef, useState } from "react";
import {
  deleteSeasonalMap,
  seasonalArtifactUrl,
  uploadSeasonalMap,
} from "./api";
import {
  DEFAULT_LIMITS,
  PRODUCTS,
  sha256Hex,
  suggestedProduct,
  validatePendingMaps,
} from "./seasonalHelpers";
import type {
  AnalyticalPreparation,
  PendingMapItem,
  SeasonalLimits,
  StagedMap,
} from "./types";

async function probeDimensions(file: File): Promise<{
  width: number | null;
  height: number | null;
  error: string | null;
}> {
  if (typeof createImageBitmap === "function") {
    try {
      const bitmap = await createImageBitmap(file);
      const dims = { width: bitmap.width, height: bitmap.height, error: null };
      bitmap.close();
      return dims;
    } catch {
      return {
        width: null,
        height: null,
        error: "Image could not be decoded safely.",
      };
    }
  }
  return { width: null, height: null, error: null };
}

export default function MapUploadPanel({
  sessionId,
  reportDate,
  stagedMaps,
  limits,
  expectedChecklist,
  onPreparationUpdated,
  onPendingCountChange,
}: {
  sessionId: string;
  reportDate: string;
  stagedMaps: StagedMap[];
  limits?: SeasonalLimits;
  expectedChecklist: string[];
  onPreparationUpdated: (
    updated: AnalyticalPreparation,
  ) => Promise<void> | void;
  onPendingCountChange: (count: number) => void;
}) {
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const [pending, setPending] = useState<PendingMapItem[]>([]);
  const [busy, setBusy] = useState(false);
  const [uploadProgress, setUploadProgress] = useState("");
  const [errorMsg, setErrorMsg] = useState("");

  const activeLimits = limits ?? DEFAULT_LIMITS;
  const validation = validatePendingMaps(
    pending,
    stagedMaps,
    reportDate,
    activeLimits,
  );

  function syncPending(
    next: PendingMapItem[],
    currentSaved: StagedMap[] = stagedMaps,
  ) {
    setPending(next);
    const unsaved = next.filter(
      (item) => !currentSaved.some((m) => m.sha256 === item.sha256),
    );
    onPendingCountChange(unsaved.length);
  }

  async function handleSelectFiles(fileList: FileList | null) {
    if (!fileList || fileList.length === 0) return;
    setErrorMsg("");
    const additions: PendingMapItem[] = [];
    for (const file of Array.from(fileList)) {
      const bytes = await file.arrayBuffer();
      const sha256 = await sha256Hex(bytes);
      const dims = await probeDimensions(file);
      additions.push({
        localId: `${sha256.slice(0, 16)}_${file.name}`,
        file,
        sha256,
        width: dims.width,
        height: dims.height,
        decodeError: dims.error,
        product: suggestedProduct(file.name),
        issueDate: "",
        note: "",
      });
    }
    const merged = [...pending, ...additions];
    syncPending(merged);
    if (fileInputRef.current) {
      fileInputRef.current.value = "";
    }
  }

  function updateItem(localId: string, patch: Partial<PendingMapItem>) {
    syncPending(
      pending.map((item) =>
        item.localId === localId ? { ...item, ...patch } : item,
      ),
    );
  }

  function removeItem(localId: string) {
    syncPending(pending.filter((item) => item.localId !== localId));
  }

  async function handleDeleteSavedMap(figureId: string) {
    setErrorMsg("");
    setBusy(true);
    try {
      const updated = await deleteSeasonalMap(sessionId, figureId);
      await onPreparationUpdated(updated);
      syncPending(pending, updated.staged_maps);
    } catch (err: unknown) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  async function handleSaveMaps() {
    setErrorMsg("");
    if (validation.errors.length > 0) {
      setErrorMsg(validation.errors.join(" "));
      return;
    }
    if (validation.readyToUpload.length === 0) {
      syncPending([]);
      return;
    }

    setBusy(true);
    let latestMaps = stagedMaps;
    let latestPrep: AnalyticalPreparation | null = null;
    try {
      for (let i = 0; i < validation.readyToUpload.length; i += 1) {
        const item = validation.readyToUpload[i];
        setUploadProgress(
          `Uploading map ${i + 1} of ${validation.readyToUpload.length}: ${item.file.name}…`,
        );
        const updatedPrep = await uploadSeasonalMap(sessionId, {
          file: item.file,
          product: item.product,
          issue_date: item.issueDate || undefined,
          note: item.note,
        });
        latestPrep = updatedPrep;
        latestMaps = updatedPrep.staged_maps;
      }
      setUploadProgress("");
      setPending([]);
      onPendingCountChange(0);
    } catch (err: unknown) {
      setUploadProgress("");
      const savedHashes = new Set(latestMaps.map((m) => m.sha256));
      const remaining = pending.filter((p) => !savedHashes.has(p.sha256));
      setPending(remaining);
      onPendingCountChange(remaining.length);
      setErrorMsg(
        err instanceof Error
          ? `${err.message} Remaining unsaved maps were kept in your selection so you can retry.`
          : String(err),
      );
    } finally {
      if (latestPrep) {
        try {
          await onPreparationUpdated(latestPrep);
        } catch (syncErr: unknown) {
          setErrorMsg((prev) =>
            prev
              ? prev
              : syncErr instanceof Error
                ? syncErr.message
                : String(syncErr),
          );
        }
      }
      setBusy(false);
    }
  }

  const coveredProducts = new Set([
    ...stagedMaps.map((m) => m.product),
    ...validation.readyToUpload.map((m) => m.product),
  ]);

  return (
    <section className="panel stack" aria-label="Forecast map upload">
      <div className="panel-heading">
        <h3>Upload forecast maps</h3>
        <span className="badge badge-muted">
          {stagedMaps.length} / {activeLimits.maps} saved
        </span>
      </div>
      <p className="field-hint">
        Select 1–{activeLimits.maps} static PNG, JPEG, or WebP forecast maps (up
        to {Math.round(activeLimits.file_bytes / 1_000_000)} MB each,{" "}
        {Math.round(activeLimits.total_bytes / 1_000_000)} MB combined). Save
        all selected maps before starting extraction.
      </p>

      {expectedChecklist.length > 0 && (
        <div>
          <strong>Expected seasonal checklist for cutoff month:</strong>
          <div className="chip-selector" style={{ marginTop: 8 }}>
            {expectedChecklist.map((prodKey) => {
              const present = coveredProducts.has(prodKey);
              return (
                <span
                  key={prodKey}
                  className={`chip-option${present ? " selected" : ""}`}
                >
                  {present ? "✓ " : "○ "}
                  {PRODUCTS[prodKey] || prodKey}
                </span>
              );
            })}
          </div>
        </div>
      )}

      <div className="field">
        <label htmlFor="seasonal-map-files">Add map images</label>
        <input
          ref={fileInputRef}
          id="seasonal-map-files"
          type="file"
          multiple
          accept=".png,.jpg,.jpeg,.webp,image/png,image/jpeg,image/webp"
          disabled={busy}
          onChange={(e) => void handleSelectFiles(e.target.files)}
        />
      </div>

      {pending.length > 0 && (
        <div className="stack">
          <h4>Pending maps to save ({validation.readyToUpload.length})</h4>
          {validation.skippedAlreadySaved.length > 0 && (
            <p className="notice">
              {validation.skippedAlreadySaved.length} file(s) already saved in
              this session will be skipped automatically.
            </p>
          )}
          {pending.map((item) => {
            const alreadySaved = stagedMaps.some(
              (m) => m.sha256 === item.sha256,
            );
            return (
              <div key={item.localId} className="signal-card stack">
                <div className="panel-heading">
                  <div>
                    <strong>{item.file.name}</strong>{" "}
                    <small>
                      ({(item.file.size / 1024).toFixed(1)} KB
                      {item.width && item.height
                        ? ` · ${item.width}×${item.height}px`
                        : ""}
                      )
                    </small>
                    {alreadySaved && (
                      <span
                        className="badge badge-ready"
                        style={{ marginLeft: 8 }}
                      >
                        Already saved
                      </span>
                    )}
                  </div>
                  <button
                    type="button"
                    disabled={busy}
                    onClick={() => removeItem(item.localId)}
                  >
                    Remove
                  </button>
                </div>

                {!alreadySaved && (
                  <details>
                    <summary>
                      Optional metadata (
                      {PRODUCTS[item.product] || item.product}
                      {item.issueDate ? ` · issued ${item.issueDate}` : ""})
                    </summary>
                    <div className="form-grid" style={{ marginTop: 10 }}>
                      <div className="field">
                        <label htmlFor={`prod-${item.localId}`}>
                          Product category
                        </label>
                        <select
                          id={`prod-${item.localId}`}
                          value={item.product}
                          disabled={busy}
                          onChange={(e) =>
                            updateItem(item.localId, {
                              product: e.target.value,
                            })
                          }
                        >
                          {Object.entries(PRODUCTS).map(([k, label]) => (
                            <option key={k} value={k}>
                              {label}
                            </option>
                          ))}
                        </select>
                      </div>
                      <div className="field">
                        <label htmlFor={`issue-${item.localId}`}>
                          Declared issue date (optional)
                        </label>
                        <input
                          id={`issue-${item.localId}`}
                          type="date"
                          max={reportDate}
                          value={item.issueDate}
                          disabled={busy}
                          onChange={(e) =>
                            updateItem(item.localId, {
                              issueDate: e.target.value,
                            })
                          }
                        />
                      </div>
                      <div className="field">
                        <label htmlFor={`note-${item.localId}`}>
                          Analyst note (optional)
                        </label>
                        <textarea
                          id={`note-${item.localId}`}
                          rows={2}
                          maxLength={10000}
                          value={item.note}
                          disabled={busy}
                          placeholder="Context or caveat for this figure"
                          onChange={(e) =>
                            updateItem(item.localId, { note: e.target.value })
                          }
                        />
                      </div>
                    </div>
                  </details>
                )}
              </div>
            );
          })}

          {validation.errors.length > 0 && (
            <div role="alert" className="warning-box">
              {validation.errors.map((err, idx) => (
                <div key={idx}>{err}</div>
              ))}
            </div>
          )}

          {uploadProgress && <p role="status">{uploadProgress}</p>}

          <div className="actions">
            <button
              type="button"
              className="primary"
              disabled={busy || validation.errors.length > 0}
              onClick={() => void handleSaveMaps()}
            >
              {busy
                ? "Saving maps…"
                : `Save ${validation.readyToUpload.length} map(s) to package`}
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => syncPending([])}
            >
              Clear selection
            </button>
          </div>
        </div>
      )}

      {stagedMaps.length > 0 && (
        <div className="stack">
          <h4>Staged forecast maps ({stagedMaps.length})</h4>
          {stagedMaps.map((m) => (
            <div key={m.figure_id} className="signal-card stack">
              <div className="panel-heading">
                <div>
                  <strong>
                    #{m.map_index} · {m.filename}
                  </strong>{" "}
                  <small>
                    ({(m.byte_length / 1024).toFixed(1)} KB · {m.width}×
                    {m.height}px · {m.product_label}
                    {m.issue_date ? ` · issued ${m.issue_date}` : ""})
                  </small>
                </div>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void handleDeleteSavedMap(m.figure_id)}
                >
                  Remove saved map
                </button>
              </div>
              {m.note && <p className="field-hint">Note: {m.note}</p>}
              <details>
                <summary>Preview {m.filename}</summary>
                <img
                  alt={`${m.filename} (${m.product_label})`}
                  src={seasonalArtifactUrl(sessionId, m.image.artifact_id)}
                  style={{ maxWidth: "100%", maxHeight: 320, marginTop: 8 }}
                />
              </details>
            </div>
          ))}
        </div>
      )}

      {errorMsg && <p role="alert">{errorMsg}</p>}
    </section>
  );
}
