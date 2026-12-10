import { useEffect, useState } from "react";
import {
  command,
  mfiWorkspaceClient,
  read,
  requestId,
  upload,
  type Schema,
} from "../../api/workspace";
import HitlSessionView from "../../shared-hitl/HitlSessionView";
import { formatFileSize } from "./preparationProgress";

export default function Workspace({
  onDirtyChange,
}: {
  onDirtyChange?: (dirty: boolean) => void;
} = {}) {
  const initialId =
    /^\/(?:mfi\/)?sessions\/([0-9a-f-]+)$/.exec(location.pathname)?.[1] ?? null;
  const [id] = useState<string | null>(initialId);
  const [sessions, setSessions] = useState<Schema["ReportSession"][]>([]);
  const [preview, setPreview] = useState<Schema["ValidationPreview"] | null>(
    null,
  );
  const [title, setTitle] = useState("");
  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [validating, setValidating] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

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
      location.assign(`/sessions/${result.session_id}`);
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }

  if (!id) {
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
  }

  return (
    <HitlSessionView
      sessionId={id}
      client={mfiWorkspaceClient}
      startDraftPath="/drafting/continue"
      isFullReview={(session) => session.review_policy === "full"}
      supportsContinuePreparation
      supportsSliceContinue
      renderSessionMeta={(session) => (
        <p>
          {session?.assessment_period.start} – {session?.assessment_period.end}
        </p>
      )}
      onDirtyChange={onDirtyChange}
    />
  );
}
