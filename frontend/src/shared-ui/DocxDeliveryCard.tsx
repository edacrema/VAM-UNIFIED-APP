import { useEffect, useState, type ReactNode } from "react";

export interface DeliveryLabels {
  ready?: string;
  readyCaption?: string;
  preparing?: string;
  download?: string;
  view?: string;
  hide?: string;
  technical?: string;
  exportError?: string;
  retry?: string;
}

const DEFAULT_LABELS: Required<DeliveryLabels> = {
  ready: "Report ready",
  readyCaption:
    "Your report has been generated. Download the Word file or preview it on this page.",
  preparing: "Preparing your download…",
  download: "Download report (.docx)",
  view: "View report on this page",
  hide: "Hide report preview",
  technical: "Technical details",
  exportError:
    "The Word file could not be prepared. You can still preview the report below.",
  retry: "Retry preparing download",
};

export default function DocxDeliveryCard({
  runId,
  fileName,
  fetchDocx,
  labels,
  renderPreview,
  renderTechnicalDetails,
}: {
  runId: string;
  fileName: string;
  fetchDocx: () => Promise<Blob>;
  labels?: DeliveryLabels;
  renderPreview: () => ReactNode;
  renderTechnicalDetails?: () => ReactNode;
}) {
  const text = { ...DEFAULT_LABELS, ...(labels ?? {}) };
  const [docxBlob, setDocxBlob] = useState<Blob | null>(null);
  const [loading, setLoading] = useState(true);
  const [exportError, setExportError] = useState<string | null>(null);
  const [previewOpen, setPreviewOpen] = useState(false);
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setExportError(null);
    setDocxBlob(null);
    setPreviewOpen(false);
    fetchDocx()
      .then((blob) => {
        if (alive) {
          setDocxBlob(blob);
          setLoading(false);
        }
      })
      .catch((err: unknown) => {
        if (alive) {
          setExportError(String(err));
          setLoading(false);
        }
      });
    return () => {
      alive = false;
    };
  }, [runId, attempt]);

  function triggerDownload() {
    if (!docxBlob) return;
    const url = URL.createObjectURL(docxBlob);
    const a = document.createElement("a");
    a.href = url;
    a.download = fileName;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  return (
    <div className="stack">
      <section className="panel delivery-card" aria-label="Report delivery">
        <h3>{text.ready}</h3>
        <p>{text.readyCaption}</p>
        {loading && <p role="status">{text.preparing}</p>}
        {!loading && docxBlob && (
          <div className="actions">
            <button className="primary" onClick={triggerDownload}>
              {text.download}
            </button>
            <button onClick={() => setPreviewOpen((open) => !open)}>
              {previewOpen ? text.hide : text.view}
            </button>
          </div>
        )}
        {!loading && !docxBlob && (
          <>
            <p role="alert">
              {text.exportError} {exportError ? `(${exportError})` : ""}
            </p>
            <div className="actions">
              <button
                className="primary"
                onClick={() => setAttempt((n) => n + 1)}
              >
                {text.retry}
              </button>
              <button onClick={() => setPreviewOpen((open) => !open)}>
                {previewOpen ? text.hide : text.view}
              </button>
            </div>
          </>
        )}
      </section>
      {previewOpen && (
        <section className="panel" aria-label="Report preview">
          {renderPreview()}
        </section>
      )}
      {renderTechnicalDetails && (
        <details className="panel">
          <summary>
            <strong>{text.technical}</strong>
          </summary>
          <div style={{ marginTop: 14 }}>{renderTechnicalDetails()}</div>
        </details>
      )}
    </div>
  );
}
