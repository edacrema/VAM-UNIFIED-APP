import { vamApiBase } from "../api/config";

export interface LiveOutputArtifact {
  label?: string;
  file_name?: string;
  mime_type?: string;
  download_path?: string;
}

export interface LiveDocumentItem {
  doc_id?: string;
  title?: string;
  date?: string;
  source?: string;
  url?: string;
  excerpt?: string;
  download_json_path?: string;
  download_json_file_name?: string;
  download_text_path?: string;
  download_text_file_name?: string;
}

export interface LiveOutputSection {
  kind?: string;
  title?: string;
  status?: string;
  summary?: string;
  count?: number;
  updated_at?: string;
  columns?: string[];
  rows_preview?: unknown[][];
  download_artifacts?: LiveOutputArtifact[];
  documents?: LiveDocumentItem[];
}

export function orderedLiveOutputSections(
  liveOutputs: Record<string, LiveOutputSection> | undefined | null,
): Array<[string, LiveOutputSection]> {
  if (!liveOutputs || typeof liveOutputs !== "object") return [];
  const preferred = ["databridges", "seerist", "reliefweb"];
  const result: Array<[string, LiveOutputSection]> = [];
  for (const key of preferred) {
    const item = liveOutputs[key];
    if (item && typeof item === "object") result.push([key, item]);
  }
  for (const [key, item] of Object.entries(liveOutputs)) {
    if (!preferred.includes(key) && item && typeof item === "object") {
      result.push([key, item]);
    }
  }
  return result;
}

export default function LiveOutputsPanel({
  liveOutputs,
  enableDownloads = false,
}: {
  liveOutputs?: Record<string, LiveOutputSection> | null;
  enableDownloads?: boolean;
}) {
  const sections = orderedLiveOutputSections(liveOutputs);
  if (!sections.length) return null;

  return (
    <div className="stack" aria-label="Live retrieval outputs">
      <h4>Live retrieval outputs</h4>
      {sections.map(([sectionName, section]) => (
        <details key={sectionName} open={sectionName === "databridges"}>
          <summary>
            <strong>{section.title || sectionName.replaceAll("_", " ")}</strong>{" "}
            <small>
              ({section.status || "updated"} · count {section.count ?? 0})
            </small>
          </summary>
          {section.summary && (
            <p className={section.status === "failed" ? "warning-box" : ""}>
              {section.summary}
            </p>
          )}
          {section.kind === "table" && (
            <div>
              {Array.isArray(section.columns) &&
              Array.isArray(section.rows_preview) &&
              section.rows_preview.length > 0 ? (
                <div className="data-table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        {section.columns.map((col, idx) => (
                          <th key={idx}>{String(col)}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {section.rows_preview.map((row, rIdx) => (
                        <tr key={rIdx}>
                          {(Array.isArray(row) ? row : []).map((cell, cIdx) => (
                            <td key={cIdx}>{String(cell ?? "")}</td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <p>No preview rows available.</p>
              )}
              {Array.isArray(section.download_artifacts) &&
                section.download_artifacts.length > 0 &&
                (enableDownloads ? (
                  <div className="actions">
                    {section.download_artifacts.map((art, aIdx) =>
                      art.download_path ? (
                        <a
                          key={aIdx}
                          className="button-link"
                          href={`${vamApiBase}${art.download_path}`}
                          download={art.file_name}
                        >
                          {art.label || `Download ${aIdx + 1}`}
                        </a>
                      ) : null,
                    )}
                  </div>
                ) : (
                  <p className="field-hint">
                    Downloads appear once the run reaches a final status.
                  </p>
                ))}
            </div>
          )}
          {section.kind === "documents" && (
            <div className="stack">
              {Array.isArray(section.documents) && section.documents.length ? (
                section.documents.map((doc, dIdx) => (
                  <details key={dIdx} className="source-card">
                    <summary>
                      {[
                        doc.title || doc.doc_id || `Document ${dIdx + 1}`,
                        doc.source,
                        doc.date,
                      ]
                        .filter(Boolean)
                        .join(" | ")}
                    </summary>
                    {doc.url && (
                      <p>
                        <a
                          href={doc.url}
                          target="_blank"
                          rel="noopener noreferrer"
                        >
                          Open source
                        </a>
                      </p>
                    )}
                    {doc.excerpt && <p>{doc.excerpt}</p>}
                    {enableDownloads && (
                      <div className="actions">
                        {doc.download_json_path && (
                          <a
                            className="button-link"
                            href={`${vamApiBase}${doc.download_json_path}`}
                            download={doc.download_json_file_name}
                          >
                            Download JSON
                          </a>
                        )}
                        {doc.download_text_path && (
                          <a
                            className="button-link"
                            href={`${vamApiBase}${doc.download_text_path}`}
                            download={doc.download_text_file_name}
                          >
                            Download TXT
                          </a>
                        )}
                      </div>
                    )}
                  </details>
                ))
              ) : (
                <p>No documents available.</p>
              )}
            </div>
          )}
        </details>
      ))}
    </div>
  );
}
