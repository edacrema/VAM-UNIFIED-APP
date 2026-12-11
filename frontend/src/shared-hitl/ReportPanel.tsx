import { useEffect, useRef, useState } from "react";
import { formatReferenceHeading } from "../shared-ui/sourceFormat";
import type { Inline, Source } from "./codec";
import { requestId } from "./workspaceClient";

export interface RichReportBlockLike {
  kind: "paragraph" | "heading" | "list_item";
  content: Inline[];
  heading_level?: 2 | 3 | null;
  list_depth: number;
  list_start: number;
  item_number?: number | null;
  ordered: boolean;
}

export interface ReportColumnLike {
  key: string;
  label: string;
  alignment?: "left" | "right" | "center";
}

export type ReportContentBlockLike =
  | {
      kind: "title";
      text: string;
      level: 1 | 2 | 3;
    }
  | {
      kind: "note";
      text: string;
      role: string;
    }
  | {
      kind: "rich_text";
      unit_id: string;
      block: RichReportBlockLike;
    }
  | {
      kind: "figure";
      figure_id: string;
      image: { artifact_id: string };
      caption: string;
      alt_text: string;
    }
  | {
      kind: "table";
      title: string;
      columns: ReadonlyArray<ReportColumnLike>;
      rows: ReadonlyArray<ReadonlyArray<string>>;
    }
  | {
      kind: "reference";
      source: Source;
    };

export interface ReportDocumentLike {
  snapshot_id: string;
  title: string;
  blocks: ReadonlyArray<ReportContentBlockLike>;
}

export interface ReportExportLike {
  export_id: string;
  format?: string;
  filename?: string;
}

export interface ExportFormatOption {
  format: string;
  createLabel: string;
  downloadLabel?: string;
}

export interface ReportOutputLike {
  inputs: {
    snapshot_id: string;
    report_version: number;
    citations: ReadonlyArray<Source>;
  };
  snapshot?: {
    snapshot_id: string;
    citations: ReadonlyArray<Source>;
  } | null;
  current: boolean;
  exports: ReadonlyArray<ReportExportLike>;
  unavailable_export_ids?: ReadonlyArray<string>;
}

export interface ReportOperationLike {
  operation_id: string;
  kind: string;
  status: string;
  attempt: number;
}

export interface ReportStatusLike {
  eligible: boolean;
  blocking_reason?: string | null;
  current_snapshot_id?: string | null;
  outputs: ReportOutputLike[];
  next_cursor?: string | null;
  active_operation?: ReportOperationLike | null;
  retry_operations: ReadonlyArray<ReportOperationLike>;
}

export interface ReportPreviewLike {
  output: ReportOutputLike;
  document: ReportDocumentLike;
}

export interface ReportPanelSessionLike {
  session_id: string;
  revision: number;
  status: string;
  active_unit_id?: string | null;
  active_operation_id?: string | null;
}

export type ReportPanelProps = {
  session: ReportPanelSessionLike;
  busy: boolean;
  onAction: (path: string, body: unknown) => Promise<void>;
  apiBase: string;
  sessionPath: (id: string) => string;
  artifactUrl: (sessionId: string, artifactId: string) => string;
  read: (path: string, signal?: AbortSignal) => Promise<unknown>;
  blockingReasonOverrides?: Record<string, string>;
  exportFormats?: ReadonlyArray<ExportFormatOption>;
};

function Inlines({
  content,
  sources,
}: {
  content: Inline[];
  sources: ReadonlyArray<Source>;
}) {
  return content.map((part, index) => {
    if (part.type === "citation") {
      const source = sources.find((s) => s.source_id === part.source_id);
      return (
        <a key={index} href={`#report-source-${part.source_id}`}>
          [{source?.label ?? "?"}]
        </a>
      );
    }
    let text = <>{part.text}</>;
    if (part.marks?.includes("bold")) text = <strong>{text}</strong>;
    if (part.marks?.includes("italic")) text = <em>{text}</em>;
    return part.href ? (
      <a key={index} href={part.href} target="_blank" rel="noreferrer">
        {text}
      </a>
    ) : (
      <span key={index}>{text}</span>
    );
  });
}

function Block({
  block,
  session,
  sources,
  artifactUrl,
}: {
  block: ReportContentBlockLike;
  session: string;
  sources: ReadonlyArray<Source>;
  artifactUrl: (sessionId: string, artifactId: string) => string;
}) {
  switch (block.kind) {
    case "title": {
      const Tag = block.level === 1 ? "h3" : block.level === 2 ? "h4" : "h5";
      return <Tag>{block.text}</Tag>;
    }
    case "note":
      return <p className={`report-note ${block.role}`}>{block.text}</p>;
    case "rich_text": {
      const value = block.block;
      const inline = <Inlines content={value.content} sources={sources} />;
      if (value.kind === "heading")
        return value.heading_level === 2 ? (
          <h4>{inline}</h4>
        ) : (
          <h5>{inline}</h5>
        );
      if (value.kind === "list_item") {
        const style = { marginLeft: `${value.list_depth * 1.2}rem` };
        return value.ordered ? (
          <ol start={value.item_number ?? value.list_start} style={style}>
            <li>{inline}</li>
          </ol>
        ) : (
          <ul style={style}>
            <li>{inline}</li>
          </ul>
        );
      }
      return <p>{inline}</p>;
    }
    case "figure":
      return (
        <figure>
          <img
            src={artifactUrl(session, block.image.artifact_id)}
            alt={block.alt_text}
          />
          <figcaption>{block.caption}</figcaption>
        </figure>
      );
    case "table":
      return (
        <div
          className="report-table-scroll"
          tabIndex={0}
          role="region"
          aria-label={block.title}
        >
          <table>
            <caption>{block.title}</caption>
            <thead>
              <tr>
                {block.columns.map((c) => (
                  <th scope="col" key={c.key}>
                    {c.label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {block.rows.map((row, i) => (
                <tr key={i}>
                  {row.map((cell, j) => (
                    <td
                      key={j}
                      style={{
                        textAlign: block.columns[j]?.alignment ?? "left",
                      }}
                    >
                      {cell}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    case "reference":
      return (
        <p id={`report-source-${block.source.source_id}`} tabIndex={-1}>
          {formatReferenceHeading(block.source)}
          {block.source.url && (
            <>
              <br />
              <a
                href={block.source.url}
                target="_blank"
                rel="noopener noreferrer"
              >
                {block.source.url}
              </a>
            </>
          )}
        </p>
      );
  }
}

const DEFAULT_REASONS: Record<string, string> = {
  full_review_required: "Complete the full review before assembling a report.",
  review_incomplete:
    "Finish the current review and confirm all required sections before assembling a current report.",
  report_unit_not_current:
    "Some sections need review. Confirm them and review the fresh executive summary.",
  report_summary_not_current:
    "Review and confirm the executive summary against the current report body.",
  operation_in_progress: "The current operation is still in progress.",
  report_already_assembled: "The current confirmed report is assembled.",
  assembly_retry_required:
    "A previous report assembly attempt failed. Retry report assembly above.",
};

export default function ReportPanel({
  session,
  busy,
  onAction,
  apiBase,
  sessionPath,
  artifactUrl,
  read,
  blockingReasonOverrides,
  exportFormats,
}: ReportPanelProps) {
  const [status, setStatus] = useState<ReportStatusLike | null>(null);
  const [selected, setSelected] = useState("");
  const [preview, setPreview] = useState<ReportPreviewLike | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);
  const base = sessionPath(session.session_id);
  const reasons = blockingReasonOverrides
    ? { ...DEFAULT_REASONS, ...blockingReasonOverrides }
    : DEFAULT_REASONS;

  useEffect(() => {
    let alive = true;
    async function restore() {
      try {
        const first = (await read(base + "/reports")) as ReportStatusLike;
        const outputs = [...first.outputs];
        let cursor = first.next_cursor;
        while (cursor) {
          const page = (await read(
            base + `/reports?cursor=${encodeURIComponent(cursor)}`,
          )) as ReportStatusLike;
          outputs.push(...page.outputs);
          cursor = page.next_cursor;
        }
        outputs.sort(
          (a, b) => b.inputs.report_version - a.inputs.report_version,
        );
        if (alive) {
          setStatus({ ...first, outputs });
          setError("");
        }
      } catch (e) {
        if (alive) setError(String(e));
      }
    }
    void restore();
    return () => {
      alive = false;
    };
  }, [base, read, session.revision]);

  useEffect(() => {
    if (!selected) return;
    let alive = true;
    setLoading(true);
    void (read(base + "/reports/" + selected) as Promise<ReportPreviewLike>)
      .then((value) => {
        if (alive) {
          setPreview(value);
          setLoading(false);
        }
      })
      .catch((e) => {
        if (alive) {
          setError(String(e));
          setLoading(false);
        }
      });
    return () => {
      alive = false;
    };
  }, [base, read, selected, session.revision]);

  function choose(identity: string) {
    setLoading(Boolean(identity));
    setPreview(null);
    setSelected(identity);
    heading.current?.focus();
  }

  async function runAction(path: string, body: unknown) {
    await onAction(path, body);
    setLoading(false);
    setPreview(null);
    setSelected("");
  }

  return (
    <section className="panel report-panel" aria-label="Final report">
      <h2 ref={heading} tabIndex={-1}>
        Final report
      </h2>
      {error && <p role="alert">{error}</p>}
      {session.status !== "operation_failed" &&
        status?.retry_operations.map((op) => (
          <button
            key={op.operation_id}
            disabled={busy}
            onClick={() =>
              void runAction(
                base + "/operations/" + op.operation_id + "/retry",
                {
                  request_id: requestId(),
                  expected_session_revision: session.revision,
                  expected_operation_attempt: op.attempt,
                },
              )
            }
          >
            Retry{" "}
            {op.kind === "assemble"
              ? "report assembly"
              : exportFormats && exportFormats.length > 1
                ? "export creation"
                : "DOCX creation"}
          </button>
        ))}
      <p role="status">
        {status?.blocking_reason
          ? (reasons[status.blocking_reason] ??
            "The report cannot be assembled yet. Restore the current review or retry the failed operation.")
          : status
            ? "All required sections are confirmed. Assemble the report to preview and export it."
            : "Loading report availability…"}
      </p>
      {status?.eligible && (
        <button
          className="primary"
          disabled={busy}
          onClick={() =>
            void runAction(base + "/reports/assemble", {
              request_id: requestId(),
              expected_session_revision: session.revision,
            })
          }
        >
          Assemble report
        </button>
      )}
      {status?.active_operation &&
        ["assemble", "export"].includes(status.active_operation.kind) && (
          <p role="status">
            {status.active_operation.kind === "assemble"
              ? "Assembling report"
              : exportFormats && exportFormats.length > 1
                ? "Creating export"
                : "Creating DOCX"}{" "}
            · {status.active_operation.status}
          </p>
        )}
      {!!status?.outputs.length && (
        <label>
          Report version
          <select
            aria-label="Report version"
            value={selected}
            onChange={(e) => choose(e.target.value)}
          >
            <option value="">Choose a report version</option>
            {status.outputs.map((o) => (
              <option
                key={o.inputs.snapshot_id}
                value={o.inputs.snapshot_id}
                disabled={!o.snapshot}
              >
                Version {o.inputs.report_version} ·{" "}
                {o.current ? "Current" : "Historical"}
                {!o.snapshot ? " · assembly not completed" : ""}
              </option>
            ))}
          </select>
        </label>
      )}
      {!selected && status?.current_snapshot_id && (
        <button onClick={() => choose(status.current_snapshot_id!)}>
          Preview current report
        </button>
      )}
      {loading && <p role="status">Loading verified preview…</p>}
      {preview && !loading && (
        <>
          {!!preview.output.unavailable_export_ids?.length && (
            <p role="alert">
              A saved DOCX file could not be verified. The preview is retained.
              Create another DOCX from this report version.
            </p>
          )}
          <p className="notice">
            <strong>
              Version {preview.output.inputs.report_version} ·{" "}
              {preview.output.current ? "Current report" : "Historical report"}
            </strong>
            <br />
            Snapshot: {preview.output.inputs.snapshot_id}
          </p>
          {!preview.output.current && (
            <p>
              This version preserves an earlier set of confirmations. It is not
              the current report.
            </p>
          )}
          <div className="actions">
            {!session.active_unit_id &&
              (exportFormats && exportFormats.length > 0 ? (
                exportFormats.map((fmt) => (
                  <button
                    key={fmt.format}
                    disabled={busy || !!session.active_operation_id}
                    onClick={() =>
                      void runAction(base + "/exports", {
                        request_id: requestId(),
                        expected_session_revision: session.revision,
                        report_snapshot_id: preview.output.inputs.snapshot_id,
                        format: fmt.format,
                      })
                    }
                  >
                    {fmt.createLabel} · v{preview.output.inputs.report_version}
                  </button>
                ))
              ) : (
                <button
                  disabled={busy || !!session.active_operation_id}
                  onClick={() =>
                    void runAction(base + "/exports", {
                      request_id: requestId(),
                      expected_session_revision: session.revision,
                      report_snapshot_id: preview.output.inputs.snapshot_id,
                      format: "docx",
                    })
                  }
                >
                  Create DOCX for version {preview.output.inputs.report_version}
                </button>
              ))}
            {preview.output.exports.map((value) => {
              const matchedFmt = exportFormats?.find(
                (f) => f.format === value.format,
              );
              const dlPrefix = exportFormats
                ? (matchedFmt?.downloadLabel ??
                  (value.filename
                    ? `Download ${value.filename}`
                    : "Download DOCX"))
                : "Download DOCX";
              return (
                <a
                  key={value.export_id}
                  href={
                    apiBase + base + "/exports/" + value.export_id + "/download"
                  }
                >
                  {dlPrefix} · version {preview.output.inputs.report_version}
                  {preview.output.current ? "" : " (historical)"}
                </a>
              );
            })}
          </div>
          <article
            className="report-preview"
            aria-label={`Report preview version ${preview.output.inputs.report_version}`}
          >
            <h2>{preview.document.title}</h2>
            {preview.document.blocks.map((block, i) => (
              <Block
                key={i}
                block={block}
                session={session.session_id}
                sources={
                  preview.output.snapshot?.citations ??
                  preview.output.inputs.citations
                }
                artifactUrl={artifactUrl}
              />
            ))}
          </article>
        </>
      )}
    </section>
  );
}
