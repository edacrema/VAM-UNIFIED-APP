import { useEffect, useRef, useState } from "react";
import { apiBase } from "../../api/client";
import {
  artifactUrl,
  read,
  requestId,
  sessionPath,
  type Schema,
} from "../../api/workspace";
import { formatReferenceHeading } from "../../shared-ui/sourceFormat";

type Content = Schema["ReportDocument"]["blocks"][number];
type Inline = Schema["RichReportBlock"]["content"][number];

function Inlines({
  content,
  sources,
}: {
  content: Inline[];
  sources: Schema["SourceCitation"][];
}) {
  return content.map((part, index) => {
    if (part.type === "citation") {
      const source = sources.find((s) => s.source_id === part.source_id)!;
      return (
        <a key={index} href={`#report-source-${part.source_id}`}>
          [{source.label}]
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
}: {
  block: Content;
  session: string;
  sources: Schema["SourceCitation"][];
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
                      style={{ textAlign: block.columns[j].alignment }}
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

const reasons: Record<string, string> = {
  full_review_required: "Complete the full review before assembling a report.",
  review_incomplete:
    "Finish the current review and confirm all required sections before assembling a current report.",
  report_unit_not_current:
    "Some sections need review. Confirm them and review the fresh executive summary.",
  report_summary_not_current:
    "Review and confirm the executive summary against the current report body.",
  operation_in_progress: "The current operation is still in progress.",
  report_already_assembled: "The current confirmed report is assembled.",
};

export default function ReportPanel({
  session,
  busy,
  onAction,
}: {
  session: Schema["ReportSession"];
  busy: boolean;
  onAction: (path: string, body: unknown) => Promise<void>;
}) {
  const [status, setStatus] = useState<Schema["ReportStatus"] | null>(null);
  const [selected, setSelected] = useState("");
  const [preview, setPreview] = useState<Schema["ReportPreview"] | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);
  const base = sessionPath(session.session_id);
  useEffect(() => {
    let alive = true;
    async function restore() {
      try {
        const first = await read<"ReportStatus">(base + "/reports");
        let cursor = first.next_cursor;
        while (cursor) {
          const page = await read<"ReportStatus">(
            base + `/reports?cursor=${cursor}`,
          );
          first.outputs.push(...page.outputs);
          cursor = page.next_cursor;
        }
        first.outputs.sort(
          (a, b) => b.inputs.report_version - a.inputs.report_version,
        );
        if (alive) {
          setStatus(first);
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
  }, [base, session.revision]);
  useEffect(() => {
    if (!selected) return;
    let alive = true;
    setLoading(true);
    void read<"ReportPreview">(base + "/reports/" + selected)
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
  }, [base, selected, session.revision]);
  function choose(identity: string) {
    setLoading(Boolean(identity));
    setPreview(null);
    setSelected(identity);
    heading.current?.focus();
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
              void onAction(
                base + "/operations/" + op.operation_id + "/retry",
                {
                  request_id: requestId(),
                  expected_session_revision: session.revision,
                  expected_operation_attempt: op.attempt,
                },
              )
            }
          >
            Retry {op.kind === "assemble" ? "report assembly" : "DOCX creation"}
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
            void onAction(base + "/reports/assemble", {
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
            {!session.active_unit_id && (
              <button
                disabled={busy || !!session.active_operation_id}
                onClick={() =>
                  void onAction(base + "/exports", {
                    request_id: requestId(),
                    expected_session_revision: session.revision,
                    report_snapshot_id: preview.output.inputs.snapshot_id,
                    format: "docx",
                  })
                }
              >
                Create DOCX for version {preview.output.inputs.report_version}
              </button>
            )}
            {preview.output.exports.map((value) => (
              <a
                key={value.export_id}
                href={
                  apiBase + base + "/exports/" + value.export_id + "/download"
                }
              >
                Download DOCX · version {preview.output.inputs.report_version}
                {preview.output.current ? "" : " (historical)"}
              </a>
            ))}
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
              />
            ))}
          </article>
        </>
      )}
    </section>
  );
}
