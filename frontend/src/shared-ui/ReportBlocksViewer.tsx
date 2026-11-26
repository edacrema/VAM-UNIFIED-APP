import type { ReactNode } from "react";

export interface ReportBlockItem {
  type: string;
  level?: number;
  text?: string;
  figure_id?: string;
  caption?: string;
  references?: Array<
    | string
    | {
        title?: string;
        doc_title?: string;
        doc_id?: string;
        url?: string;
        source?: string;
        date?: string;
      }
  >;
  meta?: Record<string, unknown>;
}

function toImageSrc(raw: unknown): string | null {
  if (typeof raw !== "string" || !raw.trim()) return null;
  const trimmed = raw.trim();
  if (trimmed.startsWith("data:")) return trimmed;
  return `data:image/png;base64,${trimmed}`;
}

export default function ReportBlocksViewer({
  blocks,
  visualizations,
  tableRenderers,
}: {
  blocks?: ReportBlockItem[] | null;
  visualizations?: Record<string, string> | null;
  tableRenderers?: Record<string, (meta: Record<string, unknown>) => ReactNode>;
}) {
  if (!Array.isArray(blocks) || blocks.length === 0) {
    return <p>No report preview blocks available.</p>;
  }
  const viz = visualizations ?? {};

  return (
    <div className="report-preview">
      {blocks.map((block, idx) => {
        const btype = block.type;
        const meta = block.meta ?? {};

        if (btype === "heading") {
          const text = String(block.text ?? "");
          const level = Number(block.level ?? 2);
          if (level <= 1) return <h2 key={idx}>{text}</h2>;
          if (level === 2) return <h3 key={idx}>{text}</h3>;
          if (level === 3) return <h4 key={idx}>{text}</h4>;
          return (
            <p key={idx}>
              <strong>{text}</strong>
            </p>
          );
        }

        if (btype === "paragraph") {
          const text = String(block.text ?? "").trim();
          return text ? <p key={idx}>{text}</p> : null;
        }

        if (btype === "figure") {
          const figId = block.figure_id;
          const src = figId ? toImageSrc(viz[figId]) : null;
          if (!src) return null;
          return (
            <figure key={idx}>
              <img src={src} alt={block.caption || figId || "Report figure"} />
              {block.caption && <figcaption>{block.caption}</figcaption>}
            </figure>
          );
        }

        if (btype === "references") {
          const refs = Array.isArray(block.references) ? block.references : [];
          if (!refs.length) return null;
          return (
            <ul key={idx}>
              {refs.map((r, rIdx) => {
                if (typeof r === "string") return <li key={rIdx}>{r}</li>;
                const title = r.title || r.doc_title || r.doc_id || "Reference";
                const parts = [r.source, r.date].filter(Boolean);
                const label = parts.length
                  ? `${title} (${parts.join(", ")})`
                  : title;
                return (
                  <li key={rIdx}>
                    {r.url ? (
                      <a href={r.url} target="_blank" rel="noopener noreferrer">
                        {label}
                      </a>
                    ) : (
                      label
                    )}
                  </li>
                );
              })}
            </ul>
          );
        }

        if (btype === "limitation_box") {
          const text = String(block.text ?? "").trim();
          return text ? (
            <div key={idx} className="warning-box">
              {text}
            </div>
          ) : null;
        }

        if (btype === "methodology_note") {
          const text = String(block.text ?? "").trim();
          return text ? (
            <div key={idx} className="notice">
              {text}
            </div>
          ) : null;
        }

        if (btype === "table") {
          const kind =
            typeof meta.table_kind === "string" ? meta.table_kind : "";
          const custom = kind && tableRenderers?.[kind];
          if (custom) {
            return <div key={idx}>{custom(meta)}</div>;
          }
          return <pre key={idx}>{JSON.stringify(meta, null, 2)}</pre>;
        }

        return <pre key={idx}>{JSON.stringify(block, null, 2)}</pre>;
      })}
    </div>
  );
}
