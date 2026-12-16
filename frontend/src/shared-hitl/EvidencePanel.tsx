import { useEffect, useRef, useState } from "react";
import {
  formatSourceCardMeta,
  hasSeeristSource,
  SEERIST_NON_SEAT_NOTICE,
  type PublicSourceLike,
} from "../shared-ui/sourceFormat";

export interface ArtifactRefLike {
  artifact_id: string;
}

export interface EvidenceFigureLike {
  figure_id: string;
  status: "ready" | "not_applicable";
  image?: ArtifactRefLike | null;
  input_data?: ArtifactRefLike | null;
  metadata?: ArtifactRefLike | null;
  reason?: string | null;
}

export interface PreparedFigureMetaLike {
  figure_id: string;
  status: string;
  units?: string | null;
  coverage?: Record<string, unknown>;
}

export interface NumericalTableLike {
  name: string;
  label?: string | null;
  artifact: ArtifactRefLike;
}

export interface RelevanceMappingLike {
  unit_id: string;
  source_ids?: ReadonlyArray<string>;
  figure_ids?: ReadonlyArray<string>;
}

export interface SourceOutcomeLike {
  sources?: ReadonlyArray<PublicSourceLike & { source_id: string }>;
}

export interface SignalCitationDetailLike {
  source_id: string;
  label: string;
  evidence_id: string;
  figure_id: string;
  product_kind: string;
  variable: string;
  metric: string;
  units?: string | null;
  period_as_read: string;
  issue_date?: string | null;
  readability: string;
  geography: string;
  signal: string;
  magnitude_as_read?: string | null;
  legend_class?: string | null;
  location_in_figure: string;
  confidence: string;
  limitations?: ReadonlyArray<string>;
  map_image?: ArtifactRefLike | null;
}

export interface EvidenceManifestLike {
  evidence_version_id: string;
  relevance?: ReadonlyArray<RelevanceMappingLike>;
  citations?: ReadonlyArray<PublicSourceLike & { source_id: string }>;
  signal_details?: ReadonlyArray<SignalCitationDetailLike>;
  source_outcomes?: ReadonlyArray<SourceOutcomeLike>;
  figures?: ReadonlyArray<EvidenceFigureLike>;
}

export interface SourceStateLike {
  outcomes?: ReadonlyArray<SourceOutcomeLike>;
}

export interface PreparationLike {
  figures?: ReadonlyArray<PreparedFigureMetaLike>;
  numerical_tables?: ReadonlyArray<NumericalTableLike>;
}

export type EvidencePanelProps = {
  session: string;
  artifactUrl: (sessionId: string, artifactId: string) => string;
  evidence: EvidenceManifestLike | null;
  sources: SourceStateLike | null;
  preparation: PreparationLike | null;
  unitId?: string | null;
  selectedSource: string | null;
  onSource: (id: string) => void;
  coverageCaption?: string;
  figureAltFallback?: string;
  chartsTabLabel?: string;
  sourcesTabLabel?: string;
};

export function formatEvidenceValues(
  value: unknown,
  path = "",
): Array<[string, string]> {
  if (value === null || value === undefined || typeof value !== "object") {
    return [
      [path, value === null || value === undefined ? "—" : String(value)],
    ];
  }
  if (Array.isArray(value)) {
    if (value.length === 0) return [[path, "—"]];
    if (
      value.every(
        (item) =>
          item === null || item === undefined || typeof item !== "object",
      )
    ) {
      return [
        [
          path,
          value
            .map((item) =>
              item === null || item === undefined ? "—" : String(item),
            )
            .join(", "),
        ],
      ];
    }
    return value.flatMap((item, idx) =>
      formatEvidenceValues(
        item,
        path ? `${path} [${idx + 1}]` : `[${idx + 1}]`,
      ),
    );
  }
  return Object.entries(value)
    .filter(
      ([key]) => !["analytical_fingerprint", "schema_version"].includes(key),
    )
    .flatMap(([key, v]) =>
      formatEvidenceValues(v, path ? `${path} · ${key}` : key),
    );
}

export default function EvidencePanel({
  session,
  artifactUrl,
  evidence,
  sources,
  preparation,
  unitId,
  selectedSource,
  onSource,
  coverageCaption = "Assessment coverage",
  figureAltFallback = "assessment values",
  chartsTabLabel = "Charts and values",
  sourcesTabLabel = "Sources",
}: EvidencePanelProps) {
  const [tab, setTab] = useState("charts");
  const [all, setAll] = useState(false);
  const [data, setData] = useState<unknown>(null);
  const [error, setError] = useState("");
  const listRef = useRef<HTMLDivElement>(null);

  const mapping = evidence?.relevance?.find((m) => m.unit_id === unitId);
  const sourceItems: ReadonlyArray<PublicSourceLike & { source_id: string }> =
    evidence?.citations ??
    (evidence?.source_outcomes ?? sources?.outcomes ?? []).flatMap(
      (o) => o.sources ?? [],
    );
  const visibleSources = sourceItems.filter(
    (a) =>
      all ||
      !unitId ||
      mapping?.source_ids?.includes(a.source_id) ||
      a.source_id === selectedSource,
  );
  const figures = (evidence?.figures ?? []).filter(
    (f) => all || !unitId || mapping?.figure_ids?.includes(f.figure_id),
  );

  useEffect(() => {
    if (!selectedSource) return;
    setTab("sources");
  }, [selectedSource]);

  useEffect(() => {
    if (tab !== "sources" || !selectedSource) return;
    const cards =
      listRef.current?.querySelectorAll<HTMLElement>("[data-source-id]");
    const card = Array.from(cards ?? []).find(
      (el) => el.dataset.sourceId === selectedSource,
    );
    if (!card) return;
    card.scrollIntoView?.({ block: "nearest" });
    const link = card.querySelector<HTMLAnchorElement>("[data-source-link]");
    (link ?? card).focus();
  }, [tab, selectedSource, visibleSources.length]);

  async function chartData(id: string) {
    try {
      const response = await fetch(artifactUrl(session, id), {
        signal: AbortSignal.timeout(25000),
      });
      if (!response.ok) throw new Error("Numerical data unavailable");
      setData(await response.json());
      setError("");
    } catch (e) {
      setError(String(e));
    }
  }

  return (
    <aside className="panel evidence-panel" aria-label="Frozen evidence">
      <h2 tabIndex={-1}>Evidence</h2>
      <p>
        {evidence
          ? `Frozen version ${evidence.evidence_version_id.slice(0, 8)}`
          : "Preparation evidence · awaiting freeze"}
      </p>
      <label>
        <input
          type="checkbox"
          checked={all}
          onChange={(e) => setAll(e.target.checked)}
        />{" "}
        All evidence
      </label>
      <div className="toolbar" role="group" aria-label="Evidence views">
        {["charts", "sources"].map((t) => (
          <button key={t} aria-pressed={tab === t} onClick={() => setTab(t)}>
            {t === "charts" ? chartsTabLabel : sourcesTabLabel}
          </button>
        ))}
      </div>
      {error && <p role="alert">{error}</p>}
      {tab === "charts" && (
        <>
          {!figures.length && (
            <p>
              No relevant figures ready. Select All evidence to browse the full
              workspace.
            </p>
          )}
          {figures.map((f) => {
            const meta = preparation?.figures?.find(
              (v) => v.figure_id === f.figure_id,
            );
            const coverageRows = meta?.coverage
              ? formatEvidenceValues(meta.coverage)
              : [];
            return (
              <details key={f.figure_id}>
                <summary>
                  {f.figure_id.replaceAll("_", " ")} · {f.status}
                </summary>
                <p>
                  {meta?.units} {f.reason}
                </p>
                {f.image && (
                  <img
                    alt={`${f.figure_id.replaceAll("_", " ")} · ${meta?.units ?? figureAltFallback}`}
                    src={artifactUrl(session, f.image.artifact_id)}
                  />
                )}
                {coverageRows.length > 0 && (
                  <table>
                    <caption>{coverageCaption}</caption>
                    <tbody>
                      {coverageRows.map(([k, v], idx) => (
                        <tr key={`${k}-${idx}`}>
                          <th scope="row">{k}</th>
                          <td>{v}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
                {f.input_data && (
                  <button
                    onClick={() => void chartData(f.input_data!.artifact_id)}
                  >
                    Read numerical values
                  </button>
                )}
              </details>
            );
          })}
          {data !== null && (
            <details open>
              <summary>Underlying numerical values</summary>
              <div className="value-scroll">
                <table>
                  <tbody>
                    {formatEvidenceValues(data).map(([k, v], idx) => (
                      <tr key={`${k}-${idx}`}>
                        <th scope="row">{k}</th>
                        <td>{v}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </details>
          )}
          <details>
            <summary>All numerical downloads</summary>
            {preparation?.numerical_tables?.map((t) => (
              <p key={t.name}>
                <a href={artifactUrl(session, t.artifact.artifact_id)} download>
                  {(t as { label?: string }).label ?? t.name}
                </a>
              </p>
            ))}
          </details>
        </>
      )}
      {tab === "sources" && (
        <div className="stack" ref={listRef}>
          {hasSeeristSource(visibleSources) && (
            <div
              className="warning-box"
              role="note"
              data-testid="seerist-non-seat-notice"
            >
              <p>{SEERIST_NON_SEAT_NOTICE}</p>
            </div>
          )}
          {!sourceItems.length && (
            <p>
              No accepted sources. See the recorded source outcomes and
              limitations.
            </p>
          )}
          {visibleSources.map((a) => {
            const selected = a.source_id === selectedSource;
            const subtitle = formatSourceCardMeta(a);
            const sigDetail = evidence?.signal_details?.find(
              (d) => d.source_id === a.source_id,
            );
            return (
              <section
                key={a.source_id}
                className="source-card"
                data-source-id={a.source_id}
                data-selected={selected ? "true" : undefined}
                aria-current={selected ? "true" : undefined}
                tabIndex={-1}
                onClick={() => onSource(a.source_id)}
              >
                <h3>{a.label ? `[${a.label}] ${a.title}` : a.title}</h3>
                {subtitle && <p>{subtitle}</p>}
                {sigDetail && (
                  <div className="stack">
                    <p className="field-hint">
                      <strong>Geography:</strong> {sigDetail.geography} ·{" "}
                      <strong>Signal:</strong> {sigDetail.signal}
                      {sigDetail.magnitude_as_read
                        ? ` (${sigDetail.magnitude_as_read})`
                        : ""}
                      {sigDetail.legend_class
                        ? ` · Legend: ${sigDetail.legend_class}`
                        : ""}{" "}
                      · <strong>Confidence:</strong> {sigDetail.confidence}
                    </p>
                    {!!sigDetail.limitations?.length && (
                      <p className="field-hint">
                        Caveats: {sigDetail.limitations.join("; ")}
                      </p>
                    )}
                    {sigDetail.map_image && (
                      <details
                        open={selected}
                        onClick={(e) => e.stopPropagation()}
                      >
                        <summary>
                          Map figure ({sigDetail.figure_id} ·{" "}
                          {sigDetail.period_as_read})
                        </summary>
                        <img
                          alt={`${sigDetail.figure_id} · ${sigDetail.geography}`}
                          src={artifactUrl(
                            session,
                            sigDetail.map_image.artifact_id,
                          )}
                        />
                      </details>
                    )}
                  </div>
                )}
                {a.url && (
                  <p>
                    <a
                      data-source-link
                      href={a.url}
                      target="_blank"
                      rel="noopener noreferrer"
                    >
                      Open source
                    </a>
                  </p>
                )}
              </section>
            );
          })}
        </div>
      )}
    </aside>
  );
}
