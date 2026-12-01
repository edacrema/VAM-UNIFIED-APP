import { useEffect, useRef, useState } from "react";
import { artifactUrl, type Schema } from "../../api/workspace";
import {
  formatSourceCardMeta,
  type PublicSourceLike,
} from "../../shared-ui/sourceFormat";

type Props = {
  session: string;
  evidence: Schema["PublicEvidenceManifest"] | null;
  sources: Schema["PublicSourceState"] | null;
  preparation: Schema["AnalyticalPreparation"] | null;
  unitId?: string | null;
  selectedSource: string | null;
  onSource: (id: string) => void;
};

function values(value: unknown, path = ""): Array<[string, string]> {
  if (value === null || typeof value !== "object")
    return [[path, String(value)]];
  return Object.entries(value)
    .filter(
      ([key]) => !["analytical_fingerprint", "schema_version"].includes(key),
    )
    .flatMap(([key, v]) => values(v, path ? `${path} · ${key}` : key));
}

export default function EvidencePanel({
  session,
  evidence,
  sources,
  preparation,
  unitId,
  selectedSource,
  onSource,
}: Props) {
  const [tab, setTab] = useState("charts");
  const [all, setAll] = useState(false);
  const [data, setData] = useState<unknown>(null);
  const [error, setError] = useState("");
  const listRef = useRef<HTMLDivElement>(null);

  const mapping = evidence?.relevance?.find((m) => m.unit_id === unitId);
  const sourceItems: Array<PublicSourceLike & { source_id: string }> =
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
            {t === "charts" ? "Charts and values" : "Sources"}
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
                    alt={`${f.figure_id.replaceAll("_", " ")} · ${meta?.units ?? "assessment values"}`}
                    src={artifactUrl(session, f.image.artifact_id)}
                  />
                )}
                {meta?.coverage && (
                  <table>
                    <caption>Assessment coverage</caption>
                    <tbody>
                      {values(meta.coverage).map(([k, v]) => (
                        <tr key={k}>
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
                    {values(data).map(([k, v]) => (
                      <tr key={k}>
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
                  {t.name}
                </a>
              </p>
            ))}
          </details>
        </>
      )}
      {tab === "sources" && (
        <div className="stack" ref={listRef}>
          {!sourceItems.length && (
            <p>
              No accepted sources. See the recorded source outcomes and
              limitations.
            </p>
          )}
          {visibleSources.map((a) => {
            const selected = a.source_id === selectedSource;
            const subtitle = formatSourceCardMeta(a);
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
