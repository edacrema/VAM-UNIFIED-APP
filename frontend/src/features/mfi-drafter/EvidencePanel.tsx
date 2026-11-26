import { useEffect, useRef, useState } from "react";
import {
  artifactUrl,
  read,
  sessionPath,
  type Schema,
} from "../../api/workspace";

type Props = {
  session: string;
  evidence: Schema["EvidenceManifest"] | null;
  sources: Schema["SourceState"] | null;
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
  const [article, setArticle] = useState<Schema["ArticleDetail"] | null>(null);
  const [data, setData] = useState<unknown>(null);
  const [error, setError] = useState("");
  const focus = useRef<HTMLHeadingElement>(null);
  const mapping = evidence?.relevance?.find((m) => m.unit_id === unitId);
  const articles = (
    evidence?.source_outcomes ??
    sources?.outcomes ??
    []
  ).flatMap((o) => o.sources ?? []);
  const figures = (evidence?.figures ?? []).filter(
    (f) => all || !unitId || mapping?.figure_ids?.includes(f.figure_id),
  );
  const findings = (evidence?.findings ?? []).filter(
    (f) => all || !unitId || mapping?.finding_ids?.includes(f.finding_id),
  );
  useEffect(() => {
    if (!selectedSource) return;
    let alive = true;
    void read<"ArticleDetail">(
      sessionPath(session) + "/articles/" + selectedSource,
    )
      .then((v) => {
        if (alive) {
          setArticle(v);
          setTab("sources");
          focus.current?.focus();
        }
      })
      .catch((e) => {
        if (alive) setError(String(e));
      });
    return () => {
      alive = false;
    };
  }, [session, selectedSource]);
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
      <h2 ref={focus} tabIndex={-1}>
        Evidence
      </h2>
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
        {["charts", "sources", "findings"].map((t) => (
          <button key={t} aria-pressed={tab === t} onClick={() => setTab(t)}>
            {t === "charts"
              ? "Charts and values"
              : t === "sources"
                ? "Articles"
                : "Context findings"}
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
        <>
          {!articles.length && (
            <p>
              No accepted source articles. See the recorded source outcomes and
              limitations.
            </p>
          )}
          {articles
            .filter(
              (a) =>
                all ||
                !unitId ||
                mapping?.source_ids?.includes(a.source_id) ||
                a.source_id === selectedSource,
            )
            .map((a) => (
              <button key={a.source_id} onClick={() => onSource(a.source_id)}>
                {a.title} · {a.provider} ·{" "}
                {a.quality === "metadata_only"
                  ? "Metadata only"
                  : "Usable text"}
              </button>
            ))}
          {article && (
            <section aria-label="Source article">
              <h3>{article.source.title}</h3>
              <p>
                {article.source.provider} · Published{" "}
                {article.source.published_date ?? "unknown"} · Retrieved{" "}
                {article.source.retrieved_at}
              </p>
              <p>
                {article.source.quality} ·{" "}
                {(article.source.quality_limitations ?? []).join("; ")}
              </p>
              {article.source.url && (
                <a href={article.source.url} target="_blank" rel="noreferrer">
                  Original source
                </a>
              )}
              <p className="article-text">
                {article.content ??
                  "Metadata only: no body was available for analysis."}
              </p>
            </section>
          )}
        </>
      )}
      {tab === "findings" && (
        <>
          <p>
            AI context interpretation. Compare each finding with its supporting
            source passages and recorded limitations before accepting the
            narrative.
          </p>
          {!findings.length && (
            <p>
              No relevant context findings. Empty or limited evidence does not
              establish contextual causes.
            </p>
          )}
          {findings.map((f) => (
            <section key={f.finding_id}>
              <h3>{f.statement}</h3>
              <p>
                {f.evidence_role} · {f.geographic_scope}
              </p>
              <p>{f.relevance_reason}</p>
              {f.supporting_passages?.map((p, i) => (
                <blockquote key={i}>
                  {p.quote}
                  <button onClick={() => onSource(p.source_id)}>
                    Open supporting source
                  </button>
                  <small>{p.locator}</small>
                </blockquote>
              ))}
              <p>
                {f.limitations?.join("; ")} {f.contradictions?.join("; ")}
              </p>
            </section>
          ))}
        </>
      )}
    </aside>
  );
}
