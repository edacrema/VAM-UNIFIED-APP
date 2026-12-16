export interface ReviewerWarningItem {
  code: string;
  category?: string;
  rule_id: string;
  severity?: "warning" | "info";
  message: string;
  excerpt?: string | null;
}

export default function ReviewerWarningsBanner({
  warnings,
}: {
  warnings?: readonly ReviewerWarningItem[] | null;
}) {
  if (!warnings?.length) return null;
  return (
    <section
      className="warning-box stack"
      role="region"
      aria-label="Reviewer advisories"
      data-testid="reviewer-warnings-banner"
    >
      <div className="panel-heading">
        <strong>Reviewer advisories ({warnings.length})</strong>
        <span className="badge badge-warn">Non-blocking</span>
      </div>
      <p className="field-hint">
        Advisory checks flag potential business-rule issues for analyst review.
        You may edit the draft or confirm as-is.
      </p>
      <ul className="stack">
        {warnings.map((w, idx) => (
          <li key={`${w.code}-${w.rule_id}-${idx}`}>
            <strong>[{w.rule_id}]</strong> {w.message}
            {w.excerpt ? (
              <>
                {" "}
                <code>{w.excerpt}</code>
              </>
            ) : null}
          </li>
        ))}
      </ul>
    </section>
  );
}
