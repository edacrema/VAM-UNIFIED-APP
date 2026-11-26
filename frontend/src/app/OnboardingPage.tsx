export default function OnboardingPage({
  onNavigate,
}: {
  onNavigate: (to: string) => void;
}) {
  return (
    <article className="panel stack" aria-label="Tester Onboarding">
      <div className="doc-section">
        <span className="eyebrow">START HERE</span>
        <h2>Welcome to the VAM LLM Testing Workspace</h2>
        <p>
          Thank you for participating. Your feedback directly shapes how these
          report drafters evolve. You do not need to be an AI specialist — we
          rely on your judgment as a food security and market analyst.
        </p>
        <p>
          Before starting your first session, read the{" "}
          <a
            href="/guide"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/guide");
            }}
          >
            How to use the tools
          </a>{" "}
          guide to review input requirements and analyst review steps for each
          drafter.
        </p>
        <div className="notice">
          <strong>Scope: report drafting vs. dataset validation</strong>
          <p>
            This workspace drafts analytical reports from validated data. Raw
            dataset cleaning and validation prior to DataBridges upload live in
            the separate <strong>MarketAIssist</strong> application — submit
            validator feedback there rather than here.
          </p>
        </div>
      </div>

      <div className="doc-section">
        <h3>How to test and share feedback</h3>
        <p>
          Use the drafters alongside your normal reporting workflow. Whenever
          you draft a Price Bulletin, an MFI assessment, or a Seasonal Outlook,
          run the corresponding workspace here and record what worked and where
          human correction was needed.
        </p>
        <h4>1. Bug Reports — when something goes wrong</h4>
        <p>
          Submit a report whenever a tool fails or produces an analytical or
          formatting defect: crashes or HTTP errors, inaccurate figures or risk
          classifications, claims unsupported by the data or cited sources,
          missing sections, interface issues, or Word (.docx) layout problems.
        </p>
        <blockquote className="notice">
          <em>
            Example of an actionable report: &ldquo;In MFI Drafter 2.0 for Sudan
            (sudan_mfi_jan2026.csv, 450 rows), the drafted Price dimension
            narrative states cereal affordability improved in Darfur, whereas
            the frozen dimension table shows the score dropped from 6.1 to 4.8.
            Session ID: 2f9c...&rdquo;
          </em>
        </blockquote>
        <ul>
          <li>
            Capture a full-window screenshot so the active status, revision, and
            configuration are visible.
          </li>
          <li>
            Always include the <strong>Session UUID</strong> (MFI Drafter 2.0)
            or <strong>Run / Analysis ID</strong> (Price Bulletin and Seasonal
            Outlook).
          </li>
          <li>
            Include both the generated passage and the expected analytical
            statement when reporting narrative issues.
          </li>
        </ul>
        <h4>2. Structured Evaluation Survey</h4>
        <p>
          At the conclusion of each active evaluation cycle, testers complete a
          short holistic survey covering analytical accuracy, review effort,
          trust, and workflow fit.
        </p>
      </div>

      <div className="doc-section">
        <h3>Practical notes &amp; contacts</h3>
        <ul>
          <li>
            <strong>Centralized configuration:</strong> External data sources
            and model credentials are managed on the server; never paste API
            keys into prompts, comments, or forms.
          </li>
          <li>
            <strong>Durable URLs:</strong> Every MFI session, Price Bulletin
            run, and Seasonal Outlook analysis has a shareable URL that can be
            reopened safely.
          </li>
          <li>
            <strong>Technical support (access or startup issues):</strong>{" "}
            Duccio Piovani — <code>duccio.piovani@wfp.org</code>
          </li>
          <li>
            <strong>Testing coordination &amp; methodology questions:</strong>{" "}
            Myriam Nyamira — <code>miriam.nyamira@wfp.org</code>
          </li>
        </ul>
      </div>
    </article>
  );
}
