export default function GuidePage({
  onNavigate,
}: {
  onNavigate: (to: string) => void;
}) {
  return (
    <article className="panel stack" aria-label="Service Instructions">
      <div>
        <span className="eyebrow">DOCUMENTATION</span>
        <h2>VAM LLM — How to Use the Tools</h2>
        <p>
          This application provides three AI-assisted report drafters for WFP
          VAM analysts. Each tool pairs deterministic quantitative preparation
          with traceable evidence and structured Word export.
        </p>
        <nav aria-label="Jump to a tool">
          <ul className="jump-list">
            <li>
              <a href="#guide-price-bulletin">1. Price Bulletin Drafter</a>
            </li>
            <li>
              <a href="#guide-mfi-drafter">
                2. MFI Drafter 2.0 (Human-in-the-Loop)
              </a>
            </li>
            <li>
              <a href="#guide-seasonal-outlook">3. Seasonal Outlook Drafter</a>
            </li>
          </ul>
        </nav>
      </div>

      <section id="guide-price-bulletin" className="doc-section">
        <div className="panel-heading">
          <h3>1. Price Bulletin Drafter (Market Monitor)</h3>
          <a
            href="/price-bulletin"
            className="button-link"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/price-bulletin");
            }}
          >
            Open tool
          </a>
        </div>
        <p>
          Generates a monthly Market Price Bulletin for a country from cached
          DataBridges price series, comparing current prices against 12-month
          trends andretrieved humanitarian/economic context.
        </p>
        <ol>
          <li>
            <strong>Select a country</strong> with active Price Cache data.
          </li>
          <li>
            <strong>Configure the Primary Food Basket (required):</strong> A
            blank primary name defaults to <code>MEB</code> (custom names
            require a short description). Choose National or Selected-Regions
            scope and publish positive commodity weights.
          </li>
          <li>
            <strong>Optionally configure a Second Basket:</strong> Maintains
            independent weights, scope, charts, and narrative statistics.
            Removing it archives the active version while preserving historical
            runs.
          </li>
          <li>
            <strong>
              Choose run-level secondary inclusion &amp; Admin1 regions:
            </strong>{" "}
            Selected-region baskets must overlap the chosen report regions.
          </li>
          <li>
            <strong>Select a reportable month:</strong> Requires complete price
            coverage across all included basket items. Use{" "}
            <em>Refresh from DataBridges</em> to check for newly published rows.
          </li>
          <li>
            <strong>
              Choose language, additional commodities &amp; optional modules:
            </strong>{" "}
            Supports English, French, and Spanish plus optional Exchange Rate,
            Fuel &amp; Energy, Livestock, and Labour Market modules.
          </li>
          <li>
            <strong>Run &amp; download:</strong> Track live node progress and
            retrieved tables/articles on the page, then download the{" "}
            <code>.docx</code> bulletin or inspect the inline preview and
            Red-Team QA flags.
          </li>
        </ol>
      </section>

      <section id="guide-mfi-drafter" className="doc-section">
        <div className="panel-heading">
          <h3>2. MFI Drafter 2.0 (Human-in-the-Loop)</h3>
          <a
            href="/mfi"
            className="button-link"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/mfi");
            }}
          >
            Open tool
          </a>
        </div>
        <p>
          Turns a DataBridges-processed MFI CSV into a verified Market
          Functionality Index report through sequential, section-by-section
          analyst review. No unconfirmed model prose ever enters the final
          document.
        </p>
        <ol>
          <li>
            <strong>Validate the processed MFI CSV:</strong> Select your CSV (up
            to 10 MiB) with valid <code>Adm0Name</code>, <code>StartDate</code>,
            and <code>EndDate</code> columns. Inspect the validated country,
            period, and market counts before creating a session.
          </li>
          <li>
            <strong>Create session &amp; freeze evidence:</strong> Deterministic
            dimension/market statistics, maps/charts, and ReliefWeb/Seerist
            articles are prepared in the background. If an external news source
            fails, explicitly choose <em>Retry failed sources</em> or{" "}
            <em>Continue with available evidence</em>.
          </li>
          <li>
            <strong>Start full sequential review (or a 2-unit slice):</strong>{" "}
            Drafts retained dimensions, selected markets, country context, and
            finally the executive summary in order.
          </li>
          <li>
            <strong>Edit, rewrite, or confirm each section:</strong> Use the
            rich-text editor with inline source citations (<code>[S1]</code>),
            inspect underlying figures and numerical tables in the right-hand
            evidence panel, request a targeted model rewrite with{" "}
            <em>What should change?</em>, or click{" "}
            <strong>Confirm exact visible section</strong>.
          </li>
          <li>
            <strong>Reopen &amp; dependency tracking:</strong> Reopening and
            modifying an earlier confirmed section automatically flags dependent
            downstream sections (such as the executive summary) for re-review.
          </li>
          <li>
            <strong>Assemble snapshot &amp; export DOCX:</strong> Once all
            sections are confirmed, click <strong>Assemble report</strong> to
            lock an immutable versioned snapshot, preview the full document, and
            download its exact <code>.docx</code> file (assembly and export make
            zero LLM calls).
          </li>
        </ol>
      </section>

      <section id="guide-seasonal-outlook" className="doc-section">
        <div className="panel-heading">
          <h3>3. Seasonal Outlook Drafter</h3>
          <a
            href="/seasonal-outlook"
            className="button-link"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/seasonal-outlook");
            }}
          >
            Open tool
          </a>
        </div>
        <p>
          Extracts structured evidence from uploaded seasonal climate forecast
          maps, pauses for side-by-side analyst verification, and drafts a
          traceable Seasonal Outlook report only from your confirmed evidence
          version.
        </p>
        <ol>
          <li>
            <strong>Prepare an input package:</strong> Choose a region and
            report cutoff date. Inspect the expected seasonal calendar and
            product checklist.
          </li>
          <li>
            <strong>Upload forecast maps (1–12 images):</strong> Static PNG,
            JPEG, or WebP files (up to 30 MB each, 50 MB combined). Optional
            product categories are suggested from filename prefixes; save all
            selected maps before starting extraction.
          </li>
          <li>
            <strong>Extract &amp; inspect evidence side by side:</strong>{" "}
            Compare each original map against the extracted legend, coverage,
            signals, and limitations. Compare versions mechanically whenever
            revisions exist.
          </li>
          <li>
            <strong>Revise or confirm:</strong> Submit analyst comments via{" "}
            <em>Revise evidence</em> to generate a new version, or check the
            confirmation box and click{" "}
            <strong>Confirm evidence and draft report</strong>.
          </li>
          <li>
            <strong>Download Word &amp; audit ZIP:</strong> Collect the Word
            report (with or without map appendix) and the complete audit ZIP
            from the <em>Report and downloads</em> tab.
          </li>
        </ol>
      </section>
    </article>
  );
}
