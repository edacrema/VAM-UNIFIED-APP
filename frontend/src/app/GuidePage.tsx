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
          Turns cached DataBridges monthly price series and configured food
          baskets into a verified, multilingual Market Price Bulletin through
          two-step scope validation and sequential section-by-section analyst
          review.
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
            sessions.
          </li>
          <li>
            <strong>
              Choose bulletin scope, reportable month &amp; modules:
            </strong>{" "}
            Select secondary basket inclusion, Admin1 regions, a complete
            reportable month (using <em>Refresh from DataBridges</em> when
            needed), report language (<code>auto</code>, English, French, or
            Spanish), currency, additional commodities, and optional modules
            (Exchange Rate, Fuel &amp; Energy, Livestock, Labour Market).
          </li>
          <li>
            <strong>Validate bulletin scope &amp; create session:</strong> Click{" "}
            <strong>Validate bulletin scope</strong> to run the Price Data Hard
            Gate, lock exact basket versions, and inspect module eligibility
            before clicking <strong>Create session</strong>.
          </li>
          <li>
            <strong>Review, rewrite, or confirm each section:</strong> After
            zero-LLM preparation freezes localized charts and ReliefWeb/Seerist
            context, review sections sequentially from{" "}
            <em>Commodity Analysis</em> and <em>Regional Highlights</em> through
            eligible modules to <em>Market Overview</em> and <em>Highlights</em>{" "}
            with inline <code>[S#]</code> citations and dependency tracking.
            Where Seerist commercial intelligence sources appear, note that full
            Seerist reports require a named organizational seat; non-seat
            analysts should request verification from a Seerist seat-holder—or
            remove/replace a Seerist-cited claim—only if needed and only when
            the same content cannot be verified from other sources.
          </li>
          <li>
            <strong>Assemble snapshot &amp; export DOCX:</strong> Click{" "}
            <strong>Assemble report</strong> to lock an immutable versioned
            snapshot, preview the full bulletin (including the{" "}
            <em>Basket Definitions</em> table and embedded charts), and download
            the verified <code>.docx</code> file.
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
            <strong>Confirm exact visible section</strong>. Where Seerist
            commercial intelligence sources are cited, full Seerist reports
            require a named organizational seat; non-seat analysts should seek
            verification from a Seerist seat-holder—or remove/replace a
            Seerist-cited claim—only if needed and only when the same content
            cannot be verified from other sources.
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
          Two-stage HITL 2.0 workflow that extracts structured evidence from
          uploaded seasonal climate forecast maps, freezes confirmed map signals
          into an immutable workspace, and provides full rich-text prose review,
          manual editing, AI rewrites, and three-format report export.
        </p>
        <ol>
          <li>
            <strong>Prepare an input package:</strong> Choose a region and
            report cutoff date. Inspect the live seasonal calendar modes and
            expected forecast map checklist.
          </li>
          <li>
            <strong>Upload forecast maps (1–12 images):</strong> Static PNG,
            JPEG, or WebP files (up to 30 MB each, 50 MB combined). Optional
            product categories are auto-suggested from filename prefixes; save
            all selected maps before starting extraction.
          </li>
          <li>
            <strong>Review &amp; refine map evidence (`V1..Vk`):</strong>{" "}
            Inspect extracted coverage, legends, signals, visual critique
            resolutions, and mechanical version diffs alongside each map. Submit
            iterative analyst feedback via <em>Revise evidence</em> until ready.
          </li>
          <li>
            <strong>Freeze the confirmed evidence workspace:</strong> Check the
            confirmation box and click{" "}
            <strong>Confirm &amp; freeze evidence workspace</strong> to seal
            verified map signals as clickable <code>[S1..Sn]</code> citations.
          </li>
          <li>
            <strong>Draft, edit &amp; rewrite report prose:</strong> Generate
            the initial report draft, then manually edit rich text and inline{" "}
            <code>[S#]</code> citations, request isolated AI rewrites, confirm,
            or reopen the section in the shared review workspace.
          </li>
          <li>
            <strong>Assemble &amp; export deliverables:</strong> Assemble the
            verified report snapshot to preview/copy Markdown (<code>.md</code>)
            and export <code>report.docx</code>,{" "}
            <code>report-with-maps.docx</code>, and <code>artifacts.zip</code>.
          </li>
        </ol>
      </section>
    </article>
  );
}
