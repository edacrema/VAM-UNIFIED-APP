import {
  type Health,
  type MarketMonitorHealth,
  type SeasonalServiceSummary,
} from "../api/client";

export default function HubPage({
  mfiHealth,
  mfiError,
  mmHealth,
  mmError,
  seasonalInfo,
  seasonalError,
  onNavigate,
}: {
  mfiHealth: Health | null;
  mfiError: string;
  mmHealth: MarketMonitorHealth | null;
  mmError: string;
  seasonalInfo: SeasonalServiceSummary | null;
  seasonalError: string;
  onNavigate: (to: string) => void;
}) {
  return (
    <div className="stack">
      <section className="notice" aria-label="Onboarding banner">
        <strong>Tester Onboarding</strong>
        <p>
          New to the VAM LLM drafting workspace? Review the onboarding checklist
          and feedback guidelines before starting your first report.
        </p>
        <div className="actions">
          <a
            href="/onboarding"
            className="button-link primary"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/onboarding");
            }}
          >
            Open Tester Onboarding
          </a>
          <a
            href="/guide"
            className="button-link"
            onClick={(e) => {
              e.preventDefault();
              onNavigate("/guide");
            }}
          >
            How to use the tools
          </a>
        </div>
      </section>

      <section aria-label="Available report drafters">
        <div className="hub-grid">
          <article className="panel service-card">
            <div>
              <div className="panel-heading">
                <span className="eyebrow">HUMAN IN THE LOOP</span>
                <span
                  className={`badge ${mmHealth ? "badge-ready" : mmError ? "badge-warn" : "badge-muted"}`}
                >
                  {mmHealth
                    ? mmHealth.runtime_mode
                      ? `Ready · ${mmHealth.runtime_mode} mode`
                      : "Available"
                    : mmError
                      ? "Unavailable"
                      : "Checking…"}
                </span>
              </div>
              <h2>Price Bulletin Drafter</h2>
              <p>
                Configure country primary and secondary food baskets, validate
                reportable months and bulletin scope, freeze deterministic price
                statistics, localized charts, and retrieved context, review
                every section sequentially, and export snapshot-bound Word
                bulletins.
              </p>
            </div>
            <div className="actions">
              <a
                href="/price-bulletin"
                className="button-link primary"
                onClick={(e) => {
                  e.preventDefault();
                  onNavigate("/price-bulletin");
                }}
              >
                Open Price Bulletin Drafter
              </a>
            </div>
          </article>

          <article className="panel service-card">
            <div>
              <div className="panel-heading">
                <span className="eyebrow">HUMAN IN THE LOOP</span>
                <span
                  className={`badge ${mfiHealth ? "badge-ready" : mfiError ? "badge-warn" : "badge-muted"}`}
                >
                  {mfiHealth
                    ? `Ready · ${mfiHealth.runtime_mode} mode`
                    : mfiError
                      ? "Unavailable"
                      : "Checking…"}
                </span>
              </div>
              <h2>MFI Drafter 2.0</h2>
              <p>
                Validate processed MFI survey CSVs, freeze deterministic
                profiles, charts and retrieved context, review and edit every
                section sequentially with citation integrity, and export DOCX
                reports from immutable confirmed snapshots.
              </p>
            </div>
            <div className="actions">
              <a
                href="/mfi"
                className="button-link primary"
                onClick={(e) => {
                  e.preventDefault();
                  onNavigate("/mfi");
                }}
              >
                Open MFI Drafter 2.0
              </a>
            </div>
          </article>

          <article className="panel service-card">
            <div>
              <div className="panel-heading">
                <span className="eyebrow">CLIMATE &amp; FOOD SECURITY</span>
                <span
                  className={`badge ${seasonalInfo?.enabled ? "badge-ready" : seasonalInfo ? "badge-muted" : seasonalError ? "badge-warn" : "badge-muted"}`}
                >
                  {seasonalInfo
                    ? seasonalInfo.enabled
                      ? "Ready"
                      : "History / Read-only"
                    : seasonalError
                      ? "Unavailable"
                      : "Checking…"}
                </span>
              </div>
              <h2>Seasonal Outlook Drafter</h2>
              <p>
                Upload regional climate forecast maps, inspect structured
                evidence side by side with the original figures, request
                targeted revisions or confirm an exact evidence version, and
                export the drafted Seasonal Outlook with a full audit archive.
              </p>
            </div>
            <div className="actions">
              <a
                href="/seasonal-outlook"
                className="button-link primary"
                onClick={(e) => {
                  e.preventDefault();
                  onNavigate("/seasonal-outlook");
                }}
              >
                Open Seasonal Outlook Drafter
              </a>
            </div>
          </article>
        </div>
      </section>
    </div>
  );
}
