import { useEffect, useMemo, useRef, useState } from "react";
import DocxDeliveryCard from "../../shared-ui/DocxDeliveryCard";
import LiveOutputsPanel from "../../shared-ui/LiveOutputsPanel";
import LlmDiagnosticsPanel from "../../shared-ui/LlmDiagnosticsPanel";
import ReportBlocksViewer from "../../shared-ui/ReportBlocksViewer";
import {
  exportMarketMonitorDocx,
  getCacheStatus,
  getCountries,
  getCountryBaskets,
  getCountryMetadata,
  getMarketMonitorResult,
  getMarketMonitorStatus,
  getReportableMonths,
  refreshReportableMonths,
  startMarketMonitorRun,
} from "./api";
import BasketCard from "./BasketCard";
import {
  additionalCommodityIds,
  basketDefinitionTableDisplay,
  commodityCatalog,
  lockedCommodityIds,
  runCommodityNames,
  sanitizeSelectedCommodityIds,
  scopeOverlapErrors,
} from "./basketUi";
import { LANGUAGE_NAMES, tUi } from "./i18n";
import type {
  BasketConfiguration,
  CacheStatus,
  CountryMetadata,
  CountryOption,
  MarketMonitorResult,
  ReportableMonthsResponse,
  RunStatusResponse,
} from "./types";

const MODULE_OPTIONS = [
  { id: "exchange_rate", label: "Exchange rate" },
  { id: "fuel_energy", label: "Fuel & energy" },
  { id: "livestock_animal_products", label: "Livestock & animal products" },
  { id: "labour_market", label: "Labour market" },
];

const RUN_ENDED = new Set(["completed", "failed", "interrupted"]);

function initialRunFromUrl(): string | null {
  const params = new URLSearchParams(window.location.search);
  return params.get("run") || params.get("mm_run") || null;
}

function setUrlRunParam(runId: string | null) {
  const url = new URL(window.location.href);
  if (runId) url.searchParams.set("run", runId);
  else url.searchParams.delete("run");
  url.searchParams.delete("mm_run");
  window.history.replaceState({}, "", url.pathname + url.search);
}

export default function PriceBulletinWorkspace() {
  const [cacheStatus, setCacheStatus] = useState<CacheStatus | null>(null);
  const [countries, setCountries] = useState<CountryOption[]>([]);
  const [loadingInit, setLoadingInit] = useState(true);
  const [initError, setInitError] = useState("");

  const [country, setCountry] = useState("");
  const [metadata, setMetadata] = useState<CountryMetadata | null>(null);
  const [baskets, setBaskets] = useState<BasketConfiguration | null>(null);
  const [flash, setFlash] = useState("");

  const [includeSecondary, setIncludeSecondary] = useState(true);
  const [selectedRegions, setSelectedRegions] = useState<string[]>([]);
  const [reportability, setReportability] =
    useState<ReportableMonthsResponse | null>(null);
  const [reportabilityError, setReportabilityError] = useState("");
  const [refreshBusy, setRefreshBusy] = useState(false);
  const [refreshFeedback, setRefreshFeedback] = useState<{
    kind: "notice" | "warn";
    message: string;
  } | null>(null);

  const [timePeriod, setTimePeriod] = useState("");
  const [language, setLanguage] = useState("auto");
  const [additionalIds, setAdditionalIds] = useState<number[]>([]);
  const [currencyCode, setCurrencyCode] = useState("USD");
  const [enabledModules, setEnabledModules] = useState<string[]>([]);
  const [previousReportText, setPreviousReportText] = useState("");
  const [formErrors, setFormErrors] = useState<string[]>([]);
  const [submitting, setSubmitting] = useState(false);

  const [activeRunId, setActiveRunId] = useState<string | null>(() =>
    initialRunFromUrl(),
  );
  const [runStatus, setRunStatus] = useState<RunStatusResponse | null>(null);
  const [result, setResult] = useState<MarketMonitorResult | null>(null);
  const [completedRunId, setCompletedRunId] = useState<string | null>(null);
  const [reloadTick, setReloadTick] = useState(0);

  const lastCacheVersion = useRef<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    setLoadingInit(true);
    setInitError("");
    Promise.all([
      getCacheStatus(controller.signal),
      getCountries(controller.signal),
    ])
      .then(([statusResp, countriesResp]) => {
        setCacheStatus(statusResp);
        lastCacheVersion.current = statusResp.active_version_id ?? null;
        const available = (countriesResp.countries ?? []).filter(
          (c) => c.has_data && typeof c.name === "string",
        );
        setCountries(available);
        if (available.length > 0) {
          setCountry((prev) => prev || available[0].name);
        }
        setLoadingInit(false);
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) {
          setInitError(String(err));
          setLoadingInit(false);
        }
      });
    return () => controller.abort();
  }, [reloadTick]);

  // Load country metadata and baskets whenever country or reloadTick changes
  useEffect(() => {
    if (!country) return;
    const controller = new AbortController();
    setFormErrors([]);
    setRefreshFeedback(null);
    Promise.all([
      getCountryMetadata(country, controller.signal),
      getCountryBaskets(country, controller.signal),
    ])
      .then(([meta, basketCfg]) => {
        setMetadata(meta);
        setBaskets(basketCfg);
        const allRegs = (meta.regions ?? []).filter(
          (r): r is string => typeof r === "string",
        );
        setSelectedRegions(allRegs);
        const countryInfo = countries.find((c) => c.name === country);
        setCurrencyCode(countryInfo?.currency_code || "USD");

        const secondEnabled = basketCfg.second_basket_enabled ?? true;
        const hasSecond = secondEnabled && Boolean(basketCfg.secondary);
        setIncludeSecondary(hasSecond);

        const catalog = commodityCatalog(meta.commodities);
        const included = [
          basketCfg.primary,
          hasSecond ? basketCfg.secondary : null,
        ];
        const locked = lockedCommodityIds(...included);
        const allowedAdd = additionalCommodityIds(meta.commodities, locked);
        const defaultSet = new Set(
          (meta.default_commodities ?? []).map((n) => n.trim().toLowerCase()),
        );
        setAdditionalIds(
          allowedAdd.filter((id) =>
            defaultSet.has((catalog.get(id)?.name ?? "").trim().toLowerCase()),
          ),
        );
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) setFormErrors([String(err)]);
      });
    return () => controller.abort();
  }, [country, reloadTick]);

  const activePrimary = baskets?.primary ?? null;
  const secondBasketEnabled = baskets?.second_basket_enabled ?? true;
  const activeSecondary = secondBasketEnabled
    ? (baskets?.secondary ?? null)
    : null;
  const effectiveIncludeSecondary = Boolean(
    activeSecondary && includeSecondary,
  );

  const includedBaskets = useMemo(
    () => [
      activePrimary,
      ...(effectiveIncludeSecondary && activeSecondary
        ? [activeSecondary]
        : []),
    ],
    [activePrimary, effectiveIncludeSecondary, activeSecondary],
  );

  const catalog = useMemo(
    () => commodityCatalog(metadata?.commodities),
    [metadata],
  );
  const lockedIds = useMemo(
    () => lockedCommodityIds(...includedBaskets),
    [includedBaskets],
  );
  const additionalOptions = useMemo(
    () => additionalCommodityIds(metadata?.commodities, lockedIds),
    [metadata, lockedIds],
  );

  useEffect(() => {
    setAdditionalIds((prev) =>
      sanitizeSelectedCommodityIds(prev, additionalOptions),
    );
  }, [additionalOptions]);

  const lockedNames = useMemo(
    () =>
      runCommodityNames(metadata?.commodities, {
        includedBaskets,
        additionalIds: [],
      }),
    [metadata, includedBaskets],
  );

  // Fetch reportable months whenever basket selection or selectedRegions change
  useEffect(() => {
    if (!country || !activePrimary) {
      setReportability(null);
      setTimePeriod("");
      return;
    }
    const controller = new AbortController();
    setReportabilityError("");
    getReportableMonths(
      country,
      {
        primary_basket_version_id: activePrimary.basket_version_id,
        include_secondary_basket: effectiveIncludeSecondary,
        secondary_basket_version_id:
          effectiveIncludeSecondary && activeSecondary
            ? activeSecondary.basket_version_id
            : null,
        admin1_list: selectedRegions,
      },
      controller.signal,
    )
      .then((resp) => {
        setReportability(resp);
        const months = resp.reportable_months ?? [];
        const preferred = resp.latest_reportable_month;
        setTimePeriod((prev) =>
          prev && months.includes(prev)
            ? prev
            : preferred && months.includes(preferred)
              ? preferred
              : (months[0] ?? ""),
        );
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) {
          setReportability(null);
          setReportabilityError(String(err));
        }
      });
    return () => controller.abort();
  }, [
    country,
    activePrimary?.basket_version_id,
    activeSecondary?.basket_version_id,
    effectiveIncludeSecondary,
    selectedRegions.join("|"),
  ]);

  // Follow active run via 2s polling
  useEffect(() => {
    if (!activeRunId) return;
    let alive = true;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const controller = new AbortController();

    async function poll() {
      if (!activeRunId) return;
      try {
        const status = await getMarketMonitorStatus(
          activeRunId,
          controller.signal,
        );
        if (!alive) return;
        setRunStatus(status);
        if (!RUN_ENDED.has(status.status)) {
          timer = setTimeout(() => void poll(), 2000);
          return;
        }
        if (status.status === "completed") {
          const finalResult = await getMarketMonitorResult(
            activeRunId,
            controller.signal,
          );
          if (!alive) return;
          setResult(finalResult);
          setCompletedRunId(activeRunId);
        }
        setActiveRunId(null);
        // Next report iteration resets secondary inclusion to default true
        if (activeSecondary) setIncludeSecondary(true);
      } catch (err) {
        if (!alive || controller.signal.aborted) return;
        setFormErrors([String(err)]);
        timer = setTimeout(() => void poll(), 3000);
      }
    }

    void poll();
    return () => {
      alive = false;
      controller.abort();
      if (timer) clearTimeout(timer);
    };
  }, [activeRunId]);

  async function handleBasketChanged(message: string) {
    setFlash(message);
    const updated = await getCountryBaskets(country);
    setBaskets(updated);
    if (updated.secondary && (updated.second_basket_enabled ?? true)) {
      setIncludeSecondary(true);
    }
  }

  async function handleRefreshDatabridges() {
    if (!country || !activePrimary) return;
    setRefreshBusy(true);
    setRefreshFeedback(null);
    const selection = {
      primary_basket_version_id: activePrimary.basket_version_id,
      include_secondary_basket: effectiveIncludeSecondary,
      secondary_basket_version_id:
        effectiveIncludeSecondary && activeSecondary
          ? activeSecondary.basket_version_id
          : null,
      admin1_list: selectedRegions,
    };
    try {
      const refreshRes = await refreshReportableMonths(country, selection);
      const monthsRes = await getReportableMonths(country, selection);
      setReportability(monthsRes);
      if (
        monthsRes.latest_reportable_month &&
        monthsRes.reportable_months.includes(monthsRes.latest_reportable_month)
      ) {
        setTimePeriod(monthsRes.latest_reportable_month);
      }
      if (refreshRes.status === "updated") {
        setRefreshFeedback({
          kind: "notice",
          message: `DataBridges refresh succeeded: ${refreshRes.rows_saved ?? 0} new price rows were added.`,
        });
        setReloadTick((t) => t + 1);
      } else if (refreshRes.status === "no_update") {
        setRefreshFeedback({
          kind: "notice",
          message: "DataBridges refresh succeeded but found nothing new.",
        });
      } else {
        setRefreshFeedback({
          kind: "warn",
          message: "DataBridges refresh failed. Please try again later.",
        });
      }
    } catch {
      setRefreshFeedback({
        kind: "warn",
        message: "DataBridges refresh failed. Please try again later.",
      });
    } finally {
      setRefreshBusy(false);
    }
  }

  async function handleRunSubmit(e: React.FormEvent) {
    e.preventDefault();
    if (!country || !activePrimary || !metadata) return;
    setFlash("");
    const overlapErrs = scopeOverlapErrors(includedBaskets, {
      reportRegions: selectedRegions,
      availableRegions: metadata.regions ?? [],
    });
    if (overlapErrs.length > 0) {
      setFormErrors(overlapErrs);
      return;
    }
    setFormErrors([]);
    setSubmitting(true);
    try {
      const commodityList = runCommodityNames(metadata.commodities, {
        includedBaskets,
        additionalIds,
      });
      const started = await startMarketMonitorRun({
        country,
        time_period: timePeriod,
        language,
        commodity_list: commodityList,
        admin1_list: selectedRegions,
        currency_code: currencyCode,
        enabled_modules: enabledModules,
        previous_report_text: previousReportText,
        use_mock_data: false,
        primary_basket_version_id: activePrimary.basket_version_id,
        include_secondary_basket: effectiveIncludeSecondary,
        secondary_basket_version_id:
          effectiveIncludeSecondary && activeSecondary
            ? activeSecondary.basket_version_id
            : null,
      });
      setResult(null);
      setCompletedRunId(null);
      setRunStatus({
        run_id: started.run_id,
        status: "pending",
        progress_pct: 0,
      });
      setUrlRunParam(started.run_id);
      setActiveRunId(started.run_id);
    } catch (err) {
      // Rejected submission preserves current includeSecondary choice
      setFormErrors([String(err)]);
    } finally {
      setSubmitting(false);
    }
  }

  if (loadingInit) {
    return (
      <section className="panel">
        <p role="status">Loading Price Cache status and supported countries…</p>
      </section>
    );
  }

  if (initError) {
    return (
      <section className="panel">
        <p role="alert">Could not reach Market Monitor backend: {initError}</p>
      </section>
    );
  }

  if (!cacheStatus?.has_active_cache || countries.length === 0) {
    return (
      <section className="panel">
        <div className="warning-box">
          No active Price Cache data is currently available. Populate or refresh
          the Price Cache before generating a bulletin.
        </div>
      </section>
    );
  }

  const months = reportability?.reportable_months ?? [];
  const latestPrimary = reportability?.latest_primary_reportable_month;
  const latestJoint = reportability?.latest_joint_reportable_month;
  const latestCached = reportability?.latest_cached_month;
  const latestReportable = reportability?.latest_reportable_month;
  const showRollbackNotice =
    effectiveIncludeSecondary &&
    activeSecondary &&
    latestPrimary &&
    (!latestJoint || latestJoint < latestPrimary);

  const resultLang = result?.language || "en";

  return (
    <div className="stack">
      <section className="panel stack" aria-label="Country selection">
        <div className="field" style={{ maxWidth: 420 }}>
          <label htmlFor="mm-country">Country</label>
          <select
            id="mm-country"
            value={country}
            onChange={(e) => setCountry(e.target.value)}
          >
            {countries.map((c) => (
              <option key={c.name} value={c.name}>
                {c.name}
              </option>
            ))}
          </select>
        </div>
        {flash && (
          <div className="notice" role="status">
            {flash}
          </div>
        )}
      </section>

      {metadata && baskets && (
        <>
          <BasketCard
            role="primary"
            country={country}
            basket={activePrimary}
            rawCommodities={metadata.commodities}
            regions={metadata.regions}
            onChanged={handleBasketChanged}
          />

          {secondBasketEnabled ? (
            <BasketCard
              role="secondary"
              country={country}
              basket={activeSecondary}
              rawCommodities={metadata.commodities}
              regions={metadata.regions}
              onChanged={handleBasketChanged}
            />
          ) : (
            <div className="notice">
              Second-basket configuration and selection are temporarily
              disabled. Primary-only reports remain available.
            </div>
          )}

          <section
            className="panel stack"
            aria-label="Report scope and generation"
          >
            <h3>Report scope &amp; reportable months</h3>

            {activeSecondary && (
              <div>
                <label className="checkbox-inline">
                  <input
                    type="checkbox"
                    checked={includeSecondary}
                    onChange={(e) => setIncludeSecondary(e.target.checked)}
                  />
                  Include {activeSecondary.basket_name || "second basket"} in
                  this report
                </label>
                {effectiveIncludeSecondary && (
                  <div className="notice">
                    The second basket is calculated independently and recorded
                    with immutable coverage statistics. Scope-specific
                    second-basket charts are included; basket-aware narrative
                    checks keep roles and scopes distinct without directly
                    comparing absolute costs.
                  </div>
                )}
              </div>
            )}

            <div className="field">
              <span className="field-label">Regions (Admin1)</span>
              <p className="field-hint">
                Run regions are independent from each basket&apos;s configured
                scope and affect regional-basket eligibility.
              </p>
              <div
                className="chip-selector"
                role="group"
                aria-label="Regions (Admin1)"
              >
                {(metadata.regions ?? []).map((reg) => {
                  const checked = selectedRegions.includes(reg);
                  return (
                    <label
                      key={reg}
                      className={`chip-option ${checked ? "selected" : ""}`}
                    >
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={(e) =>
                          setSelectedRegions((prev) =>
                            e.target.checked
                              ? [...prev, reg]
                              : prev.filter((item) => item !== reg),
                          )
                        }
                      />
                      {reg}
                    </label>
                  );
                })}
              </div>
            </div>

            {showRollbackNotice && (
              <div className="notice">
                The selected basket has incomplete prices for newer months.
                Including {activeSecondary?.basket_name || "the second basket"}{" "}
                changes the latest reportable month from {latestPrimary} to{" "}
                {latestJoint || "no jointly reportable month"}.
              </div>
            )}

            {latestCached &&
              latestReportable &&
              latestCached > latestReportable && (
                <div className="notice">
                  The selected basket has incomplete prices for newer months.
                  The latest reportable month is {latestReportable}; the latest
                  available price month is {latestCached}.
                </div>
              )}

            <div className="actions">
              <button
                type="button"
                disabled={!activePrimary || refreshBusy}
                onClick={() => void handleRefreshDatabridges()}
              >
                {refreshBusy
                  ? "Refreshing from DataBridges…"
                  : "Refresh from DataBridges"}
              </button>
              {reportability && (
                <span className="field-hint" style={{ alignSelf: "center" }}>
                  Latest reportable month:{" "}
                  {reportability.latest_reportable_month || "n/a"} | Latest
                  available price month:{" "}
                  {reportability.latest_cached_month || "n/a"}
                </span>
              )}
            </div>

            {refreshFeedback && (
              <div
                className={
                  refreshFeedback.kind === "warn" ? "warning-box" : "notice"
                }
                role="status"
              >
                {refreshFeedback.message}
              </div>
            )}

            {!activePrimary ? (
              <div className="notice">
                Report generation is disabled until the primary food basket is
                published.
              </div>
            ) : months.length === 0 ? (
              <div className="warning-box">
                <p>
                  No reportable month is available. Try refreshing from
                  DataBridges or check the basket data coverage.
                </p>
                {reportabilityError && (
                  <p className="field-hint">Details: {reportabilityError}</p>
                )}
              </div>
            ) : (
              <form className="stack" onSubmit={(e) => void handleRunSubmit(e)}>
                <div className="form-grid">
                  <div className="field">
                    <label htmlFor="mm-time-period">
                      Time Period (YYYY-MM)
                    </label>
                    <select
                      id="mm-time-period"
                      value={timePeriod}
                      onChange={(e) => setTimePeriod(e.target.value)}
                    >
                      {months.map((m) => (
                        <option key={m} value={m}>
                          {m}
                        </option>
                      ))}
                    </select>
                  </div>

                  <div className="field">
                    <label htmlFor="mm-language">
                      {tUi("en", "ui.language")}
                    </label>
                    <select
                      id="mm-language"
                      value={language}
                      onChange={(e) => setLanguage(e.target.value)}
                    >
                      {(["auto", "en", "fr", "es"] as const).map((code) => (
                        <option key={code} value={code}>
                          {tUi("en", `ui.language.${code}`)}
                        </option>
                      ))}
                    </select>
                  </div>

                  <div className="field">
                    <label htmlFor="mm-currency">Currency Code</label>
                    <input
                      id="mm-currency"
                      value={currencyCode}
                      onChange={(e) => setCurrencyCode(e.target.value)}
                    />
                  </div>
                </div>

                {lockedNames.length > 0 && (
                  <p className="field-hint">
                    Included basket commodities are locked into this run:{" "}
                    {lockedNames.join(", ")}
                  </p>
                )}

                <div className="field">
                  <span className="field-label">Additional commodities</span>
                  <div
                    className="chip-selector"
                    role="group"
                    aria-label="Additional commodities"
                  >
                    {additionalOptions.length === 0 && (
                      <span className="field-hint">
                        All priced commodities belong to the active basket(s).
                      </span>
                    )}
                    {additionalOptions.map((id) => {
                      const checked = additionalIds.includes(id);
                      const name = catalog.get(id)?.name || String(id);
                      return (
                        <label
                          key={id}
                          className={`chip-option ${checked ? "selected" : ""}`}
                        >
                          <input
                            type="checkbox"
                            checked={checked}
                            onChange={(e) =>
                              setAdditionalIds((prev) =>
                                e.target.checked
                                  ? [...prev, id]
                                  : prev.filter((x) => x !== id),
                              )
                            }
                          />
                          {name}
                        </label>
                      );
                    })}
                  </div>
                </div>

                <div className="field">
                  <span className="field-label">Enabled Modules</span>
                  <div
                    className="chip-selector"
                    role="group"
                    aria-label="Enabled Modules"
                  >
                    {MODULE_OPTIONS.map((mod) => {
                      const checked = enabledModules.includes(mod.id);
                      return (
                        <label
                          key={mod.id}
                          className={`chip-option ${checked ? "selected" : ""}`}
                        >
                          <input
                            type="checkbox"
                            checked={checked}
                            onChange={(e) =>
                              setEnabledModules((prev) =>
                                e.target.checked
                                  ? [...prev, mod.id]
                                  : prev.filter((x) => x !== mod.id),
                              )
                            }
                          />
                          {mod.label}
                        </label>
                      );
                    })}
                  </div>
                </div>

                <div className="field">
                  <label htmlFor="mm-prev-report">
                    Previous Report Text (optional)
                  </label>
                  <textarea
                    id="mm-prev-report"
                    value={previousReportText}
                    onChange={(e) => setPreviousReportText(e.target.value)}
                  />
                </div>

                {formErrors.map((err, idx) => (
                  <p key={idx} role="alert">
                    {err}
                  </p>
                ))}

                <div className="actions">
                  <button
                    type="submit"
                    className="primary"
                    disabled={submitting || Boolean(activeRunId)}
                  >
                    {submitting ? "Starting…" : "Run"}
                  </button>
                </div>
              </form>
            )}
          </section>
        </>
      )}

      {runStatus &&
        (activeRunId || (runStatus.status !== "completed" && !result)) && (
          <section className="panel stack" aria-label="Report run progress">
            <div className="metrics-row">
              <div className="metric-box">
                <small>Status</small>
                <strong>{runStatus.status}</strong>
              </div>
              <div className="metric-box">
                <small>Node</small>
                <strong>{runStatus.current_node || "—"}</strong>
              </div>
              <div className="metric-box">
                <small>Progress</small>
                <strong>
                  {Math.min(Math.max(runStatus.progress_pct ?? 0, 0), 100)}%
                </strong>
              </div>
            </div>
            <div className="progress-track">
              <div
                className="progress-fill"
                style={{
                  width: `${Math.min(Math.max(runStatus.progress_pct ?? 0, 0), 100)}%`,
                }}
              />
            </div>
            {runStatus.error && <p role="alert">{runStatus.error}</p>}
            {Array.isArray(runStatus.warnings) &&
              runStatus.warnings.length > 0 && (
                <details>
                  <summary>Warnings ({runStatus.warnings.length})</summary>
                  <ul>
                    {runStatus.warnings.map((w, idx) => (
                      <li key={idx}>{w}</li>
                    ))}
                  </ul>
                </details>
              )}
            <LlmDiagnosticsPanel
              diagnostics={runStatus.metadata?.llm_diagnostics}
              live={Boolean(activeRunId)}
            />
            <LiveOutputsPanel
              liveOutputs={runStatus.metadata?.live_outputs}
              enableDownloads={!activeRunId}
            />
          </section>
        )}

      {result && completedRunId && (
        <DocxDeliveryCard
          runId={completedRunId}
          fileName={`market-monitor-${completedRunId}.docx`}
          fetchDocx={() => exportMarketMonitorDocx(completedRunId)}
          labels={{
            ready: tUi(resultLang, "ui.report_ready"),
            readyCaption: tUi(resultLang, "ui.report_ready_caption"),
            preparing: tUi(resultLang, "ui.preparing_docx"),
            download: tUi(resultLang, "ui.download_report"),
            view: tUi(resultLang, "ui.view_report"),
            hide: tUi(resultLang, "ui.hide_report"),
            technical: tUi(resultLang, "ui.technical_details"),
            exportError: tUi(resultLang, "ui.export_error"),
            retry: tUi(resultLang, "ui.retry_export"),
          }}
          renderPreview={() => (
            <ReportBlocksViewer
              blocks={result.report_blocks}
              visualizations={result.visualizations}
              tableRenderers={{
                basket_definitions: (meta) => {
                  const table = basketDefinitionTableDisplay(meta);
                  if (!table) return <pre>{JSON.stringify(meta, null, 2)}</pre>;
                  return (
                    <div className="data-table-wrap">
                      <table className="data-table">
                        <thead>
                          <tr>
                            {table.headers.map((h, i) => (
                              <th key={i}>{h}</th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {table.rows.map((r, rIdx) => (
                            <tr key={rIdx}>
                              {r.map((c, cIdx) => (
                                <td key={cIdx}>{c}</td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  );
                },
              }}
            />
          )}
          renderTechnicalDetails={() => (
            <div className="stack">
              <div className="metrics-row">
                <div className="metric-box">
                  <small>Run ID</small>
                  <strong>{completedRunId}</strong>
                </div>
                <div className="metric-box">
                  <small>Country</small>
                  <strong>{result.country}</strong>
                </div>
                <div className="metric-box">
                  <small>Time period</small>
                  <strong>{result.time_period}</strong>
                </div>
                <div className="metric-box">
                  <small>Language</small>
                  <strong>{LANGUAGE_NAMES[resultLang] || resultLang}</strong>
                </div>
              </div>
              <LlmDiagnosticsPanel diagnostics={result.llm_diagnostics} />
              {Array.isArray(result.warnings) && result.warnings.length > 0 && (
                <div>
                  <h4>{tUi(resultLang, "ui.warnings")}</h4>
                  {result.warnings.map((w, idx) => (
                    <div key={idx} className="warning-box">
                      {w}
                    </div>
                  ))}
                </div>
              )}
              {result.qa_review?.flags && result.qa_review.flags.length > 0 && (
                <div>
                  <h4>{tUi(resultLang, "ui.qa_review")}</h4>
                  <p className="field-hint">
                    Status: {result.qa_review.status || "recorded"} · Correction
                    attempts: {result.qa_review.correction_attempts ?? 0}
                  </p>
                  {result.qa_review.flags.map((flag, idx) => (
                    <div key={idx} className="warning-box">
                      [{flag.section || "GLOBAL"} · {flag.severity || "medium"}]{" "}
                      {flag.details || flag.claim || ""}
                    </div>
                  ))}
                </div>
              )}
              {result.data_statistics && (
                <details>
                  <summary>{tUi(resultLang, "ui.data_statistics")}</summary>
                  <pre>{JSON.stringify(result.data_statistics, null, 2)}</pre>
                </details>
              )}
            </div>
          )}
        />
      )}
    </div>
  );
}
