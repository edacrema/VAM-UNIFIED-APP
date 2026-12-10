import { useEffect, useMemo, useState } from "react";
import HitlSessionView from "../../shared-hitl/HitlSessionView";
import {
  createBulletinSession,
  getCacheStatus,
  getCountries,
  getCountryBaskets,
  getCountryMetadata,
  getReportableMonths,
  listBulletinSessions,
  mbWorkspaceClient,
  refreshReportableMonths,
  requestId,
  validateBulletinScope,
} from "./api";
import BasketCard from "./BasketCard";
import {
  additionalCommodityIds,
  commodityCatalog,
  lockedCommodityIds,
  runCommodityNames,
  sanitizeSelectedCommodityIds,
  scopeOverlapErrors,
} from "./basketUi";
import { LANGUAGE_NAMES, tUi } from "./i18n";
import {
  buildScopeDraftKey,
  resolveCurrentScopePreview,
  type ScopeDraftInputs,
  type ValidatedScopeState,
} from "./scopeValidation";
import type {
  BasketConfiguration,
  CacheStatus,
  CountryMetadata,
  CountryOption,
  LockedBasketPreview,
  OptionalModuleId,
  ReportSession,
  ReportableMonthsResponse,
  RequestedLanguage,
} from "./types";

const MODULE_OPTIONS: ReadonlyArray<{
  id: OptionalModuleId;
  label: string;
}> = [
  { id: "exchange_rate", label: "Exchange rate" },
  { id: "fuel_energy", label: "Fuel & energy" },
  { id: "livestock_animal_products", label: "Livestock & animal products" },
  { id: "labour_market", label: "Labour market" },
];

const MODULE_LABELS: Record<string, string> = Object.fromEntries(
  MODULE_OPTIONS.map((m) => [m.id, m.label]),
);

const MB_REPORT_BLOCKING_REASONS: Record<string, string> = {
  report_unit_not_current:
    "Some sections need review. Confirm them and review the refreshed Highlights.",
  report_summary_not_current:
    "Review and confirm Highlights against the current report body.",
  assembly_retry_required:
    "A previous report assembly attempt failed. Retry report assembly above.",
};

const MB_PREPARATION_OPTIONS = {
  stageLabels: { analysis: "Data & statistical analysis" } as const,
  analysisActiveMessage:
    "Analyzing monthly price series, food basket costs, and module coverage…",
  analysisFailedMessage:
    "Data & statistical analysis stopped due to an operation failure. Retry the failed operation below.",
};

function formatLockedBasketScope(basket: LockedBasketPreview): string {
  if (basket.scope_type === "selected_regions") {
    const regs =
      basket.applicable_regions.length > 0
        ? basket.applicable_regions
        : basket.configured_regions;
    return `Selected regions (${regs.join(", ") || "none"})`;
  }
  return "National";
}

export default function PriceBulletinWorkspace({
  sessionIdFromPath = null,
  onNavigate = (to: string) => location.assign(to),
  onDirtyChange,
}: {
  sessionIdFromPath?: string | null;
  onNavigate?: (to: string) => void;
  onDirtyChange?: (dirty: boolean) => void;
} = {}) {
  const [cacheStatus, setCacheStatus] = useState<CacheStatus | null>(null);
  const [countries, setCountries] = useState<CountryOption[]>([]);
  const [loadingInit, setLoadingInit] = useState(!sessionIdFromPath);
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
  const [language, setLanguage] = useState<RequestedLanguage>("auto");
  const [additionalIds, setAdditionalIds] = useState<number[]>([]);
  const [currencyCode, setCurrencyCode] = useState("USD");
  const [enabledModules, setEnabledModules] = useState<OptionalModuleId[]>([]);
  const [reportTitle, setReportTitle] = useState("");

  const [validatedScope, setValidatedScope] =
    useState<ValidatedScopeState | null>(null);
  const [validatingScope, setValidatingScope] = useState(false);
  const [creatingSession, setCreatingSession] = useState(false);
  const [formErrors, setFormErrors] = useState<string[]>([]);
  const [reloadTick, setReloadTick] = useState(0);

  const [savedSessions, setSavedSessions] = useState<ReportSession[]>([]);
  const [sessionsCursor, setSessionsCursor] = useState<string | null>(null);
  const [sessionsError, setSessionsError] = useState("");
  const [loadingMoreSessions, setLoadingMoreSessions] = useState(false);

  // Load saved bulletin sessions on setup view
  useEffect(() => {
    if (sessionIdFromPath) return;
    const controller = new AbortController();
    listBulletinSessions(null, 20, controller.signal)
      .then((res) => {
        setSavedSessions(res.sessions ?? []);
        setSessionsCursor(res.next_cursor ?? null);
        setSessionsError("");
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) {
          setSessionsError(String(err));
        }
      });
    return () => controller.abort();
  }, [sessionIdFromPath]);

  // Load PriceCache status & supported countries on setup view
  useEffect(() => {
    if (sessionIdFromPath) return;
    const controller = new AbortController();
    setLoadingInit(true);
    setInitError("");
    Promise.all([
      getCacheStatus(controller.signal),
      getCountries(controller.signal),
    ])
      .then(([statusResp, countriesResp]) => {
        setCacheStatus(statusResp);
        const available = (countriesResp.countries ?? []).filter(
          (c) => c.has_data && typeof c.name === "string",
        );
        setCountries(available);
        if (available.length > 0) {
          setCountry((prev) => prev || available[0]!.name);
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
  }, [sessionIdFromPath, reloadTick]);

  // Load country metadata and baskets whenever country or reloadTick changes
  useEffect(() => {
    if (sessionIdFromPath || !country) return;
    const controller = new AbortController();
    setFormErrors([]);
    setRefreshFeedback(null);
    setValidatedScope(null);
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
        setCurrencyCode(
          meta.currency?.code || countryInfo?.currency_code || "USD",
        );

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
  }, [sessionIdFromPath, country, reloadTick]);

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

  // Fetch reportable months via POST whenever basket selection or selectedRegions change
  useEffect(() => {
    if (sessionIdFromPath || !country || !activePrimary) {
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
    sessionIdFromPath,
    country,
    activePrimary?.basket_version_id,
    activeSecondary?.basket_version_id,
    effectiveIncludeSecondary,
    selectedRegions.join("|"),
  ]);

  const currentScopeInputs = useMemo<ScopeDraftInputs>(
    () => ({
      country,
      primaryBasketVersionId: activePrimary?.basket_version_id ?? null,
      includeSecondaryBasket: effectiveIncludeSecondary,
      secondaryBasketVersionId:
        effectiveIncludeSecondary && activeSecondary
          ? activeSecondary.basket_version_id
          : null,
      admin1List: selectedRegions,
      timePeriod,
      language,
      currencyCode,
      additionalCommodityIds: additionalIds,
      enabledModules,
    }),
    [
      country,
      activePrimary?.basket_version_id,
      effectiveIncludeSecondary,
      activeSecondary?.basket_version_id,
      selectedRegions,
      timePeriod,
      language,
      currencyCode,
      additionalIds,
      enabledModules,
    ],
  );

  // Synchronously invalidates the preview the instant any scope input changes
  const scopePreview = useMemo(
    () => resolveCurrentScopePreview(validatedScope, currentScopeInputs),
    [validatedScope, currentScopeInputs],
  );

  if (sessionIdFromPath) {
    return (
      <HitlSessionView
        sessionId={sessionIdFromPath}
        client={mbWorkspaceClient}
        startDraftPath="/drafting/start"
        isFullReview={() => true}
        supportsContinuePreparation={false}
        supportsSliceContinue={false}
        preparationHeaderTitle="Preparing market bulletin workspace"
        preparationProgressOptions={MB_PREPARATION_OPTIONS}
        draftingCardMessage="Drafting section prose from frozen price series, food basket statistics, charts, and cited external sources. Confirmed sections are safely saved."
        coverageCaption="Data coverage"
        figureAltFallback="market values"
        reportBlockingReasonOverrides={MB_REPORT_BLOCKING_REASONS}
        renderSessionMeta={(session) =>
          session ? (
            <p>
              {session.country} ({session.iso3}) · {session.time_period} ·{" "}
              <span className="badge badge-ready">
                {LANGUAGE_NAMES[session.language] ??
                  session.language.toUpperCase()}
              </span>{" "}
              · {session.currency_code} · Context window:{" "}
              {session.retrieval_period.start} – {session.retrieval_period.end}
            </p>
          ) : null
        }
        onDirtyChange={onDirtyChange}
      />
    );
  }

  async function handleBasketChanged(message: string) {
    setFlash(message);
    setValidatedScope(null);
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
    setValidatedScope(null);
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

  async function handleValidateScope(e?: React.FormEvent) {
    e?.preventDefault();
    if (!country || !activePrimary || !metadata || !timePeriod) return;
    setFlash("");
    const overlapErrs = scopeOverlapErrors(includedBaskets, {
      reportRegions: selectedRegions,
      availableRegions: metadata.regions ?? [],
    });
    if (overlapErrs.length > 0) {
      setValidatedScope(null);
      setFormErrors(overlapErrs);
      return;
    }
    setFormErrors([]);
    setValidatedScope(null);
    setValidatingScope(true);
    const keyAtSubmit = buildScopeDraftKey(currentScopeInputs);
    try {
      const commodityList = runCommodityNames(metadata.commodities, {
        includedBaskets,
        additionalIds,
      });
      const preview = await validateBulletinScope({
        request_id: requestId(),
        country,
        time_period: timePeriod,
        language,
        currency_code: currencyCode.trim() || null,
        primary_basket_version_id: activePrimary.basket_version_id,
        include_secondary_basket: effectiveIncludeSecondary,
        secondary_basket_version_id:
          effectiveIncludeSecondary && activeSecondary
            ? activeSecondary.basket_version_id
            : null,
        admin1_list: selectedRegions,
        additional_commodity_ids: additionalIds,
        commodity_list: commodityList,
        enabled_modules: enabledModules,
      });
      setValidatedScope({ key: keyAtSubmit, preview });
    } catch (err) {
      setFormErrors([String(err)]);
    } finally {
      setValidatingScope(false);
    }
  }

  async function handleCreateSession() {
    if (!scopePreview?.valid) return;
    setFormErrors([]);
    setCreatingSession(true);
    try {
      const accepted = await createBulletinSession({
        request_id: requestId(),
        validated_scope_id: scopePreview.validation_id,
        scope_sha256: scopePreview.scope_sha256,
        report_title: reportTitle.trim() || null,
      });
      onNavigate(`/price-bulletin/sessions/${accepted.session_id}`);
    } catch (err) {
      setFormErrors([String(err)]);
    } finally {
      setCreatingSession(false);
    }
  }

  async function handleLoadMoreSessions() {
    if (!sessionsCursor || loadingMoreSessions) return;
    setLoadingMoreSessions(true);
    try {
      const res = await listBulletinSessions(sessionsCursor, 20);
      setSavedSessions((prev) => [...prev, ...(res.sessions ?? [])]);
      setSessionsCursor(res.next_cursor ?? null);
      setSessionsError("");
    } catch (err) {
      setSessionsError(String(err));
    } finally {
      setLoadingMoreSessions(false);
    }
  }

  const savedSessionsSection = (
    <section className="panel stack" aria-label="Saved bulletin sessions">
      <h3>Saved bulletin sessions</h3>
      {sessionsError && <p role="alert">{sessionsError}</p>}
      {savedSessions.length === 0 ? (
        <p>No saved bulletin sessions yet.</p>
      ) : (
        <div className="stack">
          {savedSessions.map((s) => (
            <div key={s.session_id} className="saved-session-row">
              <a
                href={`/price-bulletin/sessions/${s.session_id}`}
                onClick={(e) => {
                  e.preventDefault();
                  onNavigate(`/price-bulletin/sessions/${s.session_id}`);
                }}
              >
                {s.report_title ?? `${s.country} · ${s.time_period}`}
              </a>
              <div className="saved-session-meta">
                <span className="badge">{s.language.toUpperCase()}</span>
                <span>
                  {s.country} ({s.iso3}) · {s.time_period}
                </span>
                <span>· {s.status.replaceAll("_", " ")}</span>
              </div>
            </div>
          ))}
        </div>
      )}
      {sessionsCursor && (
        <div className="actions">
          <button
            type="button"
            disabled={loadingMoreSessions}
            onClick={() => void handleLoadMoreSessions()}
          >
            {loadingMoreSessions ? "Loading sessions…" : "Load more sessions"}
          </button>
        </div>
      )}
    </section>
  );

  if (loadingInit) {
    return (
      <section className="panel">
        <p role="status">Loading Price Cache status and supported countries…</p>
      </section>
    );
  }

  if (initError) {
    return (
      <div className="stack">
        <section className="panel">
          <p role="alert">
            Could not reach Market Bulletin backend: {initError}
          </p>
        </section>
        {savedSessionsSection}
      </div>
    );
  }

  if (!cacheStatus?.has_active_cache || countries.length === 0) {
    return (
      <div className="stack">
        <section className="panel">
          <div className="warning-box">
            No active Price Cache data is currently available. Populate or
            refresh the Price Cache before generating a bulletin.
          </div>
        </section>
        {savedSessionsSection}
      </div>
    );
  }

  const busy = validatingScope || creatingSession || refreshBusy;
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

  return (
    <div className="stack">
      <section className="panel stack" aria-label="Country selection">
        <div className="field" style={{ maxWidth: 420 }}>
          <label htmlFor="mm-country">Country</label>
          <select
            id="mm-country"
            value={country}
            disabled={busy}
            onChange={(e) => {
              setValidatedScope(null);
              setCountry(e.target.value);
            }}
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
              disabled. Primary-only bulletins remain available.
            </div>
          )}

          <section
            className="panel stack"
            aria-label="Bulletin scope and session setup"
            aria-busy={busy}
          >
            <h3>Bulletin scope &amp; reportable months</h3>

            {activeSecondary && (
              <div>
                <label className="checkbox-inline">
                  <input
                    type="checkbox"
                    checked={includeSecondary}
                    disabled={busy}
                    onChange={(e) => {
                      setValidatedScope(null);
                      setIncludeSecondary(e.target.checked);
                    }}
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
                Bulletin regions are independent from each basket&apos;s
                configured scope and affect regional-basket eligibility.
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
                        disabled={busy}
                        onChange={(e) => {
                          setValidatedScope(null);
                          setSelectedRegions((prev) =>
                            e.target.checked
                              ? [...prev, reg]
                              : prev.filter((item) => item !== reg),
                          );
                        }}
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
                disabled={!activePrimary || busy}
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
                Scope validation is disabled until the primary food basket is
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
              <form
                className="stack"
                onSubmit={(e) => void handleValidateScope(e)}
              >
                <div className="form-grid">
                  <div className="field">
                    <label htmlFor="mm-time-period">
                      Time Period (YYYY-MM)
                    </label>
                    <select
                      id="mm-time-period"
                      value={timePeriod}
                      disabled={busy}
                      onChange={(e) => {
                        setValidatedScope(null);
                        setTimePeriod(e.target.value);
                      }}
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
                      disabled={busy}
                      onChange={(e) => {
                        setValidatedScope(null);
                        setLanguage(e.target.value as RequestedLanguage);
                      }}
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
                      disabled={busy}
                      onChange={(e) => {
                        setValidatedScope(null);
                        setCurrencyCode(e.target.value);
                      }}
                    />
                  </div>
                </div>

                {lockedNames.length > 0 && (
                  <p className="field-hint">
                    Included basket commodities are locked into this bulletin:{" "}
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
                            disabled={busy}
                            onChange={(e) => {
                              setValidatedScope(null);
                              setAdditionalIds((prev) =>
                                e.target.checked
                                  ? [...prev, id]
                                  : prev.filter((x) => x !== id),
                              );
                            }}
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
                            disabled={busy}
                            onChange={(e) => {
                              setValidatedScope(null);
                              setEnabledModules((prev) =>
                                e.target.checked
                                  ? [...prev, mod.id]
                                  : prev.filter((x) => x !== mod.id),
                              );
                            }}
                          />
                          {mod.label}
                        </label>
                      );
                    })}
                  </div>
                </div>

                <div className="field">
                  <label htmlFor="mb-report-title">Report title</label>
                  <input
                    id="mb-report-title"
                    maxLength={200}
                    value={reportTitle}
                    disabled={busy}
                    placeholder="Optional custom bulletin title"
                    onChange={(e) => setReportTitle(e.target.value)}
                  />
                </div>

                {formErrors.map((err, idx) => (
                  <p key={idx} role="alert">
                    {err}
                  </p>
                ))}

                {validatingScope ? (
                  <div
                    className="notice validation-notice"
                    role="status"
                    aria-live="polite"
                  >
                    <div className="validation-notice-header">
                      <span className="spinner" aria-hidden="true" />
                      <strong>
                        Validating bulletin scope for {country} ({timePeriod})
                      </strong>
                    </div>
                    <p>
                      Verifying reference-month price coverage, locking basket
                      versions, checking optional module eligibility, and
                      freezing the market dataset.
                    </p>
                    <div className="progress-track" aria-hidden="true">
                      <div className="progress-fill progress-indeterminate" />
                    </div>
                  </div>
                ) : (
                  <p role="status">
                    {!scopePreview
                      ? "Validate bulletin scope to verify price coverage and enable Create session."
                      : scopePreview.valid
                        ? "Bulletin scope validated. You can now create the session."
                        : "Correct the bulletin scope and validate again to continue."}
                  </p>
                )}

                {scopePreview && (
                  <section
                    className="scope-preview-card stack"
                    aria-label="Validated bulletin scope"
                  >
                    <div>
                      <h4>
                        {scopePreview.valid
                          ? "Validated bulletin scope"
                          : "Bulletin scope needs correction"}
                      </h4>
                      <p>
                        <strong>
                          {scopePreview.country} ({scopePreview.iso3})
                        </strong>{" "}
                        · {scopePreview.time_period} ·{" "}
                        <span>
                          {LANGUAGE_NAMES[scopePreview.resolved_language] ??
                            scopePreview.resolved_language}
                          {scopePreview.requested_language === "auto"
                            ? " (automatic country default)"
                            : ""}
                        </span>{" "}
                        · {scopePreview.currency_code}
                        {scopePreview.currency_name
                          ? ` (${scopePreview.currency_name})`
                          : ""}
                      </p>
                    </div>

                    <div>
                      <p className="field-hint">
                        <strong>Primary basket:</strong>{" "}
                        {scopePreview.primary_basket.basket_name} · v
                        {scopePreview.primary_basket.version_number} ·{" "}
                        {formatLockedBasketScope(scopePreview.primary_basket)} —{" "}
                        {scopePreview.primary_basket.component_names.join(", ")}
                      </p>
                      {scopePreview.secondary_basket_included &&
                        scopePreview.secondary_basket && (
                          <p className="field-hint">
                            <strong>Second basket:</strong>{" "}
                            {scopePreview.secondary_basket.basket_name} · v
                            {scopePreview.secondary_basket.version_number} ·{" "}
                            {formatLockedBasketScope(
                              scopePreview.secondary_basket,
                            )}{" "}
                            —{" "}
                            {scopePreview.secondary_basket.component_names.join(
                              ", ",
                            )}
                          </p>
                        )}
                      {scopePreview.resolved_commodity_names.length > 0 && (
                        <p className="field-hint">
                          <strong>Resolved commodities:</strong>{" "}
                          {scopePreview.resolved_commodity_names.join(", ")}
                        </p>
                      )}
                      <p className="field-hint">
                        <strong>Price coverage window:</strong>{" "}
                        {scopePreview.price_gap_summary.window_start} –{" "}
                        {scopePreview.price_gap_summary.window_end} (reference
                        month {scopePreview.price_gap_summary.reference_month}
                        {scopePreview.price_gap_summary.backfill_attempted
                          ? ` · DataBridges backfill fetched ${scopePreview.price_gap_summary.backfill_rows_fetched} row(s)`
                          : ""}
                        )
                        {scopePreview.price_gap_summary.soft_gap_commodities
                          .length > 0
                          ? ` · Soft historical gaps: ${scopePreview.price_gap_summary.soft_gap_commodities.join(", ")}`
                          : ""}
                      </p>
                    </div>

                    {scopePreview.module_evaluations.length > 0 && (
                      <div>
                        <span className="field-label">
                          Optional module eligibility
                        </span>
                        <ul className="module-eval-list">
                          {scopePreview.module_evaluations.map((ev) => (
                            <li key={ev.module_id} className="module-eval-item">
                              <strong>
                                {MODULE_LABELS[ev.module_id] ?? ev.module_id}
                              </strong>
                              <span
                                className={`badge ${
                                  ev.status === "eligible"
                                    ? "badge-ready"
                                    : ev.status === "not_applicable"
                                      ? "badge-warn"
                                      : "badge-muted"
                                }`}
                              >
                                {ev.status === "eligible"
                                  ? "Eligible"
                                  : ev.status === "not_applicable"
                                    ? "Not applicable"
                                    : "Disabled"}
                              </span>
                              {ev.source && (
                                <span className="field-hint">
                                  Source: {ev.source}
                                </span>
                              )}
                              {(ev.limitation || ev.reason_code) && (
                                <span className="field-hint">
                                  {ev.limitation ?? ev.reason_code}
                                </span>
                              )}
                            </li>
                          ))}
                        </ul>
                      </div>
                    )}

                    {(() => {
                      const shownInModules = new Set(
                        scopePreview.module_evaluations
                          .map((ev) => (ev.limitation ?? "").trim())
                          .filter(Boolean),
                      );
                      const extraMessages: string[] = [];
                      for (const msg of [
                        ...scopePreview.warnings.map((w) => w.message),
                        ...scopePreview.limitations,
                      ]) {
                        const trimmed = msg.trim();
                        if (
                          trimmed &&
                          !shownInModules.has(trimmed) &&
                          !extraMessages.includes(trimmed)
                        ) {
                          extraMessages.push(trimmed);
                        }
                      }
                      return extraMessages.map((msg, idx) => (
                        <p key={`extra-${idx}`} className="limitation">
                          {msg}
                        </p>
                      ));
                    })()}
                  </section>
                )}

                <div className="actions">
                  <button
                    type="submit"
                    disabled={busy || !activePrimary || !timePeriod}
                  >
                    Validate bulletin scope
                  </button>
                  <button
                    type="button"
                    className="primary button-with-spinner"
                    disabled={busy || !scopePreview?.valid}
                    onClick={() => void handleCreateSession()}
                  >
                    {creatingSession ? (
                      <>
                        <span
                          className="spinner spinner-light"
                          aria-hidden="true"
                        />
                        Creating session…
                      </>
                    ) : (
                      "Create session"
                    )}
                  </button>
                </div>
              </form>
            )}
          </section>
        </>
      )}

      {savedSessionsSection}
    </div>
  );
}
