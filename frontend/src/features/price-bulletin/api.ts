import { vamApiBase } from "../../api/config";
import type {
  BasketConfiguration,
  BasketHistoryResponse,
  CacheStatus,
  CountriesResponse,
  CountryMetadata,
  GenerateReportPayload,
  MarketMonitorResult,
  RefreshMonthsResponse,
  ReportableMonthsResponse,
  RunStatusResponse,
} from "./types";

const BASE = `${vamApiBase}/market-monitor`;

async function requestJson<T>(
  method: string,
  path: string,
  options?: {
    params?: Record<
      string,
      string | number | boolean | string[] | null | undefined
    >;
    body?: unknown;
    timeoutMs?: number;
    signal?: AbortSignal;
  },
): Promise<T> {
  const url = new URL(`${BASE}${path}`);
  if (options?.params) {
    for (const [key, val] of Object.entries(options.params)) {
      if (val === undefined || val === null || val === "") continue;
      if (Array.isArray(val)) {
        for (const item of val) url.searchParams.append(key, String(item));
      } else {
        url.searchParams.set(key, String(val));
      }
    }
  }
  const timeout = AbortSignal.timeout(options?.timeoutMs ?? 60_000);
  const signal = options?.signal
    ? AbortSignal.any([options.signal, timeout])
    : timeout;

  const response = await fetch(url.toString(), {
    method,
    headers:
      options?.body !== undefined
        ? { "Content-Type": "application/json" }
        : undefined,
    body:
      options?.body !== undefined ? JSON.stringify(options.body) : undefined,
    signal,
  });

  if (!response.ok) {
    let detail = response.statusText;
    try {
      const parsed = (await response.json()) as { detail?: unknown };
      if (typeof parsed.detail === "string") detail = parsed.detail;
      else if (parsed.detail) detail = JSON.stringify(parsed.detail);
    } catch {
      detail = (await response.text()) || detail;
    }
    throw new Error(`${method} ${path} failed (${response.status}): ${detail}`);
  }
  return response.json() as Promise<T>;
}

const enc = (country: string) => encodeURIComponent(country);

export const getCacheStatus = (signal?: AbortSignal) =>
  requestJson<CacheStatus>("GET", "/cache/status", {
    timeoutMs: 30_000,
    signal,
  });

export const getCountries = (signal?: AbortSignal) =>
  requestJson<CountriesResponse>("GET", "/countries", {
    timeoutMs: 30_000,
    signal,
  });

export const getCountryMetadata = (country: string, signal?: AbortSignal) =>
  requestJson<CountryMetadata>("GET", `/countries/${enc(country)}/metadata`, {
    timeoutMs: 30_000,
    signal,
  });

export const getCountryBaskets = (country: string, signal?: AbortSignal) =>
  requestJson<BasketConfiguration>(
    "GET",
    `/countries/${enc(country)}/baskets`,
    { timeoutMs: 30_000, signal },
  );

export const saveCountryBasket = (
  country: string,
  role: "primary" | "secondary",
  payload: unknown,
) =>
  requestJson<BasketConfiguration>(
    "POST",
    `/countries/${enc(country)}/baskets/${role}`,
    { body: payload, timeoutMs: 60_000 },
  );

export const archiveSecondaryBasket = (country: string) =>
  requestJson<BasketConfiguration>(
    "DELETE",
    `/countries/${enc(country)}/baskets/secondary`,
    { timeoutMs: 60_000 },
  );

export const getBasketHistory = (
  country: string,
  role: "primary" | "secondary",
) =>
  requestJson<BasketHistoryResponse>(
    "GET",
    `/countries/${enc(country)}/baskets/${role}/history`,
    { params: { limit: 10 }, timeoutMs: 30_000 },
  );

export const getReportableMonths = (
  country: string,
  selection: {
    primary_basket_version_id: string | null;
    include_secondary_basket: boolean;
    secondary_basket_version_id: string | null;
    admin1_list: string[];
  },
  signal?: AbortSignal,
) =>
  requestJson<ReportableMonthsResponse>(
    "GET",
    `/countries/${enc(country)}/reportable-months`,
    { params: selection, timeoutMs: 180_000, signal },
  );

export const refreshReportableMonths = (
  country: string,
  selection: {
    primary_basket_version_id: string | null;
    include_secondary_basket: boolean;
    secondary_basket_version_id: string | null;
    admin1_list: string[];
  },
) =>
  requestJson<RefreshMonthsResponse>(
    "POST",
    `/countries/${enc(country)}/reportable-months/refresh`,
    { body: selection, timeoutMs: 120_000 },
  );

export const startMarketMonitorRun = (payload: GenerateReportPayload) =>
  requestJson<{ run_id: string; status: string }>("POST", "/generate-async", {
    body: payload,
    timeoutMs: 60_000,
  });

export const getMarketMonitorStatus = (runId: string, signal?: AbortSignal) =>
  requestJson<RunStatusResponse>(
    "GET",
    `/status/${encodeURIComponent(runId)}`,
    {
      timeoutMs: 30_000,
      signal,
    },
  );

export const getMarketMonitorResult = (runId: string, signal?: AbortSignal) =>
  requestJson<MarketMonitorResult>(
    "GET",
    `/result/${encodeURIComponent(runId)}`,
    { timeoutMs: 120_000, signal },
  );

export async function exportMarketMonitorDocx(runId: string): Promise<Blob> {
  const response = await fetch(
    `${BASE}/export-docx/${encodeURIComponent(runId)}`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
      signal: AbortSignal.timeout(300_000),
    },
  );
  if (!response.ok) {
    throw new Error(`DOCX export failed (HTTP ${response.status})`);
  }
  return response.blob();
}
