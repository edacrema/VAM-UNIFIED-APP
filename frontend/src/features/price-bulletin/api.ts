import { mbApiBase } from "../../api/config";
import {
  ApiFailure,
  createHitlWorkspaceClient,
  formatApiErrorMessage,
  requestId,
} from "../../shared-hitl/workspaceClient";
import type {
  AcceptedOperation,
  ArchiveSecondaryBasketResponse,
  BasketConfiguration,
  BasketHistoryResponse,
  CacheStatus,
  CountriesResponse,
  CountryMetadata,
  MbSchema,
  OptionalModuleId,
  RefreshMonthsResponse,
  ReportableMonthsResponse,
  RequestedLanguage,
  ScopeValidationPreview,
  SessionList,
} from "./types";

export const MB_API_PREFIX = "/api/v1/market-bulletin";
const BASE = `${mbApiBase}${MB_API_PREFIX}`;

export { ApiFailure, formatApiErrorMessage, requestId };

export const mbWorkspaceClient = createHitlWorkspaceClient<MbSchema>({
  apiBase: mbApiBase,
  sessionsBasePath: `${MB_API_PREFIX}/sessions`,
  formatErrorMessage: formatApiErrorMessage,
});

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

  return mbWorkspaceClient.decode<T>(response);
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

export type BasketSaveInput = {
  schema_version?: "1";
  basket_role?: "primary" | "secondary" | string | null;
  basket_name?: string | null;
  short_description?: string | null;
  scope_type: "national" | "selected_regions" | string;
  regions: string[];
  items: Array<{
    schema_version?: "1";
    commodity_id: number;
    weight_quantity: number;
    item_note?: string | null;
  }>;
  change_note?: string | null;
  created_by_user_id?: string | null;
};

export const saveCountryBasket = (
  country: string,
  role: "primary" | "secondary",
  payload: BasketSaveInput,
) =>
  requestJson<BasketConfiguration>(
    "POST",
    `/countries/${enc(country)}/baskets/${role}`,
    { body: payload, timeoutMs: 60_000 },
  );

export const archiveSecondaryBasket = (country: string) =>
  requestJson<ArchiveSecondaryBasketResponse>(
    "DELETE",
    `/countries/${enc(country)}/baskets/secondary`,
    { timeoutMs: 60_000 },
  );

export const getBasketHistory = (
  country: string,
  role: "primary" | "secondary",
  limit = 10,
) =>
  requestJson<BasketHistoryResponse>(
    "GET",
    `/countries/${enc(country)}/baskets/${role}/history`,
    { params: { limit }, timeoutMs: 30_000 },
  );

export interface ReportableMonthsSelection {
  basket_version_id?: string | null;
  primary_basket_version_id: string | null;
  include_secondary_basket: boolean;
  secondary_basket_version_id: string | null;
  admin1_list: string[];
}

export const getReportableMonths = (
  country: string,
  selection: ReportableMonthsSelection,
  signal?: AbortSignal,
) =>
  requestJson<ReportableMonthsResponse>(
    "POST",
    `/countries/${enc(country)}/reportable-months`,
    { body: selection, timeoutMs: 180_000, signal },
  );

export const refreshReportableMonths = (
  country: string,
  selection: ReportableMonthsSelection,
) =>
  requestJson<RefreshMonthsResponse>(
    "POST",
    `/countries/${enc(country)}/reportable-months/refresh`,
    { body: selection, timeoutMs: 120_000 },
  );

export interface ValidateScopeInput {
  request_id: string;
  country: string;
  time_period: string;
  language: RequestedLanguage;
  currency_code?: string | null;
  primary_basket_version_id?: string | null;
  include_secondary_basket: boolean;
  secondary_basket_version_id?: string | null;
  admin1_list: string[];
  additional_commodity_ids: number[];
  commodity_list: string[];
  enabled_modules: OptionalModuleId[];
}

export const validateBulletinScope = (
  command: ValidateScopeInput,
  signal?: AbortSignal,
) =>
  requestJson<ScopeValidationPreview>("POST", "/validate-scope", {
    body: command,
    timeoutMs: 180_000,
    signal,
  });

export interface CreateSessionInput {
  request_id: string;
  validated_scope_id: string;
  scope_sha256: string;
  report_title?: string | null;
}

export const createBulletinSession = (command: CreateSessionInput) =>
  mbWorkspaceClient.command<"AcceptedOperation">(
    `${MB_API_PREFIX}/sessions`,
    command,
  ) as Promise<AcceptedOperation>;

export const listBulletinSessions = (
  cursor?: string | null,
  limit = 20,
  signal?: AbortSignal,
) =>
  requestJson<SessionList>("GET", "/sessions", {
    params: { cursor: cursor ?? undefined, limit },
    timeoutMs: 30_000,
    signal,
  });
