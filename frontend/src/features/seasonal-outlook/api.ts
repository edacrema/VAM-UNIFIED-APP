import { vamApiBase } from "../../api/config";
import type {
  SeasonalEvidenceDocument,
  SeasonalInputManifest,
  SeasonalOperationDetail,
  SeasonalRun,
  SeasonalRunSummary,
  SeasonalServiceInfo,
} from "./types";

const BASE = `${vamApiBase}/seasonal-outlook`;

export class SeasonalApiError extends Error {
  status: number;
  detail: string;
  constructor(status: number, detail: string) {
    super(detail);
    this.status = status;
    this.detail = detail;
  }
}

async function parseJson<T>(response: Response): Promise<T> {
  if (!response.ok) {
    let detail = `HTTP ${response.status}`;
    try {
      const body = (await response.json()) as { detail?: string };
      if (body?.detail) detail = body.detail;
    } catch {
      // ignore non-json error bodies
    }
    throw new SeasonalApiError(response.status, detail);
  }
  return response.json() as Promise<T>;
}

export async function getSeasonalInfo(
  signal?: AbortSignal,
): Promise<SeasonalServiceInfo> {
  return parseJson<SeasonalServiceInfo>(
    await fetch(`${BASE}/info`, { signal }),
  );
}

export interface ListRunsFilter {
  region_id?: string;
  report_date?: string;
  status?: string;
  before?: number;
  limit?: number;
}

export async function listSeasonalRuns(
  filters: ListRunsFilter = {},
  signal?: AbortSignal,
): Promise<SeasonalRunSummary[]> {
  const params = new URLSearchParams();
  if (filters.region_id) params.set("region_id", filters.region_id);
  if (filters.report_date) params.set("report_date", filters.report_date);
  if (filters.status) params.set("status", filters.status);
  if (filters.before !== undefined)
    params.set("before", String(filters.before));
  if (filters.limit !== undefined) params.set("limit", String(filters.limit));
  const qs = params.toString();
  return parseJson<SeasonalRunSummary[]>(
    await fetch(`${BASE}/runs${qs ? `?${qs}` : ""}`, { signal }),
  );
}

export async function createSeasonalRun(payload: {
  region_id: string;
  report_date: string;
  notes: string;
  request_id: string;
}): Promise<SeasonalRun> {
  return parseJson<SeasonalRun>(
    await fetch(`${BASE}/runs`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ...payload, expected_revision: 0 }),
    }),
  );
}

export async function getSeasonalRun(
  runId: string,
  signal?: AbortSignal,
): Promise<SeasonalRun> {
  return parseJson<SeasonalRun>(
    await fetch(`${BASE}/runs/${encodeURIComponent(runId)}`, { signal }),
  );
}

export async function uploadSeasonalMap(
  runId: string,
  params: {
    file: File;
    product: string;
    issue_date: string;
    note: string;
    request_id: string;
    expected_revision: number;
  },
): Promise<SeasonalRun> {
  const form = new FormData();
  form.append("file", params.file, params.file.name);
  form.append("product", params.product);
  form.append("issue_date", params.issue_date);
  form.append("note", params.note);
  form.append("request_id", params.request_id);
  form.append("expected_revision", String(params.expected_revision));
  return parseJson<SeasonalRun>(
    await fetch(`${BASE}/runs/${encodeURIComponent(runId)}/maps`, {
      method: "POST",
      body: form,
    }),
  );
}

export function seasonalMapImageUrl(runId: string, index: number): string {
  return `${BASE}/runs/${encodeURIComponent(runId)}/maps/${index}`;
}

export async function getSeasonalInputManifest(
  runId: string,
  signal?: AbortSignal,
): Promise<SeasonalInputManifest> {
  return parseJson<SeasonalInputManifest>(
    await fetch(`${BASE}/runs/${encodeURIComponent(runId)}/input`, { signal }),
  );
}

export async function getSeasonalInputPackageLink(
  runId: string,
): Promise<{ url: string; expires_in: number }> {
  return parseJson<{ url: string; expires_in: number }>(
    await fetch(`${BASE}/runs/${encodeURIComponent(runId)}/input-package`),
  );
}

export async function getSeasonalVersion(
  runId: string,
  versionId: string,
  signal?: AbortSignal,
): Promise<SeasonalEvidenceDocument> {
  return parseJson<SeasonalEvidenceDocument>(
    await fetch(
      `${BASE}/runs/${encodeURIComponent(runId)}/versions/${encodeURIComponent(versionId)}`,
      { signal },
    ),
  );
}

export async function runSeasonalAction(
  runId: string,
  action: "extract" | "feedback" | "confirm" | "retry",
  body: Record<string, unknown>,
): Promise<SeasonalRun> {
  return parseJson<SeasonalRun>(
    await fetch(`${BASE}/runs/${encodeURIComponent(runId)}/${action}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  );
}

export async function getSeasonalOperationDetail(
  runId: string,
  operationId: string,
  signal?: AbortSignal,
): Promise<SeasonalOperationDetail> {
  return parseJson<SeasonalOperationDetail>(
    await fetch(
      `${BASE}/runs/${encodeURIComponent(runId)}/operations/${encodeURIComponent(operationId)}`,
      { signal },
    ),
  );
}

export async function getSeasonalDownloadLink(
  runId: string,
  artifactName: string,
  operationId?: string,
): Promise<{ url: string; expires_in: number }> {
  const qs = operationId
    ? `?operation_id=${encodeURIComponent(operationId)}`
    : "";
  return parseJson<{ url: string; expires_in: number }>(
    await fetch(
      `${BASE}/runs/${encodeURIComponent(runId)}/download-link/${encodeURIComponent(artifactName)}${qs}`,
    ),
  );
}

export function resolveDownloadHref(url: string): string {
  if (
    url.startsWith("http://") ||
    url.startsWith("https://") ||
    url.startsWith("blob:")
  ) {
    return url;
  }
  if (url.startsWith("/")) {
    return `${vamApiBase}${url}`;
  }
  return url;
}
