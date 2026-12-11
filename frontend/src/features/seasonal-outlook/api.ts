import { vamApiBase } from "../../api/config";
import {
  ApiFailure,
  createHitlWorkspaceClient,
  formatApiErrorMessage,
  requestId,
  type HitlApiErrorLike,
} from "../../shared-hitl/workspaceClient";
import type {
  AcceptedOperation,
  AnalyticalPreparation,
  CalendarSeason,
  EvidenceVersionRecord,
  EvidenceVersionSummary,
  ReportSession,
  SeasonalHitlSchema,
  SeasonalServiceInfo,
  SessionList,
  SessionOperations,
} from "./types";

export { ApiFailure, requestId };

const BASE_PATH = "/api/v1/seasonal-outlook";
const SESSIONS_PATH = `${BASE_PATH}/sessions`;

export const seasonalWorkspaceClient =
  createHitlWorkspaceClient<SeasonalHitlSchema>({
    apiBase: vamApiBase,
    sessionsBasePath: SESSIONS_PATH,
    formatErrorMessage: formatApiErrorMessage,
  });

async function decodeSeasonalJson<T>(response: Response): Promise<T> {
  if (!response.ok) {
    let envelope: { error?: HitlApiErrorLike; detail?: string } | null = null;
    try {
      envelope = (await response.json()) as {
        error?: HitlApiErrorLike;
        detail?: string;
      };
    } catch {
      // non-json error body
    }
    if (envelope?.error) {
      throw new ApiFailure(
        response.status,
        envelope.error,
        formatApiErrorMessage(envelope.error),
      );
    }
    const detailMsg = envelope?.detail ?? `HTTP ${response.status}`;
    throw new ApiFailure(response.status, {
      code: "http_error",
      message: detailMsg,
      retryable: response.status >= 500,
      issues: [],
    });
  }
  return (await response.json()) as T;
}

export async function getSeasonalInfo(
  signal?: AbortSignal,
): Promise<SeasonalServiceInfo> {
  return decodeSeasonalJson<SeasonalServiceInfo>(
    await fetch(`${vamApiBase}${BASE_PATH}/info`, { signal }),
  );
}

export interface CalendarPreviewResponse {
  region_id: string;
  region_label: string;
  report_date: string;
  report_month: string;
  calendar: CalendarSeason[];
  checklist_products: Array<{ product: string; label: string }>;
  all_excluded: boolean;
}

export async function previewSeasonalCalendar(
  regionId: string,
  reportDate: string,
  signal?: AbortSignal,
): Promise<CalendarPreviewResponse> {
  const qs = new URLSearchParams({
    region_id: regionId,
    report_date: reportDate,
  });
  return decodeSeasonalJson<CalendarPreviewResponse>(
    await fetch(`${vamApiBase}${BASE_PATH}/calendar-preview?${qs.toString()}`, {
      signal,
    }),
  );
}

export async function createSeasonalSession(payload: {
  request_id?: string;
  region_id: string;
  report_date: string;
  notes?: string;
  title?: string | null;
}): Promise<ReportSession> {
  return decodeSeasonalJson<ReportSession>(
    await fetch(`${vamApiBase}${SESSIONS_PATH}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        request_id: payload.request_id ?? requestId(),
        region_id: payload.region_id,
        report_date: payload.report_date,
        notes: payload.notes ?? "",
        ...(payload.title ? { title: payload.title } : {}),
      }),
    }),
  );
}

export async function listSeasonalSessions(
  cursor: string | null = null,
  limit = 50,
  signal?: AbortSignal,
): Promise<SessionList> {
  const qs = new URLSearchParams({ limit: String(limit) });
  if (cursor) qs.set("cursor", cursor);
  return decodeSeasonalJson<SessionList>(
    await fetch(`${vamApiBase}${SESSIONS_PATH}?${qs.toString()}`, { signal }),
  );
}

export async function getSeasonalSession(
  sessionId: string,
  signal?: AbortSignal,
): Promise<ReportSession> {
  return seasonalWorkspaceClient.read<"ReportSession">(
    seasonalWorkspaceClient.sessionPath(sessionId),
    signal,
  );
}

export async function getSeasonalPreparation(
  sessionId: string,
  signal?: AbortSignal,
): Promise<AnalyticalPreparation> {
  return seasonalWorkspaceClient.read<"AnalyticalPreparation">(
    `${seasonalWorkspaceClient.sessionPath(sessionId)}/preparation`,
    signal,
  );
}

export async function uploadSeasonalMap(
  sessionId: string,
  params: {
    file: File;
    product: string;
    issue_date?: string;
    note?: string;
  },
): Promise<AnalyticalPreparation> {
  const form = new FormData();
  form.append("file", params.file, params.file.name);
  if (params.product) form.append("product", params.product);
  if (params.issue_date) form.append("issue_date", params.issue_date);
  form.append("note", params.note ?? "");
  return decodeSeasonalJson<AnalyticalPreparation>(
    await fetch(
      `${vamApiBase}${seasonalWorkspaceClient.sessionPath(sessionId)}/maps`,
      {
        method: "POST",
        body: form,
      },
    ),
  );
}

export async function deleteSeasonalMap(
  sessionId: string,
  figureId: string,
): Promise<AnalyticalPreparation> {
  return decodeSeasonalJson<AnalyticalPreparation>(
    await fetch(
      `${vamApiBase}${seasonalWorkspaceClient.sessionPath(sessionId)}/maps/${encodeURIComponent(figureId)}`,
      { method: "DELETE" },
    ),
  );
}

export async function startSeasonalExtraction(
  sessionId: string,
  payload: {
    request_id?: string;
    expected_session_revision: number;
    timeout_seconds?: number;
  },
): Promise<AcceptedOperation> {
  return seasonalWorkspaceClient.command<"AcceptedOperation">(
    `${seasonalWorkspaceClient.sessionPath(sessionId)}/extract`,
    {
      request_id: payload.request_id ?? requestId(),
      expected_session_revision: payload.expected_session_revision,
      timeout_seconds: payload.timeout_seconds ?? 600,
    },
    sessionId,
  );
}

export async function listSeasonalEvidenceVersions(
  sessionId: string,
  signal?: AbortSignal,
): Promise<EvidenceVersionSummary[]> {
  return decodeSeasonalJson<EvidenceVersionSummary[]>(
    await fetch(
      `${vamApiBase}${seasonalWorkspaceClient.sessionPath(sessionId)}/evidence-versions`,
      { signal },
    ),
  );
}

export async function getSeasonalEvidenceVersion(
  sessionId: string,
  versionNumber: number,
  signal?: AbortSignal,
): Promise<EvidenceVersionRecord> {
  return decodeSeasonalJson<EvidenceVersionRecord>(
    await fetch(
      `${vamApiBase}${seasonalWorkspaceClient.sessionPath(sessionId)}/evidence-versions/${versionNumber}`,
      { signal },
    ),
  );
}

export async function submitSeasonalEvidenceFeedback(
  sessionId: string,
  payload: {
    request_id?: string;
    expected_session_revision: number;
    version_number: number;
    comments: string;
    timeout_seconds?: number;
  },
): Promise<AcceptedOperation> {
  return seasonalWorkspaceClient.command<"AcceptedOperation">(
    `${seasonalWorkspaceClient.sessionPath(sessionId)}/evidence/feedback`,
    {
      request_id: payload.request_id ?? requestId(),
      expected_session_revision: payload.expected_session_revision,
      version_number: payload.version_number,
      comments: payload.comments,
      timeout_seconds: payload.timeout_seconds ?? 600,
    },
    sessionId,
  );
}

export async function confirmSeasonalEvidence(
  sessionId: string,
  payload: {
    request_id?: string;
    expected_session_revision: number;
    version_number: number;
    confirmed: boolean;
  },
): Promise<AcceptedOperation> {
  return seasonalWorkspaceClient.command<"AcceptedOperation">(
    `${seasonalWorkspaceClient.sessionPath(sessionId)}/evidence/confirm`,
    {
      request_id: payload.request_id ?? requestId(),
      expected_session_revision: payload.expected_session_revision,
      version_number: payload.version_number,
      confirmed: payload.confirmed,
    },
    sessionId,
  );
}

export async function listSeasonalOperations(
  sessionId: string,
  signal?: AbortSignal,
): Promise<SessionOperations> {
  return seasonalWorkspaceClient.read<"SessionOperations">(
    `${seasonalWorkspaceClient.sessionPath(sessionId)}/operations`,
    signal,
  );
}

export async function retrySeasonalOperation(
  sessionId: string,
  operationId: string,
  payload: {
    request_id?: string;
    expected_session_revision: number;
    expected_operation_attempt?: number;
    timeout_seconds?: number;
  },
): Promise<AcceptedOperation> {
  return seasonalWorkspaceClient.command<"AcceptedOperation">(
    `${seasonalWorkspaceClient.sessionPath(sessionId)}/operations/${encodeURIComponent(operationId)}/retry`,
    {
      request_id: payload.request_id ?? requestId(),
      expected_session_revision: payload.expected_session_revision,
      ...(payload.expected_operation_attempt !== undefined
        ? { expected_operation_attempt: payload.expected_operation_attempt }
        : {}),
      ...(payload.timeout_seconds !== undefined
        ? { timeout_seconds: payload.timeout_seconds }
        : {}),
    },
    sessionId,
  );
}

export function seasonalArtifactUrl(
  sessionId: string,
  artifactId: string,
): string {
  return seasonalWorkspaceClient.artifactUrl(sessionId, artifactId);
}
