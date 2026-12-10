export interface HitlApiIssueLike {
  code: string;
  message: string;
  field?: string | null;
  severity?: "info" | "warning" | "error";
  schema_version?: "1";
}

export interface HitlApiErrorLike {
  code: string;
  message: string;
  request_id?: string | null;
  retryable: boolean;
  latest_session_revision?: number | null;
  latest_unit_revision?: number | null;
  issues: ReadonlyArray<HitlApiIssueLike>;
  details?: Record<string, unknown>;
  implementation_phase?: string | null;
  schema_version?: "1";
}

export function formatApiErrorMessage(detail: HitlApiErrorLike): string {
  const issueMessages = (detail.issues ?? [])
    .map((issue) =>
      issue.field ? `${issue.field}: ${issue.message}` : issue.message,
    )
    .filter((msg) => Boolean(msg) && msg !== detail.message);
  if (issueMessages.length === 0) return detail.message;
  return `${detail.message} (${issueMessages.join("; ")})`;
}

export class ApiFailure<
  TError extends HitlApiErrorLike = HitlApiErrorLike,
> extends Error {
  constructor(
    public status: number,
    public detail: TError,
    messageOverride?: string,
  ) {
    super(messageOverride ?? detail.message);
  }
}

export const requestId = () => crypto.randomUUID();

export interface HitlWorkspaceSchemaConstraint {
  ApiError: HitlApiErrorLike;
  ErrorResponse: { error: HitlApiErrorLike };
  AcceptedOperation: {
    operation_id: string;
    session_id: string;
    request_id: string;
    session_revision: number;
    replayed?: boolean;
  };
  ReportSession: {
    session_id: string;
    revision: number;
    evidence_version_id?: string | null;
    active_unit_id?: string | null;
  };
  SessionList: {
    sessions: unknown[];
    next_cursor?: string | null;
  };
  AnalyticalPreparation: {
    retrieval: string;
  };
  PublicSourceState: unknown;
  PublicEvidenceManifest: unknown;
  UnitPlan: unknown;
  UnitDetail: unknown;
  PublicOperation: {
    operation_id: string;
    request_id: string;
    kind: string;
    status: string;
  };
  SessionOperations: {
    operations: Array<{
      operation_id: string;
      request_id: string;
      kind: string;
      status: string;
    }>;
    next_cursor?: string | null;
  };
}

export interface HitlWorkspaceClientConfig {
  apiBase: string;
  sessionsBasePath: string;
  sessionTimeoutMs?: number;
  commandTimeoutMs?: number;
  formatErrorMessage?: (detail: HitlApiErrorLike) => string;
}

export type DraftSubmissionResult = {
  operationId?: string;
  rejection?: string;
  unconfirmed?: string;
};

export interface WorkspaceSnapshot<
  TSchema extends HitlWorkspaceSchemaConstraint,
> {
  session: TSchema["ReportSession"];
  preparation: TSchema["AnalyticalPreparation"];
  sources: TSchema["PublicSourceState"] | null;
  evidence: TSchema["PublicEvidenceManifest"] | null;
  plan: TSchema["UnitPlan"] | null;
  detail: TSchema["UnitDetail"] | null;
}

export function createHitlWorkspaceClient<
  TSchema extends HitlWorkspaceSchemaConstraint,
>(config: HitlWorkspaceClientConfig) {
  const apiBase = config.apiBase;
  const sessionsBasePath = config.sessionsBasePath.replace(/\/+$/, "");
  const sessionTimeoutMs = config.sessionTimeoutMs ?? 120_000;
  const commandTimeoutMs = config.commandTimeoutMs ?? 25_000;

  const sessionPath = (id: string) => `${sessionsBasePath}/${id}`;
  const artifactUrl = (sessionId: string, artifactId: string) =>
    `${apiBase}${sessionPath(sessionId)}/artifacts/${artifactId}`;
  const exportDownloadUrl = (sessionId: string, exportId: string) =>
    `${apiBase}${sessionPath(sessionId)}/exports/${exportId}/download`;

  async function decode<T>(response: Response): Promise<T> {
    if (!response.ok) {
      let errorDetail: TSchema["ApiError"] | null = null;
      let fallbackMessage = response.statusText || `HTTP ${response.status}`;
      try {
        const raw = await response.text();
        if (raw) {
          try {
            const parsed = JSON.parse(raw) as {
              error?: TSchema["ApiError"];
              detail?: unknown;
            };
            if (
              parsed &&
              typeof parsed === "object" &&
              parsed.error &&
              typeof parsed.error === "object" &&
              typeof parsed.error.message === "string"
            ) {
              errorDetail = parsed.error;
            } else if (typeof parsed?.detail === "string") {
              fallbackMessage = parsed.detail;
            } else if (parsed?.detail !== undefined) {
              fallbackMessage = JSON.stringify(parsed.detail);
            }
          } catch {
            fallbackMessage = raw;
          }
        }
      } catch {
        // Keep status fallback message
      }
      const resolvedDetail =
        errorDetail ??
        ({
          schema_version: "1",
          code: `http_${response.status}`,
          message: fallbackMessage,
          retryable: response.status >= 500,
          issues: [],
        } as unknown as TSchema["ApiError"]);
      throw new ApiFailure<TSchema["ApiError"]>(
        response.status,
        resolvedDetail,
        config.formatErrorMessage?.(resolvedDetail),
      );
    }
    return response.json() as Promise<T>;
  }

  async function read<K extends keyof TSchema>(
    path: string,
    signal?: AbortSignal,
  ): Promise<TSchema[K]> {
    const timeout = AbortSignal.timeout(sessionTimeoutMs);
    const response = await fetch(apiBase + path, {
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    });
    return decode<TSchema[K]>(response);
  }

  function sendCommand(
    path: string,
    body: unknown,
    method: string,
    timeoutMs: number,
  ) {
    return fetch(apiBase + path, {
      method,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
  }

  async function submitDraft(
    path: string,
    body: unknown,
  ): Promise<DraftSubmissionResult> {
    try {
      const response = await sendCommand(path, body, "POST", sessionTimeoutMs);
      const accepted = await decode<TSchema["AcceptedOperation"]>(response);
      return { operationId: accepted.operation_id };
    } catch (error) {
      if (
        error instanceof ApiFailure &&
        error.status < 500 &&
        error.status !== 408
      ) {
        return { rejection: error.message };
      }
      // A lost response (including a 5xx after commit) is reconciled by request_id.
      return {
        unconfirmed: error instanceof ApiFailure ? error.message : undefined,
      };
    }
  }

  async function findDraftOperation(
    sessionId: string,
    request: string,
    signal?: AbortSignal,
  ): Promise<TSchema["PublicOperation"] | null> {
    let cursor: string | null = null;
    do {
      const page: TSchema["SessionOperations"] =
        await read<"SessionOperations">(
          sessionPath(sessionId) +
            "/operations" +
            (cursor ? `?cursor=${encodeURIComponent(cursor)}` : ""),
          signal,
        );
      const match = (page.operations as Array<TSchema["PublicOperation"]>).find(
        (o) => o.request_id === request && o.kind === "draft",
      );
      if (match) return match;
      cursor = page.next_cursor ?? null;
    } while (cursor);
    return null;
  }

  async function command<K extends keyof TSchema>(
    path: string,
    body: unknown,
    sessionId?: string,
    method = "POST",
  ): Promise<TSchema[K]> {
    const send = () => sendCommand(path, body, method, commandTimeoutMs);
    let response: Response;
    try {
      response = await send();
    } catch (error) {
      // Fetch authority before replaying the identical request identity. This is a
      // bounded command replay, never a provider/operation retry or revised intent.
      if (sessionId) await read<"ReportSession">(sessionPath(sessionId));
      else await read<"SessionList">(sessionsBasePath);
      try {
        response = await send();
      } catch {
        throw error;
      }
    }
    return decode<TSchema[K]>(response);
  }

  async function loadWorkspaceSnapshot(
    sessionId: string,
    signal?: AbortSignal,
  ): Promise<WorkspaceSnapshot<TSchema>> {
    // A worker can publish between separate HTTP reads. Only expose commands and
    // editor authority from one coherent session revision; these retries are reads.
    for (let attempt = 0; attempt < 3; attempt++) {
      const path = sessionPath(sessionId);
      const session = await read<"ReportSession">(path, signal);
      const preparation = await read<"AnalyticalPreparation">(
        path + "/preparation",
        signal,
      );
      const sources =
        preparation.retrieval !== "pending" &&
        preparation.retrieval !== "not_implemented"
          ? await read<"PublicSourceState">(path + "/sources", signal)
          : null;
      const [evidence, plan, detail] = await Promise.all([
        session.evidence_version_id
          ? read<"PublicEvidenceManifest">(path + "/evidence", signal)
          : null,
        session.evidence_version_id
          ? read<"UnitPlan">(path + "/unit-plan", signal)
          : null,
        session.active_unit_id
          ? read<"UnitDetail">(
              path + "/units/" + session.active_unit_id,
              signal,
            )
          : null,
      ]);
      const final = await read<"ReportSession">(path, signal);
      if (final.revision === session.revision) {
        return { session, preparation, sources, evidence, plan, detail };
      }
    }
    throw new Error("Workspace is changing; restoring the latest saved state");
  }

  return {
    apiBase,
    sessionsBasePath,
    sessionPath,
    artifactUrl,
    exportDownloadUrl,
    decode,
    read,
    command,
    submitDraft,
    findDraftOperation,
    loadWorkspaceSnapshot,
  };
}

export type HitlWorkspaceClient<TSchema extends HitlWorkspaceSchemaConstraint> =
  ReturnType<typeof createHitlWorkspaceClient<TSchema>>;
