import type { components } from "./generated";
import { apiBase } from "./client";
export type Schema = components["schemas"];
export class ApiFailure extends Error {
  constructor(
    public status: number,
    public detail: Schema["ApiError"],
  ) {
    super(detail.message);
  }
}
export const requestId = () => crypto.randomUUID();
export const sessionPath = (id: string) => `/api/v1/mfi/sessions/${id}`;
const sessionTimeoutMs = 120_000;
export async function read<K extends keyof Schema>(
  path: string,
  signal?: AbortSignal,
): Promise<Schema[K]> {
  const timeout = AbortSignal.timeout(sessionTimeoutMs);
  const response = await fetch(apiBase + path, {
    signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
  });
  return decode<Schema[K]>(response);
}
async function decode<T>(response: Response): Promise<T> {
  if (!response.ok) {
    const body = (await response.json()) as Schema["ErrorResponse"];
    throw new ApiFailure(response.status, body.error);
  }
  return response.json() as Promise<T>;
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

export async function submitDraft(path: string, body: unknown) {
  try {
    const response = await sendCommand(path, body, "POST", sessionTimeoutMs);
    const accepted = await decode<Schema["AcceptedOperation"]>(response);
    return { operationId: accepted.operation_id };
  } catch (error) {
    if (
      error instanceof ApiFailure &&
      error.status < 500 &&
      error.status !== 408
    )
      return { rejection: error.message };
    // A lost response (including a 5xx after commit) is reconciled by request_id.
    return {
      unconfirmed: error instanceof ApiFailure ? error.message : undefined,
    };
  }
}

export async function findDraftOperation(
  sessionId: string,
  request: string,
  signal: AbortSignal,
) {
  let cursor: string | null = null;
  do {
    const page: Schema["SessionOperations"] = await read<"SessionOperations">(
      sessionPath(sessionId) +
        "/operations" +
        (cursor ? `?cursor=${encodeURIComponent(cursor)}` : ""),
      signal,
    );
    const match = page.operations.find(
      (o) => o.request_id === request && o.kind === "draft",
    );
    if (match) return match;
    cursor = page.next_cursor ?? null;
  } while (cursor);
  return null;
}

export async function command<K extends keyof Schema>(
  path: string,
  body: unknown,
  sessionId?: string,
  method = "POST",
): Promise<Schema[K]> {
  const send = () => sendCommand(path, body, method, 25000);
  let response: Response;
  try {
    response = await send();
  } catch (error) {
    // Fetch authority before replaying the identical request identity. This is a
    // bounded command replay, never a provider/operation retry or revised intent.
    if (sessionId) await read<"ReportSession">(sessionPath(sessionId));
    else await read<"SessionList">("/api/v1/mfi/sessions");
    try {
      response = await send();
    } catch {
      throw error;
    }
  }
  return decode<Schema[K]>(response);
}
export async function upload(file: File): Promise<Schema["ValidationPreview"]> {
  const data = new FormData();
  data.append("file", file);
  data.append("request_id", requestId());
  return decode<Schema["ValidationPreview"]>(
    await fetch(apiBase + "/api/v1/mfi/validate-csv", {
      method: "POST",
      body: data,
      // Uploading up to 10 MiB and validating the complete assessment can take
      // longer than a normal API read, especially on a busy local machine.
      signal: AbortSignal.timeout(120000),
    }),
  );
}
export const artifactUrl = (session: string, artifact: string) =>
  apiBase + sessionPath(session) + "/artifacts/" + artifact;
