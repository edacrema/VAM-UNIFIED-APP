import { afterEach, describe, expect, it, vi } from "vitest";
import type { components as MfiComponents } from "../src/api/generated";
import type { components as MbComponents } from "../src/api/marketBulletinGenerated";
import { formatEvidenceValues } from "../src/shared-hitl/EvidencePanel";
import { computePreparationProgress } from "../src/shared-hitl/preparationProgress";
import {
  ApiFailure,
  createHitlWorkspaceClient,
  formatApiErrorMessage,
} from "../src/shared-hitl/workspaceClient";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("createHitlWorkspaceClient", () => {
  it("isolates MFI and Market Bulletin session, artifact, and export URLs", () => {
    const mfiClient = createHitlWorkspaceClient<MfiComponents["schemas"]>({
      apiBase: "http://127.0.0.1:8000",
      sessionsBasePath: "/api/v1/mfi/sessions",
    });
    const mbClient = createHitlWorkspaceClient<MbComponents["schemas"]>({
      apiBase: "http://127.0.0.1:8000",
      sessionsBasePath: "/api/v1/market-bulletin/sessions/",
    });

    expect(mfiClient.sessionPath("s-1")).toBe("/api/v1/mfi/sessions/s-1");
    expect(mbClient.sessionPath("s-2")).toBe(
      "/api/v1/market-bulletin/sessions/s-2",
    );
    expect(mbClient.artifactUrl("s-2", "art-9")).toBe(
      "http://127.0.0.1:8000/api/v1/market-bulletin/sessions/s-2/artifacts/art-9",
    );
    expect(mbClient.exportDownloadUrl("s-2", "exp-3")).toBe(
      "http://127.0.0.1:8000/api/v1/market-bulletin/sessions/s-2/exports/exp-3/download",
    );
  });

  it("decodes HITL ErrorResponse envelopes with structured issues into ApiFailure", async () => {
    const mbClient = createHitlWorkspaceClient<MbComponents["schemas"]>({
      apiBase: "http://127.0.0.1:8000",
      sessionsBasePath: "/api/v1/market-bulletin/sessions",
      formatErrorMessage: formatApiErrorMessage,
    });

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            schema_version: "1",
            error: {
              schema_version: "1",
              code: "price_data_missing",
              message: "Reference month price coverage is incomplete",
              retryable: false,
              issues: [
                {
                  schema_version: "1",
                  code: "missing_component",
                  message: "Sorghum missing in 2026-02",
                  field: "time_period",
                  severity: "error",
                },
              ],
            },
          }),
          { status: 409, headers: { "Content-Type": "application/json" } },
        ),
      ),
    );

    await expect(
      mbClient.read<"ReportSession">(mbClient.sessionPath("s-1")),
    ).rejects.toSatisfy((err: unknown) => {
      expect(err).toBeInstanceOf(ApiFailure);
      const failure = err as ApiFailure;
      expect(failure.status).toBe(409);
      expect(failure.detail.code).toBe("price_data_missing");
      expect(failure.detail.issues).toHaveLength(1);
      expect(failure.message).toBe(
        "Reference month price coverage is incomplete (time_period: Sorghum missing in 2026-02)",
      );
      return true;
    });
  });

  it("performs bounded authority verification before replaying an identical request_id", async () => {
    const mbClient = createHitlWorkspaceClient<MbComponents["schemas"]>({
      apiBase: "http://127.0.0.1:8000",
      sessionsBasePath: "/api/v1/market-bulletin/sessions",
    });

    const calls: Array<{ url: string; method: string; body?: unknown }> = [];
    let attempt = 0;

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        const body = init?.body ? JSON.parse(String(init.body)) : undefined;
        calls.push({ url, method, body });

        if (method === "POST") {
          attempt += 1;
          if (attempt === 1) {
            throw new TypeError("Network lost after send");
          }
          return new Response(
            JSON.stringify({
              schema_version: "1",
              request_id: "req-111",
              session_id: "sess-1",
              operation_id: "op-1",
              session_revision: 2,
              replayed: true,
            }),
            { status: 202, headers: { "Content-Type": "application/json" } },
          );
        }

        if (url.endsWith("/api/v1/market-bulletin/sessions/sess-1")) {
          return new Response(
            JSON.stringify({ session_id: "sess-1", revision: 2 }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }

        return new Response(JSON.stringify({ sessions: [] }), { status: 200 });
      }),
    );

    const accepted = await mbClient.command<"AcceptedOperation">(
      "/api/v1/market-bulletin/sessions/sess-1/reports/assemble",
      { request_id: "req-111", expected_session_revision: 1 },
      "sess-1",
    );

    expect(accepted.operation_id).toBe("op-1");
    expect(accepted.replayed).toBe(true);
    expect(calls.map((c) => `${c.method} ${c.url}`)).toEqual([
      "POST http://127.0.0.1:8000/api/v1/market-bulletin/sessions/sess-1/reports/assemble",
      "GET http://127.0.0.1:8000/api/v1/market-bulletin/sessions/sess-1",
      "POST http://127.0.0.1:8000/api/v1/market-bulletin/sessions/sess-1/reports/assemble",
    ]);
    expect(calls[0]?.body).toEqual(calls[2]?.body);
  });

  it("retries loadWorkspaceSnapshot up to 3 times until session revision is coherent", async () => {
    const mbClient = createHitlWorkspaceClient<MbComponents["schemas"]>({
      apiBase: "http://127.0.0.1:8000",
      sessionsBasePath: "/api/v1/market-bulletin/sessions",
    });

    const sessionRevisions = [1, 2, 2, 2]; // Attempt 1 sees 1 -> 2 (drift), Attempt 2 sees 2 -> 2 (coherent)
    let sessionReadIndex = 0;

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url.endsWith("/sessions/sess-9")) {
          const rev = sessionRevisions[sessionReadIndex++] ?? 2;
          return new Response(
            JSON.stringify({
              session_id: "sess-9",
              revision: rev,
              evidence_version_id: "ev-1",
              active_unit_id: "u-1",
              status: "awaiting_review",
            }),
            { status: 200 },
          );
        }
        if (url.endsWith("/preparation")) {
          return new Response(
            JSON.stringify({
              session_id: "sess-9",
              retrieval: "succeeded",
              frozen_evidence_ready: true,
            }),
            { status: 200 },
          );
        }
        if (url.endsWith("/sources")) {
          return new Response(
            JSON.stringify({ outcomes: [], retry_providers: [] }),
            { status: 200 },
          );
        }
        if (url.endsWith("/evidence")) {
          return new Response(
            JSON.stringify({ evidence_version_id: "ev-1", citations: [] }),
            { status: 200 },
          );
        }
        if (url.endsWith("/unit-plan")) {
          return new Response(JSON.stringify({ units: [{ unit_id: "u-1" }] }), {
            status: 200,
          });
        }
        if (url.endsWith("/units/u-1")) {
          return new Response(
            JSON.stringify({
              unit: { unit_id: "u-1", status: "awaiting_review" },
              working_revision: null,
              confirmed_revision: null,
              history: [],
            }),
            { status: 200 },
          );
        }
        return new Response("{}", { status: 404 });
      }),
    );

    const snapshot = await mbClient.loadWorkspaceSnapshot("sess-9");
    expect(snapshot.session.revision).toBe(2);
    expect(sessionReadIndex).toBe(4);
  });
});

describe("shared-hitl formatting & preparation customization", () => {
  it("formats nested objects, primitive arrays, and object arrays cleanly in formatEvidenceValues", () => {
    const rows = formatEvidenceValues({
      schema_version: "1",
      currency: "SSP",
      months: ["2026-01", "2026-02"],
      empty: [],
      series: [{ commodity: "Maize", price: 1200 }],
    });

    expect(rows).toEqual([
      ["currency", "SSP"],
      ["months", "2026-01, 2026-02"],
      ["empty", "—"],
      ["series [1] · commodity", "Maize"],
      ["series [1] · price", "1200"],
    ]);
  });

  it("supports Market Bulletin stage-1 label and message overrides while keeping MFI defaults intact", () => {
    const baseInput = {
      preparation: {
        status: "running" as const,
        analysis: "pending" as const,
        figures: [],
        retrieval: "pending" as const,
        context_analysis: "pending",
        frozen_evidence_ready: false,
        graph_namespace: "mb-preparation-v1",
      },
      sessionStatus: "preparing",
      hasActiveOperation: true,
    };

    const mfiDefault = computePreparationProgress(baseInput);
    expect(mfiDefault.stages[0]?.label).toBe("Statistical analysis");
    expect(mfiDefault.message).toBe(
      "Analyzing MFI market data, dimension scores, and annex coverage…",
    );

    const mbCustomized = computePreparationProgress({
      ...baseInput,
      stageLabels: { analysis: "Data & statistical analysis" },
      analysisActiveMessage:
        "Analyzing monthly price series, food basket costs, and module coverage…",
    });
    expect(mbCustomized.stages[0]?.label).toBe("Data & statistical analysis");
    expect(mbCustomized.message).toBe(
      "Analyzing monthly price series, food basket costs, and module coverage…",
    );
  });
});
