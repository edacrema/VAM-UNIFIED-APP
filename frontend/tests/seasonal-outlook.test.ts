import { afterEach, describe, expect, it, vi } from "vitest";
import { getSeasonalSummary } from "../src/api/client";
import { resolveRoute } from "../src/app/App";
import {
  ApiFailure,
  confirmSeasonalEvidence,
  createSeasonalSession,
  getSeasonalEvidenceVersion,
  getSeasonalInfo,
  listSeasonalEvidenceVersions,
  listSeasonalSessions,
  seasonalArtifactUrl,
  seasonalWorkspaceClient,
  startSeasonalExtraction,
  submitSeasonalEvidenceFeedback,
} from "../src/features/seasonal-outlook/api";
import {
  calendarFor,
  checklist,
  evidenceDiff,
  regionOption,
  resolveLimits,
  seasonMode,
  seasonalLlmDiagnostics,
  suggestedProduct,
  validatePendingMaps,
} from "../src/features/seasonal-outlook/seasonalHelpers";
import type {
  PendingMapItem,
  PublicOperation,
  SeasonalEvidenceDocument,
  SeasonalOperation,
  SeasonalRegion,
} from "../src/features/seasonal-outlook/types";
import { formatReferenceHeading } from "../src/shared-ui/sourceFormat";

afterEach(() => {
  vi.unstubAllGlobals();
});

const SAMPLE_REGION: SeasonalRegion = {
  region_id: "eastern_africa_yemen",
  label: "Eastern Africa and Yemen (AFY)",
  map_codes: ["AFY"],
  optional_map_codes: ["AFE", "YEM"],
  map_selection_note:
    "AFY covers Eastern Africa and Yemen only, without a Horn of Africa section.",
  seasons: [
    {
      season_id: "mam",
      label: "March–May long rains",
      rainy_months: [3, 4, 5],
    },
    {
      season_id: "jjas",
      label: "July–October summer rains",
      rainy_months: [7, 8, 9, 10],
    },
  ],
};

describe("Seasonal Outlook helpers", () => {
  it("suggests product categories only from explicit numbered prefixes", () => {
    expect(suggestedProduct("01_observed__chirps_anom.png")).toBe("observed");
    expect(suggestedProduct("04_seasonal_rain__icpac.webp")).toBe(
      "seasonal_rain",
    );
    expect(suggestedProduct("AFY_rainfall_forecast.png")).toBe("other");
  });

  it("formats region options from first-class map_codes and option_label", () => {
    expect(regionOption(SAMPLE_REGION)).toBe(
      "AFY — Eastern Africa and Yemen (AFY)",
    );
    expect(
      regionOption({ ...SAMPLE_REGION, option_label: "CUSTOM — Label" }),
    ).toBe("CUSTOM — Label");
  });

  it("computes season modes including January wrap-around, widened windows, and overlaps", () => {
    // 2-arg backward compatibility (1-month lead, 1-month closing)
    expect(seasonMode(4, [3, 4, 5])).toBe("past_and_future");
    expect(seasonMode(2, [3, 4, 5])).toBe("future_only");
    expect(seasonMode(6, [3, 4, 5])).toBe("past_only");
    expect(seasonMode(1, [3, 4, 5])).toBe("excluded");
    expect(seasonMode(12, [1, 2, 3])).toBe("future_only");
    expect(seasonMode(1, [10, 11, 12])).toBe("past_only");

    // Widened SO-1.3 windows (3-month pre-season lead, 2-month closing review)
    expect(seasonMode(12, [3, 4, 5], 3, 2)).toBe("future_only");
    expect(seasonMode(1, [3, 4, 5], 3, 2)).toBe("future_only");
    expect(seasonMode(7, [3, 4, 5], 3, 2)).toBe("past_only");
    expect(seasonMode(8, [3, 4, 5], 3, 2)).toBe("excluded");
    // 8-month winter season (Oct-May): month 7 is both +2 closing and -3 lead -> past_and_future
    expect(seasonMode(6, [10, 11, 12, 1, 2, 3, 4, 5], 3, 2)).toBe("past_only");
    expect(seasonMode(7, [10, 11, 12, 1, 2, 3, 4, 5], 3, 2)).toBe(
      "past_and_future",
    );
    expect(seasonMode(8, [10, 11, 12, 1, 2, 3, 4, 5], 3, 2)).toBe(
      "future_only",
    );
    // 9-month season (Mar-Nov): Dec (+1/-3) and Jan (+2/-2) overlap -> past_and_future; Feb (-1) -> future_only
    expect(seasonMode(12, [3, 4, 5, 6, 7, 8, 9, 10, 11], 3, 2)).toBe(
      "past_and_future",
    );
    expect(seasonMode(1, [3, 4, 5, 6, 7, 8, 9, 10, 11], 3, 2)).toBe(
      "past_and_future",
    );
    expect(seasonMode(2, [3, 4, 5, 6, 7, 8, 9, 10, 11], 3, 2)).toBe(
      "future_only",
    );
  });

  it("derives calendar and checklist for a cutoff date and rejects invalid calendar dates", () => {
    const cal = calendarFor(SAMPLE_REGION, "2026-06-15");
    expect(cal.map((c) => c.mode)).toEqual(["past_only", "future_only"]);
    expect(checklist(cal)).toEqual([
      "observed",
      "short_term",
      "mixed",
      "seasonal_rain",
      "seasonal_temperature",
    ]);
    expect(calendarFor(SAMPLE_REGION, "2026-02-30")).toEqual([]);
    const widenedRegion: SeasonalRegion = {
      ...SAMPLE_REGION,
      seasons: SAMPLE_REGION.seasons.map((s) => ({
        ...s,
        preseason_lead_months: 3,
        closing_review_months: 2,
      })),
    };
    // In July: mam (+2 closing -> past_only), jjas (in rainy -> past_and_future)
    expect(
      calendarFor(widenedRegion, "2026-07-15").map((c) => c.mode),
    ).toEqual(["past_only", "past_and_future"]);
  });

  it("computes mechanical evidence diffs across metadata and signals", () => {
    const baseDoc: SeasonalEvidenceDocument = {
      maps: [
        {
          figure_id: "fig_01",
          title_as_read: "MAM Forecast",
          product_kind: "seasonal_rain",
          variable: "rainfall",
          metric: "tercile probability",
          units: "%",
          reference_baseline: "1991-2020",
          period_as_read: "MAM 2026",
          valid_start: "2026-03-01",
          valid_end: "2026-05-31",
          issue_date: "2026-02-20",
          geographic_coverage: "Eastern Africa",
          legend_as_read: "Above / Normal / Below",
          readability: "clear",
          limitations: [],
          signals: [
            {
              evidence_id: "E1",
              geography: "Northern Kenya",
              signal: "below_normal",
              magnitude_as_read: "45%",
              legend_class: "brown",
              location_in_figure: "center",
              confidence: "high",
              limitations: [],
            },
          ],
        },
      ],
    };

    const revisedDoc: SeasonalEvidenceDocument = {
      maps: [
        {
          ...baseDoc.maps[0],
          legend_as_read: "Wetter / Normal / Drier terciles",
          signals: [
            {
              ...baseDoc.maps[0].signals[0],
              magnitude_as_read: "50%",
            },
            {
              evidence_id: "E2",
              geography: "Southern Somalia",
              signal: "below_normal",
              magnitude_as_read: "40%",
              legend_class: "light brown",
              location_in_figure: "east",
              confidence: "medium",
              limitations: [],
            },
          ],
        },
      ],
    };

    const diff = evidenceDiff(baseDoc, revisedDoc);
    expect(diff).toHaveLength(3);
    expect(diff[0]).toMatchObject({
      figure_id: "fig_01",
      target: "metadata",
      field: "legend_as_read",
    });
    expect(diff[1]).toMatchObject({
      figure_id: "fig_01",
      target: "signal",
      evidence_id: "E1",
      action: "modified",
    });
    expect(diff[2]).toMatchObject({
      figure_id: "fig_01",
      target: "signal",
      evidence_id: "E2",
      action: "added",
    });
  });

  it("validates pending map uploads against both legacy and HITL 2.0 StagedMap shapes", () => {
    const fileA = new File([new Uint8Array([1, 2, 3])], "01_observed__a.png", {
      type: "image/png",
    });
    const fileB = new File([new Uint8Array([4, 5, 6])], "02_mixed__b.png", {
      type: "image/png",
    });
    const pending: PendingMapItem[] = [
      {
        localId: "a",
        file: fileA,
        sha256: "hash_saved",
        width: 800,
        height: 600,
        decodeError: null,
        product: "observed",
        issueDate: "2026-03-01",
        note: "",
      },
      {
        localId: "b",
        file: fileB,
        sha256: "hash_new",
        width: 800,
        height: 600,
        decodeError: null,
        product: "mixed",
        issueDate: "2026-03-20",
        note: "",
      },
    ];

    const res = validatePendingMaps(
      pending,
      [
        {
          map_index: 1,
          figure_id: "f01",
          filename: "01_observed__a.png",
          product: "observed",
          product_label: "Observed rainfall (% of average)",
          note: "",
          issue_date: null,
          mime_type: "image/png",
          byte_length: 3,
          sha256: "hash_saved",
          width: 800,
          height: 600,
          image: {
            artifact_id: "art-1",
            sha256: "hash_saved",
            byte_length: 3,
            mime_type: "image/png",
          },
        },
      ],
      "2026-03-10",
    );
    expect(res.skippedAlreadySaved).toHaveLength(1);
    expect(res.readyToUpload).toHaveLength(1);
    expect(res.errors[0]).toContain("cannot be later than report cutoff");
  });

  it("aggregates LLM call diagnostics across both legacy and HITL 2.0 PublicOperation shapes", () => {
    const legacyOps: SeasonalOperation[] = [
      {
        id: "op1",
        phase: "extract",
        action: "extract",
        stages: ["extraction", "refinement"],
        completed: ["extraction"],
        status: "failed",
        created_at: 100,
        deadline: 800,
        timeout: 600,
        calls: [
          {
            call_id: "c1",
            stage: "extraction",
            status: "validated",
            duration_seconds: 4.2,
            model: "gemini-3.1-pro-preview",
          },
          {
            call_id: "c2",
            stage: "refinement",
            status: "failed",
            failure_code: "llm_invalid_json",
            duration_seconds: 2.1,
          },
        ],
      },
    ];
    expect(seasonalLlmDiagnostics(legacyOps)).toMatchObject({
      succeeded_calls: 1,
      failed_calls: 1,
      contract_failed_calls: 1,
    });

    const hitlOps: PublicOperation[] = [
      {
        operation_id: "op-hitl-1",
        session_id: "sess-1",
        request_id: "req-1",
        kind: "prepare",
        status: "awaiting_human",
        attempt: 1,
        timeout_seconds: 600,
        created_at: "2026-09-16T10:00:00Z",
        completed_stages: ["extraction", "review", "refinement"],
        calls: [
          {
            call_id: "call-1",
            operation_id: "op-hitl-1",
            session_id: "sess-1",
            stage: "extraction",
            profile: "vision",
            attempt: 1,
            status: "validated",
            started_at: "2026-09-16T10:00:01Z",
            latency_ms: 3400,
            request_artifact: {
              artifact_id: "a1",
              sha256: "s1",
              byte_length: 10,
              mime_type: "application/json",
            },
          },
        ],
      },
    ];
    const hitlDiag = seasonalLlmDiagnostics(hitlOps);
    expect(hitlDiag?.succeeded_calls).toBe(1);
    expect(hitlDiag?.calls?.[0]).toMatchObject({
      node: "prepare",
      operation: "extraction",
      duration_ms: 3400,
      model: "vision",
    });
  });

  it("formats seasonal_map source citations with full ISO issue date", () => {
    expect(
      formatReferenceHeading({
        label: "S1",
        provider: "seasonal_map",
        title: "Northern Kenya: Below-average rainfall (45-60%)",
        source: "01_observed__chirps.png · observed · May 2026",
        published_date: "2026-06-01",
      }),
    ).toBe(
      "[S1] Northern Kenya: Below-average rainfall (45-60%) — 01_observed__chirps.png · observed · May 2026 (2026-06-01)",
    );
  });

  it("resolves HITL 2.0 ServiceInfo max_* limits cleanly", () => {
    const limits = resolveLimits({
      service: "seasonal_outlook",
      enabled: true,
      regions: [],
      products: {},
      max_maps: 12,
      max_image_bytes: 30_000_000,
      max_total_bytes: 50_000_000,
      max_image_pixels: 45_000_000,
    });
    expect(limits).toEqual({
      maps: 12,
      file_bytes: 30_000_000,
      total_bytes: 50_000_000,
      pixels: 45_000_000,
    });
  });
});

describe("Seasonal Outlook HITL 2.0 routing & API client", () => {
  it("maps /seasonal-outlook and /seasonal-outlook/sessions/:id cleanly", () => {
    expect(resolveRoute("/seasonal-outlook")).toEqual({
      kind: "seasonal-outlook",
      sessionIdFromPath: null,
    });
    expect(resolveRoute("/seasonal-outlook/sessions/so-sess-01")).toEqual({
      kind: "seasonal-outlook",
      sessionIdFromPath: "so-sess-01",
    });
    expect(
      seasonalWorkspaceClient.sessionPath("so-sess-01"),
    ).toBe("/api/v1/seasonal-outlook/sessions/so-sess-01");
    expect(seasonalArtifactUrl("so-sess-01", "art-1")).toContain(
      "/api/v1/seasonal-outlook/sessions/so-sess-01/artifacts/art-1",
    );
  });

  it("targets /api/v1/seasonal-outlook/* exclusively and decodes HITL ErrorResponse envelopes", async () => {
    const calls: Array<{ url: string; method: string; body?: unknown }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        const body =
          typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
        calls.push({ url, method, body });

        if (url.endsWith("/api/v1/seasonal-outlook/info")) {
          return new Response(
            JSON.stringify({
              service: "seasonal_outlook",
              enabled: true,
              regions: [SAMPLE_REGION],
              products: {},
            }),
            { status: 200 },
          );
        }
        if (
          url.endsWith("/api/v1/seasonal-outlook/sessions") &&
          method === "POST"
        ) {
          return new Response(
            JSON.stringify({
              schema_version: "1",
              session_id: "so-1",
              revision: 0,
              region_id: "eastern_africa_yemen",
              region_label: "Eastern Africa and Yemen",
              report_date: "2026-06-15",
              report_month: "2026-06",
              status: "configuring",
            }),
            { status: 201 },
          );
        }
        if (url.includes("/api/v1/seasonal-outlook/sessions?")) {
          return new Response(
            JSON.stringify({ schema_version: "1", sessions: [] }),
            { status: 200 },
          );
        }
        if (url.endsWith("/evidence-versions") && method === "GET") {
          return new Response(JSON.stringify([]), { status: 200 });
        }
        if (url.endsWith("/evidence-versions/2") && method === "GET") {
          return new Response(
            JSON.stringify({
              version_number: 2,
              version_id: "v2",
              stage: "refinement",
              bundle: { maps: [] },
              issue_resolutions: [
                {
                  issue_id: "f01__r001",
                  decision: "corrected",
                  visual_basis: "Legend explicitly prints 40-60% below average.",
                },
              ],
              feedback_resolutions: [],
            }),
            { status: 200 },
          );
        }
        if (url.endsWith("/evidence-versions/3") && method === "GET") {
          return new Response(
            JSON.stringify({
              version_number: 3,
              version_id: "v3",
              stage: "feedback",
              bundle: { maps: [] },
              issue_resolutions: [],
              analyst_comments: "Tighten Northern Kenya range to 45-60%.",
              feedback_resolutions: [
                {
                  analyst_quote: "Tighten Northern Kenya range to 45-60%",
                  decision: "applied",
                  explanation: "Confirmed 45-60% class on map legend.",
                  evidence_ids: ["f01__extract__s001"],
                },
              ],
            }),
            { status: 200 },
          );
        }
        if (
          url.endsWith("/extract") ||
          url.endsWith("/evidence/feedback") ||
          url.endsWith("/evidence/confirm")
        ) {
          return new Response(
            JSON.stringify({
              schema_version: "1",
              operation_id: "op-1",
              session_id: "so-1",
              request_id: "req-1",
              session_revision: 1,
            }),
            { status: 202 },
          );
        }
        return new Response(
          JSON.stringify({
            error: {
              schema_version: "1",
              code: "invalid_region",
              message: "Region is not supported",
              retryable: false,
              issues: [],
            },
          }),
          { status: 422 },
        );
      }),
    );

    const summary = await getSeasonalSummary();
    expect(summary.enabled).toBe(true);

    const info = await getSeasonalInfo();
    expect(info.regions).toHaveLength(1);

    const created = await createSeasonalSession({
      request_id: "req-c",
      region_id: "eastern_africa_yemen",
      report_date: "2026-06-15",
      notes: "Test",
    });
    expect(created.session_id).toBe("so-1");

    await listSeasonalSessions(null, 20);
    await startSeasonalExtraction("so-1", {
      request_id: "req-ext",
      expected_session_revision: 0,
      timeout_seconds: 600,
    });
    await listSeasonalEvidenceVersions("so-1");
    const v2 = await getSeasonalEvidenceVersion("so-1", 2);
    expect(v2.issue_resolutions[0]).toEqual({
      issue_id: "f01__r001",
      decision: "corrected",
      visual_basis: "Legend explicitly prints 40-60% below average.",
    });
    const v3 = await getSeasonalEvidenceVersion("so-1", 3);
    expect(v3.feedback_resolutions[0]).toEqual({
      analyst_quote: "Tighten Northern Kenya range to 45-60%",
      decision: "applied",
      explanation: "Confirmed 45-60% class on map legend.",
      evidence_ids: ["f01__extract__s001"],
    });
    await submitSeasonalEvidenceFeedback("so-1", {
      request_id: "req-fb",
      expected_session_revision: 1,
      version_number: 2,
      comments: "Check Northern Kenya legend",
    });
    await confirmSeasonalEvidence("so-1", {
      request_id: "req-conf",
      expected_session_revision: 2,
      version_number: 3,
      confirmed: true,
    });

    expect(
      calls.every((c) => c.url.includes("/api/v1/seasonal-outlook/")),
    ).toBe(true);
    expect(
      calls.some((c) => /\/seasonal-outlook\/(runs|info)/.test(c.url) && !c.url.includes("/api/v1/")),
    ).toBe(false);

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            error: {
              schema_version: "1",
              code: "ineligible_for_drafting",
              message: "All uploaded maps are unreadable",
              retryable: false,
              issues: [],
            },
          }),
          { status: 422 },
        ),
      ),
    );
    await expect(
      createSeasonalSession({
        region_id: "bad",
        report_date: "2026-06-15",
      }),
    ).rejects.toThrow(ApiFailure);
  });
});
