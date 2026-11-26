import { describe, expect, it } from "vitest";
import {
  calendarFor,
  checklist,
  evidenceDiff,
  regionOption,
  seasonMode,
  seasonalLlmDiagnostics,
  suggestedProduct,
  validatePendingMaps,
} from "../src/features/seasonal-outlook/seasonalHelpers";
import type {
  PendingMapItem,
  SeasonalEvidenceDocument,
  SeasonalOperation,
  SeasonalRegion,
} from "../src/features/seasonal-outlook/types";

const SAMPLE_REGION: SeasonalRegion = {
  region_id: "eastern_africa_yemen",
  label: "Eastern Africa and Yemen (AFY)",
  map_codes: ["EAF"],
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

  it("formats region options including AFY override", () => {
    expect(regionOption(SAMPLE_REGION)).toBe(
      "AFY — Eastern Africa and Yemen (AFY)",
    );
  });

  it("computes season modes including January wrap-around", () => {
    expect(seasonMode(4, [3, 4, 5])).toBe("past_and_future");
    expect(seasonMode(2, [3, 4, 5])).toBe("future_only");
    expect(seasonMode(6, [3, 4, 5])).toBe("past_only");
    expect(seasonMode(1, [3, 4, 5])).toBe("excluded");
    // Wrap-around: rainy season starting in January -> December is future_only
    expect(seasonMode(12, [1, 2, 3])).toBe("future_only");
    // Wrap-around: rainy season ending in December -> January is past_only
    expect(seasonMode(1, [10, 11, 12])).toBe("past_only");
  });

  it("derives calendar and checklist for a cutoff date", () => {
    const cal = calendarFor(SAMPLE_REGION, "2026-06-15");
    expect(cal.map((c) => c.mode)).toEqual(["past_only", "future_only"]);
    expect(checklist(cal)).toEqual([
      "observed",
      "short_term",
      "mixed",
      "seasonal_rain",
      "seasonal_temperature",
    ]);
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

  it("validates pending map uploads and skips already saved hashes", () => {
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
          name: "01_observed__a.png",
          object: {
            key: "k1",
            sha256: "hash_saved",
            size: 3,
            mime: "image/png",
          },
          product: "observed",
          issue_date: null,
          note: "",
        },
      ],
      "2026-03-10",
    );
    expect(res.skippedAlreadySaved).toHaveLength(1);
    expect(res.readyToUpload).toHaveLength(1);
    expect(res.errors[0]).toContain("cannot be later than report cutoff");
  });

  it("aggregates LLM call diagnostics across seasonal operations", () => {
    const ops: SeasonalOperation[] = [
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
            model: "gemini-2.5-pro",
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
    const diag = seasonalLlmDiagnostics(ops);
    expect(diag).toMatchObject({
      succeeded_calls: 1,
      failed_calls: 1,
      contract_failed_calls: 1,
    });
    expect(diag?.calls).toHaveLength(2);
  });
});
