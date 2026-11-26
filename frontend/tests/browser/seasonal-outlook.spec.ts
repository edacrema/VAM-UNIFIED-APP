import { createHash } from "node:crypto";
import { crc32, deflateSync } from "node:zlib";
import { expect, test } from "@playwright/test";

function makeSolidPng(r: number, g: number, b: number): Buffer {
  const chunk = (type: string, data: Buffer) => {
    const typeBuf = Buffer.from(type, "ascii");
    const len = Buffer.alloc(4);
    len.writeUInt32BE(data.length, 0);
    const crc = Buffer.alloc(4);
    crc.writeUInt32BE(crc32(Buffer.concat([typeBuf, data])) >>> 0, 0);
    return Buffer.concat([len, typeBuf, data, crc]);
  };
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(2, 0);
  ihdr.writeUInt32BE(2, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 2; // RGB
  const raw = Buffer.from([0, r, g, b, r, g, b, 0, r, g, b, r, g, b]);
  return Buffer.concat([
    Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]),
    chunk("IHDR", ihdr),
    chunk("IDAT", deflateSync(raw)),
    chunk("IEND", Buffer.alloc(0)),
  ]);
}

const ONE_BY_ONE_PNG_A = makeSolidPng(20, 100, 160);
const ONE_BY_ONE_PNG_B = makeSolidPng(180, 90, 30);
const HASH_A = createHash("sha256").update(ONE_BY_ONE_PNG_A).digest("hex");
const HASH_B = createHash("sha256").update(ONE_BY_ONE_PNG_B).digest("hex");

test("Seasonal Outlook workspace handles interrupted upload retry, side-by-side evidence review, version diff, and report delivery", async ({
  page,
}) => {
  const runId = "seasonal_run_001";
  let uploadCalls = 0;
  let failSecondUploadOnce = true;

  const runState: {
    id: string;
    revision: number;
    created_at: number;
    updated_at: number;
    region_id: string;
    region: string;
    report_date: string;
    notes: string;
    status: string;
    maps: Array<{
      name: string;
      object: { key: string; sha256: string; size: number; mime: string };
      product: string;
      issue_date: string | null;
      note: string;
    }>;
    versions: Array<{
      id: string;
      stage: string;
      operation_id: string;
      created_at: number;
    }>;
    current_evidence: string | null;
    confirmation: Record<string, unknown> | null;
    active: string | null;
    operations: Record<string, unknown>;
    artifacts: Record<string, unknown>;
    input_artifact: Record<string, unknown> | null;
  } = {
    id: runId,
    revision: 1,
    created_at: 1770000000,
    updated_at: 1770000000,
    region_id: "eastern_africa_yemen",
    region: "Eastern Africa and Yemen (AFY)",
    report_date: "2026-06-15",
    notes: "Analyst test package",
    status: "preparing",
    maps: [],
    versions: [],
    current_evidence: null,
    confirmation: null,
    active: null,
    operations: {},
    artifacts: {},
    input_artifact: null,
  };

  const versionDocs: Record<string, unknown> = {
    v1_extraction: {
      maps: [
        {
          figure_id: "f01",
          title_as_read: "Observed Rainfall Anomaly",
          product_kind: "observed",
          variable: "Rainfall",
          metric: "% of average",
          units: "%",
          reference_baseline: "1991-2020",
          period_as_read: "May 2026",
          valid_start: "2026-05-01",
          valid_end: "2026-05-31",
          issue_date: "2026-06-01",
          geographic_coverage: "Eastern Africa",
          legend_as_read: "40-60% below average",
          readability: "clear",
          limitations: [],
          signals: [
            {
              evidence_id: "E1",
              geography: "Northern Kenya",
              signal: "Below-average rainfall",
              magnitude_as_read: "40-60%",
              legend_class: "40-60%",
              location_in_figure: "North",
              confidence: "high",
              limitations: [],
            },
          ],
        },
      ],
    },
    v2_feedback: {
      maps: [
        {
          figure_id: "f01",
          title_as_read: "Observed Rainfall Anomaly",
          product_kind: "observed",
          variable: "Rainfall",
          metric: "% of average",
          units: "%",
          reference_baseline: "1991-2020",
          period_as_read: "May 2026",
          valid_start: "2026-05-01",
          valid_end: "2026-05-31",
          issue_date: "2026-06-01",
          geographic_coverage: "Eastern Africa",
          legend_as_read: "Revised 45-60% below average",
          readability: "clear",
          limitations: [],
          signals: [
            {
              evidence_id: "E1",
              geography: "Northern Kenya",
              signal: "Below-average rainfall",
              magnitude_as_read: "45-60%",
              legend_class: "45-60%",
              location_in_figure: "North",
              confidence: "high",
              limitations: [],
            },
          ],
        },
      ],
    },
  };

  const apiOrigin = process.env.MFI_QA_API ?? "http://127.0.0.1:8000";
  await page.route(`${apiOrigin}/seasonal-outlook/**`, async (route) => {
    const req = route.request();
    const url = new URL(req.url());
    const path = url.pathname;
    const method = req.method();

    if (path.endsWith("/seasonal-outlook/info")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          service: "seasonal-outlook",
          enabled: true,
          configuration_errors: [],
          model: "gemini-3.1-pro-preview",
          location: "global",
          regions: [
            {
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
            },
          ],
          products: {
            observed: "Observed rainfall (% of average)",
            short_term: "Pure ten-day forecast",
            mixed: "One-month observations + forecast",
            seasonal_rain: "Seasonal rainfall forecast",
            seasonal_temperature: "Seasonal temperature forecast",
            other: "Other / not yet identified",
          },
          limits: {
            maps: 12,
            file_bytes: 30_000_000,
            total_bytes: 50_000_000,
            pixels: 45_000_000,
          },
        }),
      });
      return;
    }

    if (path.endsWith("/seasonal-outlook/runs") && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify([]),
      });
      return;
    }

    if (path.endsWith("/seasonal-outlook/runs") && method === "POST") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(runState),
      });
      return;
    }

    if (path.endsWith(`/seasonal-outlook/runs/${runId}`) && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(runState),
      });
      return;
    }

    if (
      path.endsWith(`/seasonal-outlook/runs/${runId}/maps`) &&
      method === "POST"
    ) {
      uploadCalls += 1;
      if (uploadCalls === 2 && failSecondUploadOnce) {
        failSecondUploadOnce = false;
        await route.fulfill({
          status: 503,
          contentType: "application/json",
          body: JSON.stringify({ detail: "Temporary storage hiccup." }),
        });
        return;
      }
      const isFirst = runState.maps.length === 0;
      const hash = isFirst ? HASH_A : HASH_B;
      runState.maps.push({
        name: isFirst
          ? "01_observed__chirps.png"
          : "04_seasonal_rain__icpac.png",
        object: {
          key: `k${uploadCalls}`,
          sha256: hash,
          size: 70,
          mime: "image/png",
        },
        product: isFirst ? "observed" : "seasonal_rain",
        issue_date: null,
        note: isFirst ? "" : "ICPAC tercile map",
      });
      runState.revision += 1;
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(runState),
      });
      return;
    }

    if (path.includes(`/seasonal-outlook/runs/${runId}/maps/`)) {
      await route.fulfill({
        status: 200,
        contentType: "image/png",
        body: ONE_BY_ONE_PNG_A,
      });
      return;
    }

    if (path.endsWith(`/seasonal-outlook/runs/${runId}/input`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          case_id: `2026-06-15__eastern_africa_yemen__${runId.slice(0, 8)}`,
          report_date: "2026-06-15",
          report_month: "2026-06",
          region_id: "eastern_africa_yemen",
          region_label: "Eastern Africa and Yemen (AFY)",
          calendar: [
            {
              season_id: "mam",
              label: "March–May long rains",
              rainy_months: [3, 4, 5],
              mode: "past_only",
            },
            {
              season_id: "jjas",
              label: "July–October summer rains",
              rainy_months: [7, 8, 9, 10],
              mode: "future_only",
            },
          ],
          figure_ids: ["f01", "f02"],
          figures: [],
          availability_note: "Cutoff 2026-06-15",
          limitations: [],
        }),
      });
      return;
    }

    if (path.endsWith(`/seasonal-outlook/runs/${runId}/extract`)) {
      runState.revision += 1;
      runState.status = "awaiting_review";
      runState.versions = [
        {
          id: "v1_extraction",
          stage: "refinement",
          operation_id: "op_ext",
          created_at: 1770000100,
        },
      ];
      runState.current_evidence = "v1_extraction";
      runState.input_artifact = {
        key: "in.zip",
        sha256: "abc",
        size: 100,
        mime: "application/zip",
      };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(runState),
      });
      return;
    }

    if (path.includes(`/seasonal-outlook/runs/${runId}/versions/`)) {
      const verId = path.split("/").pop() || "";
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(versionDocs[verId] || versionDocs.v1_extraction),
      });
      return;
    }

    if (path.endsWith(`/seasonal-outlook/runs/${runId}/feedback`)) {
      runState.revision += 1;
      runState.status = "awaiting_review";
      runState.versions.push({
        id: "v2_feedback",
        stage: "feedback",
        operation_id: "op_fb",
        created_at: 1770000200,
      });
      runState.current_evidence = "v2_feedback";
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(runState),
      });
      return;
    }

    if (path.endsWith(`/seasonal-outlook/runs/${runId}/confirm`)) {
      runState.revision += 1;
      runState.status = "completed";
      runState.confirmation = {
        version_id: "v2_feedback",
        evidence_sha256: "deadbeef1234567890",
        confirmed_at: 1770000300,
        request_id: "req_confirm",
      };
      runState.operations = {
        op_rep: {
          id: "op_rep",
          phase: "report",
          action: "confirm",
          stages: ["draft", "report_review", "redraft"],
          completed: ["draft", "report_review", "redraft"],
          status: "completed",
          created_at: 1770000300,
          deadline: 1770002300,
          timeout: 600,
          calls: [],
          output: {
            key: "out.json",
            sha256: "def",
            size: 200,
            mime: "application/json",
          },
        },
      };
      runState.artifacts = {
        "report.docx": {
          key: "r.docx",
          sha256: "111",
          size: 500,
          mime: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        },
        "report-with-maps.docx": {
          key: "rm.docx",
          sha256: "222",
          size: 800,
          mime: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        },
        "artifacts.zip": {
          key: "a.zip",
          sha256: "333",
          size: 1200,
          mime: "application/zip",
        },
      };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(runState),
      });
      return;
    }

    if (path.endsWith(`/seasonal-outlook/runs/${runId}/operations/op_rep`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          operation: runState.operations.op_rep,
          output: {
            report: {
              headline: "Below-average MAM rainfall across Northern Kenya",
              paragraphs: [
                {
                  block_id: "P1",
                  text: "Northern Kenya recorded 45-60% below-average May rainfall.",
                  evidence_ids: ["E1"],
                },
              ],
              limitations: ["Highland local calendars vary across Yemen."],
            },
          },
        }),
      });
      return;
    }

    await route.fulfill({ status: 404, body: "Not mocked" });
  });

  await page.goto("/seasonal-outlook");
  await expect(
    page.getByRole("heading", { name: "Seasonal Outlook Drafter" }),
  ).toBeVisible();

  await page
    .getByLabel("Region (explicit choice required)")
    .selectOption("eastern_africa_yemen");
  await page.getByLabel("Report date & availability cutoff").fill("2026-06-15");
  await page.getByRole("button", { name: "Create analysis package" }).click();

  await expect(page).toHaveURL(`/seasonal-outlook/runs/${runId}`);

  // Select 2 maps; 2nd upload fails once, retaining selection
  const fileInput = page.getByLabel("Add map images");
  await fileInput.setInputFiles([
    {
      name: "01_observed__chirps.png",
      mimeType: "image/png",
      buffer: ONE_BY_ONE_PNG_A,
    },
    {
      name: "04_seasonal_rain__icpac.png",
      mimeType: "image/png",
      buffer: ONE_BY_ONE_PNG_B,
    },
  ]);

  await page.getByRole("button", { name: "Save 2 map(s) to package" }).click();
  await expect(page.getByText(/Temporary storage hiccup/)).toBeVisible();
  // Extraction stays disabled while 1 pending map remains unsaved
  await expect(
    page.getByRole("button", { name: "Start evidence extraction" }),
  ).toBeDisabled();

  // Retry saves only the remaining 1 map
  await page.getByRole("button", { name: "Save 1 map(s) to package" }).click();
  await expect(page.getByText("2 / 12 saved")).toBeVisible();

  await page.getByRole("button", { name: "Start evidence extraction" }).click();

  // Inspect Evidence tab side by side
  await page
    .getByRole("tab", { name: /2\. Evidence and analyst review/ })
    .click();
  await expect(page.getByText("Northern Kenya")).toBeVisible();

  // Submit feedback revision -> v2_feedback & mechanical diff
  await page
    .getByLabel("Request evidence revision (analyst comments)")
    .fill("Tighten Northern Kenya range to 45-60%.");
  await page.getByRole("button", { name: "Revise evidence" }).click();
  await page
    .getByLabel("Inspecting evidence version")
    .selectOption("v2_feedback");
  await page
    .getByLabel("Compare mechanically against")
    .selectOption("v1_extraction");
  await expect(
    page.getByText(/Mechanical version diff \(2 changes\)/),
  ).toBeVisible();

  // Confirm evidence and draft report
  await page
    .getByRole("checkbox", { name: /I confirm that evidence version/ })
    .check();
  await page
    .getByRole("button", { name: "Confirm evidence and draft report" })
    .click();

  // Switch to Report and downloads tab
  await page.getByRole("tab", { name: "3. Report and downloads" }).click();
  await expect(
    page.getByRole("heading", {
      name: "Below-average MAM rainfall across Northern Kenya",
    }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Download report (.docx)" }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Download audit package (.zip)" }),
  ).toBeVisible();
});
