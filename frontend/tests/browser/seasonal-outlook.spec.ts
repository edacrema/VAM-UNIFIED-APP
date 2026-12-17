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

test("Seasonal Outlook HITL 2.0 handles interrupted upload retry, iterative evidence review & diff, rich-text prose review, and 3-format export", async ({
  page,
}) => {
  const sessionId = "11111111-2222-4333-8444-555555555555";
  const unitId = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
  const sourceId = "99999999-8888-4777-8666-555555555555";
  const manifestId = "77777777-6666-4555-8444-333333333333";
  const snapshotId = "cccccccc-dddd-4eee-8fff-111111111111";

  let uploadCalls = 0;
  let failSecondUploadOnce = true;

  const sessionState: Record<string, unknown> = {
    schema_version: "1",
    session_id: sessionId,
    revision: 0,
    created_at: "2026-06-15T10:00:00Z",
    updated_at: "2026-06-15T10:00:00Z",
    country: "Eastern Africa and Yemen",
    report_title: "Eastern Africa and Yemen Seasonal Outlook · 2026-06",
    region_id: "eastern_africa_yemen",
    region_label: "Eastern Africa and Yemen (AFY)",
    report_date: "2026-06-15",
    report_month: "2026-06",
    notes: "Analyst test package",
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
    status: "configuring",
    active_operation_id: null,
    active_unit_id: null,
    evidence_version_id: null,
    latest_evidence_version: 0,
    confirmed_evidence_version: null,
    confirmed_evidence_sha256: null,
    input_package_artifact: null,
    ordered_unit_ids: [],
    current_report_snapshot_id: null,
    limitations: [],
    available_actions: ["upload_map"],
  };

  const stagedMaps: Array<Record<string, unknown>> = [];
  const prepState = () => ({
    schema_version: "1",
    session_id: sessionId,
    revision: Number(sessionState.revision),
    status: sessionState.evidence_version_id
      ? "ready"
      : sessionState.status === "awaiting_evidence_review"
        ? "awaiting_evidence_review"
        : "configuring",
    retrieval: "ready",
    context_analysis: "ready",
    frozen_evidence_ready: Boolean(sessionState.evidence_version_id),
    graph_namespace: "so-preparation-v1",
    timeout_seconds: 600,
    staged_maps: stagedMaps,
    figures: stagedMaps.map((m) => ({
      figure_id: m.figure_id,
      status: "ready",
      units: m.product_label,
      coverage: { product: m.product_label },
      filename: m.filename,
      product: m.product,
      product_label: m.product_label,
      note: m.note,
      issue_date: m.issue_date,
      mime_type: m.mime_type,
      byte_length: m.byte_length,
      width: m.width,
      height: m.height,
      image: m.image,
      reason: m.product_label,
    })),
    numerical_tables: sessionState.input_package_artifact
      ? [
          {
            name: "input-package.zip",
            label: "Input package (maps + metadata ZIP)",
            artifact: sessionState.input_package_artifact,
          },
        ]
      : [],
    completed_stages:
      Number(sessionState.latest_evidence_version) >= 2
        ? ["extraction", "review", "refinement"]
        : [],
    latest_evidence_version: sessionState.latest_evidence_version,
    confirmed_evidence_version: sessionState.confirmed_evidence_version,
    draft_eligible: true,
    draft_ineligibility_reason: null,
  });

  const versionSummaries: Array<Record<string, unknown>> = [];
  let extractPollCount = 0;
  const versionRecords: Record<number, Record<string, unknown>> = {
    1: {
      schema_version: "1",
      session_id: sessionId,
      version_number: 1,
      version_id: "v1_extraction",
      stage: "extraction",
      created_at: "2026-06-15T10:01:00Z",
      bundle_sha256: "1111".repeat(16),
      bundle_artifact: {
        artifact_id: "art-v1",
        sha256: "1111".repeat(16),
        byte_length: 195,
        mime_type: "application/json",
      },
      bundle: {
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
            legend_as_read: "30-60% below average",
            readability: "readable",
            limitations: [],
            signals: [
              {
                evidence_id: "f01__extract__s001",
                geography: "Northern Kenya",
                signal: "Below-average rainfall",
                magnitude_as_read: "30-60%",
                legend_class: "30-60%",
                location_in_figure: "North",
                confidence: "medium",
                limitations: [],
              },
            ],
          },
        ],
      },
      issue_resolutions: [],
      feedback_resolutions: [],
    },
    2: {
      schema_version: "1",
      session_id: sessionId,
      version_number: 2,
      version_id: "v2_refinement",
      stage: "refinement",
      created_at: "2026-06-15T10:02:00Z",
      bundle_sha256: "aaaa".repeat(16),
      bundle_artifact: {
        artifact_id: "art-v2",
        sha256: "aaaa".repeat(16),
        byte_length: 200,
        mime_type: "application/json",
      },
      bundle: {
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
            readability: "readable",
            limitations: [],
            signals: [
              {
                evidence_id: "f01__extract__s001",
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
      issue_resolutions: [
        {
          issue_id: "f01__r001",
          decision: "corrected",
          visual_basis: "Legend explicitly prints 40-60% below average.",
        },
      ],
      feedback_resolutions: [],
    },
    3: {
      schema_version: "1",
      session_id: sessionId,
      version_number: 3,
      version_id: "v3_feedback",
      stage: "feedback",
      created_at: "2026-06-15T10:04:00Z",
      bundle_sha256: "bbbb".repeat(16),
      bundle_artifact: {
        artifact_id: "art-v3",
        sha256: "bbbb".repeat(16),
        byte_length: 210,
        mime_type: "application/json",
      },
      bundle: {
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
            readability: "readable",
            limitations: [],
            signals: [
              {
                evidence_id: "f01__extract__s001",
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
    },
  };

  let workingDocument = {
    schema_version: "1",
    blocks: [
      {
        schema_version: "1",
        type: "heading",
        level: 2,
        content: [
          {
            schema_version: "1",
            type: "text",
            text: "Below-average MAM rainfall across Northern Kenya ",
            marks: [],
          },
          {
            schema_version: "1",
            type: "citation",
            source_id: sourceId,
          },
        ],
      },
      {
        schema_version: "1",
        type: "paragraph",
        content: [
          {
            schema_version: "1",
            type: "text",
            text: "Northern Kenya recorded 45-60% below-average May rainfall ",
            marks: [],
          },
          {
            schema_version: "1",
            type: "citation",
            source_id: sourceId,
          },
          {
            schema_version: "1",
            type: "text",
            text: ".",
            marks: [],
          },
        ],
      },
    ],
  };

  let unitStatus = "pending";
  let unitRevision = 0;
  let assembled = false;

  const citationSource = {
    schema_version: "1",
    source_id: sourceId,
    label: "S1",
    provider: "seasonal_map",
    title: "Northern Kenya: Below-average rainfall (45-60%)",
    source: "01_observed__chirps.png · observed · May 2026",
    published_date: "2026-06-01",
    url: null,
  };

  const apiOrigin = process.env.MFI_QA_API ?? "http://127.0.0.1:8000";
  await page.route(`${apiOrigin}/api/v1/seasonal-outlook/**`, async (route) => {
    const req = route.request();
    const url = new URL(req.url());
    const path = url.pathname;
    const method = req.method();

    if (path.endsWith("/api/v1/seasonal-outlook/info")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          service: "seasonal_outlook",
          enabled: true,
          regions: [
            {
              region_id: "eastern_africa_yemen",
              label: "Eastern Africa and Yemen (AFY)",
              option_label: "AFY — Eastern Africa and Yemen (AFY)",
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
          max_maps: 12,
          max_image_bytes: 30_000_000,
          max_total_bytes: 50_000_000,
          max_image_pixels: 45_000_000,
        }),
      });
      return;
    }

    if (path.endsWith("/api/v1/seasonal-outlook/sessions") && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ schema_version: "1", sessions: [] }),
      });
      return;
    }

    if (path.endsWith("/api/v1/seasonal-outlook/sessions") && method === "POST") {
      await route.fulfill({
        status: 201,
        contentType: "application/json",
        body: JSON.stringify(sessionState),
      });
      return;
    }

    if (
      path.endsWith(`/api/v1/seasonal-outlook/sessions/${sessionId}`) &&
      method === "GET"
    ) {
      if (sessionState.active_operation_id === "op-ext") {
        extractPollCount += 1;
        if (extractPollCount >= 2) {
          sessionState.active_operation_id = null;
          sessionState.status = "awaiting_evidence_review";
          sessionState.latest_evidence_version = 2;
          if (!versionSummaries.some((v) => v.version_number === 2)) {
            versionSummaries.push({
              version_number: 2,
              version_id: "v2_refinement",
              stage: "refinement",
              created_at: "2026-06-15T10:02:00Z",
              bundle_sha256: "aaaa".repeat(16),
              map_count: 1,
              signal_count: 1,
              readable_signal_count: 1,
              issue_resolution_count: 1,
              feedback_resolution_count: 0,
            });
          }
        }
      }
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(sessionState),
      });
      return;
    }

    if (
      path.endsWith(
        `/api/v1/seasonal-outlook/sessions/${sessionId}/preparation`,
      ) &&
      method === "GET"
    ) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(prepState()),
      });
      return;
    }

    if (
      path.endsWith(`/api/v1/seasonal-outlook/sessions/${sessionId}/maps`) &&
      method === "POST"
    ) {
      uploadCalls += 1;
      if (uploadCalls === 2 && failSecondUploadOnce) {
        failSecondUploadOnce = false;
        await route.fulfill({
          status: 503,
          contentType: "application/json",
          body: JSON.stringify({
            error: {
              schema_version: "1",
              code: "storage_unavailable",
              message: "Temporary storage hiccup.",
              retryable: true,
              issues: [],
            },
          }),
        });
        return;
      }
      const isFirst = stagedMaps.length === 0;
      const hash = isFirst ? HASH_A : HASH_B;
      stagedMaps.push({
        map_index: stagedMaps.length + 1,
        figure_id: isFirst ? "f01" : "f02",
        filename: isFirst
          ? "01_observed__chirps.png"
          : "04_seasonal_rain__icpac.png",
        product: isFirst ? "observed" : "seasonal_rain",
        product_label: isFirst
          ? "Observed rainfall (% of average)"
          : "Seasonal rainfall forecast",
        note: "",
        issue_date: "2026-06-01",
        mime_type: "image/png",
        byte_length: 70,
        sha256: hash,
        width: 2,
        height: 2,
        image: {
          artifact_id: isFirst ? "art-map-1" : "art-map-2",
          sha256: hash,
          byte_length: 70,
          mime_type: "image/png",
        },
      });
      sessionState.revision = Number(sessionState.revision) + 1;
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(prepState()),
      });
      return;
    }

    if (path.includes(`/sessions/${sessionId}/artifacts/`)) {
      await route.fulfill({
        status: 200,
        contentType: "image/png",
        body: ONE_BY_ONE_PNG_A,
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/extract`) &&
      method === "POST"
    ) {
      const extractPayload = route.request().postDataJSON() as {
        expected_session_revision?: number;
      } | null;
      if (
        extractPayload?.expected_session_revision !== undefined &&
        extractPayload.expected_session_revision !== Number(sessionState.revision)
      ) {
        await route.fulfill({
          status: 409,
          contentType: "application/json",
          body: JSON.stringify({
            error: {
              schema_version: "1",
              code: "stale_session_revision",
              message: `Session revision ${extractPayload.expected_session_revision} does not match current revision ${sessionState.revision}.`,
              retryable: false,
              latest_session_revision: Number(sessionState.revision),
              issues: [],
            },
          }),
        });
        return;
      }
      sessionState.revision = Number(sessionState.revision) + 1;
      sessionState.status = "preparing";
      sessionState.active_operation_id = "op-ext";
      sessionState.latest_evidence_version = 1;
      sessionState.input_package_artifact = {
        artifact_id: "art-in-zip",
        sha256: "cccc".repeat(16),
        byte_length: 250,
        mime_type: "application/zip",
      };
      versionSummaries.push({
        version_number: 1,
        version_id: "v1_extraction",
        stage: "extraction",
        created_at: "2026-06-15T10:01:00Z",
        bundle_sha256: "1111".repeat(16),
        map_count: 1,
        signal_count: 1,
        readable_signal_count: 1,
        issue_resolution_count: 0,
        feedback_resolution_count: 0,
      });
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operation_id: "op-ext",
          session_id: sessionId,
          request_id: "req-ext",
          session_revision: sessionState.revision,
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/evidence-versions`) &&
      method === "GET"
    ) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(versionSummaries),
      });
      return;
    }

    if (
      path.includes(`/sessions/${sessionId}/evidence-versions/`) &&
      method === "GET"
    ) {
      const verNum = Number(path.split("/").pop());
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(versionRecords[verNum] ?? versionRecords[2]),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/evidence/feedback`) &&
      method === "POST"
    ) {
      sessionState.revision = Number(sessionState.revision) + 1;
      sessionState.latest_evidence_version = 3;
      versionSummaries.push({
        version_number: 3,
        version_id: "v3_feedback",
        stage: "feedback",
        created_at: "2026-06-15T10:04:00Z",
        bundle_sha256: "bbbb".repeat(16),
        map_count: 1,
        signal_count: 1,
        readable_signal_count: 1,
        issue_resolution_count: 0,
        feedback_resolution_count: 1,
        analyst_comments: "Tighten Northern Kenya range to 45-60%.",
      });
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operation_id: "op-fb",
          session_id: sessionId,
          request_id: "req-fb",
          session_revision: sessionState.revision,
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/evidence/confirm`) &&
      method === "POST"
    ) {
      sessionState.revision = Number(sessionState.revision) + 1;
      sessionState.confirmed_evidence_version = 3;
      sessionState.evidence_version_id = manifestId;
      sessionState.ordered_unit_ids = [unitId];
      sessionState.status = "ready_for_drafting";
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operation_id: "op-conf-ev",
          session_id: sessionId,
          request_id: "req-conf-ev",
          session_revision: sessionState.revision,
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${sessionId}/operations`) && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operations: [
            {
              operation_id: "op-draft-1",
              session_id: sessionId,
              request_id: "req-draft",
              kind: "draft",
              status: "awaiting_human",
              attempt: 1,
              timeout_seconds: 600,
              created_at: "2026-06-15T10:05:00Z",
              completed_stages: ["draft", "report_review", "redraft"],
              calls: [],
            },
          ],
          next_cursor: null,
        }),
      });
      return;
    }

    if (path.includes(`/sessions/${sessionId}/operations/`) && method === "GET") {
      const opId = path.split("/").pop();
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          operation_id: opId,
          session_id: sessionId,
          request_id: "req-draft",
          kind: "draft",
          status: "awaiting_human",
          attempt: 1,
          timeout_seconds: 600,
          created_at: "2026-06-15T10:05:00Z",
          completed_stages: ["draft", "report_review", "redraft"],
          calls: [],
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${sessionId}/sources`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          outcomes: [
            {
              outcome_id: `${sessionId}:seasonal_map`,
              provider: "seasonal_map",
              status: "succeeded",
              revision: 1,
              sources: [citationSource],
            },
          ],
          retry_providers: [],
          citations: [citationSource],
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${sessionId}/evidence`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          evidence_version_id: manifestId,
          session_id: sessionId,
          created_at: "2026-06-15T10:04:30Z",
          confirmed_evidence_version: 3,
          confirmed_evidence_sha256: "bbbb".repeat(16),
          confirmed_bundle_artifact: {
            artifact_id: "art-v3",
            sha256: "bbbb".repeat(16),
            byte_length: 210,
            mime_type: "application/json",
          },
          pack_artifact: {
            artifact_id: "art-pack",
            sha256: "dddd".repeat(16),
            byte_length: 120,
            mime_type: "application/json",
          },
          citations: [citationSource],
          signal_details: [
            {
              source_id: sourceId,
              label: "S1",
              evidence_id: "f01__extract__s001",
              figure_id: "f01",
              product_kind: "observed",
              variable: "Rainfall",
              metric: "% of average",
              units: "%",
              period_as_read: "May 2026",
              issue_date: "2026-06-01",
              readability: "readable",
              geography: "Northern Kenya",
              signal: "Below-average rainfall",
              magnitude_as_read: "45-60%",
              legend_class: "45-60%",
              location_in_figure: "North",
              confidence: "high",
              limitations: [],
              map_image: {
                artifact_id: "art-map-1",
                sha256: HASH_A,
                byte_length: 70,
                mime_type: "image/png",
              },
            },
          ],
          figures: [
            {
              figure_id: "f01",
              status: "ready",
              image: {
                artifact_id: "art-map-1",
                sha256: HASH_A,
                byte_length: 70,
                mime_type: "image/png",
              },
              reason: "Observed rainfall (% of average)",
            },
          ],
          numerical_tables: [],
          relevance: [
            {
              unit_id: unitId,
              source_ids: [sourceId],
              figure_ids: ["f01"],
              artifact_ids: [],
            },
          ],
          source_outcomes: [
            {
              outcome_id: `${sessionId}:seasonal_map`,
              provider: "seasonal_map",
              status: "succeeded",
              revision: 1,
              sources: [citationSource],
            },
          ],
          limitations: [],
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${sessionId}/unit-plan`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          units: [
            {
              unit_id: unitId,
              revision: unitRevision,
              title: "Eastern Africa and Yemen (AFY) Seasonal Outlook",
              status: unitStatus,
              invalidation_reasons: [],
              summary_refresh_required: false,
              dependencies: [],
              working_comment: "",
              confirmed_revision_id:
                unitStatus === "confirmed" ? "rev-1" : null,
            },
          ],
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/drafting/start`) &&
      method === "POST"
    ) {
      sessionState.revision = Number(sessionState.revision) + 1;
      sessionState.status = "awaiting_review";
      sessionState.active_unit_id = unitId;
      unitStatus = "awaiting_review";
      unitRevision = 1;
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operation_id: "op-draft-1",
          session_id: sessionId,
          request_id: "req-draft",
          session_revision: sessionState.revision,
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/units/${unitId}`) &&
      method === "GET"
    ) {
      const revObj = {
        revision_id: "rev-1",
        origin: "initial_model",
        created_at: "2026-06-15T10:05:10Z",
        plain_text:
          "Below-average MAM rainfall across Northern Kenya\nNorthern Kenya recorded 45-60% below-average May rainfall.",
        document: workingDocument,
        comment: null,
      };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          unit: {
            unit_id: unitId,
            revision: unitRevision,
            title: "Eastern Africa and Yemen (AFY) Seasonal Outlook",
            status: unitStatus,
            invalidation_reasons: [],
            summary_refresh_required: false,
            dependencies: [],
            working_comment: "",
            confirmed_revision_id:
              unitStatus === "confirmed" ? "rev-1" : null,
          },
          working_revision: revObj,
          confirmed_revision: unitStatus === "confirmed" ? revObj : null,
          review_id: "review-1",
          history: [revObj],
          reviewer_warnings: [
            {
              code: "so_unsupplied_external_context",
              category: "external_context",
              rule_id: "SO-5.2",
              severity: "warning",
              message:
                "Verify provenance of external climate driver reference before confirming.",
              excerpt: "La Nina",
            },
          ],
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/units/${unitId}/draft`) &&
      method === "PUT"
    ) {
      const body = JSON.parse(req.postData() ?? "{}");
      if (body.document) workingDocument = body.document;
      sessionState.revision = Number(sessionState.revision) + 1;
      unitRevision += 1;
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          session_revision: sessionState.revision,
          unit_revision: unitRevision,
          working_revision: {
            revision_id: "rev-2",
            origin: "human_edit",
            created_at: "2026-06-15T10:06:00Z",
            plain_text: "Updated",
            document: workingDocument,
            comment: body.comment ?? "",
          },
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/units/${unitId}/confirm`) &&
      method === "POST"
    ) {
      sessionState.revision = Number(sessionState.revision) + 1;
      sessionState.status = "review_complete";
      sessionState.active_unit_id = null;
      unitStatus = "confirmed";
      unitRevision += 1;
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          session_revision: sessionState.revision,
          unit_revision: unitRevision,
          next_operation_id: null,
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${sessionId}/reports`) && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          eligible: unitStatus === "confirmed" && !assembled,
          blocking_reason:
            unitStatus !== "confirmed"
              ? "review_incomplete"
              : assembled
                ? "report_already_assembled"
                : null,
          current_snapshot_id: assembled ? snapshotId : null,
          outputs: assembled
            ? [
                {
                  inputs: {
                    snapshot_id: snapshotId,
                    report_version: 1,
                    citations: [citationSource],
                  },
                  snapshot: {
                    snapshot_id: snapshotId,
                    citations: [citationSource],
                  },
                  current: true,
                  exports: [
                    {
                      export_id: "exp-docx",
                      format: "docx",
                      filename: "report.docx",
                    },
                    {
                      export_id: "exp-maps",
                      format: "docx_with_maps",
                      filename: "report-with-maps.docx",
                    },
                    {
                      export_id: "exp-zip",
                      format: "artifacts_zip",
                      filename: "artifacts.zip",
                    },
                  ],
                },
              ]
            : [],
          retry_operations: [],
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/reports/assemble`) &&
      method === "POST"
    ) {
      sessionState.revision = Number(sessionState.revision) + 1;
      sessionState.status = "completed";
      assembled = true;
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operation_id: "op-asm",
          session_id: sessionId,
          request_id: "req-asm",
          session_revision: sessionState.revision,
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${sessionId}/reports/${snapshotId}`) &&
      method === "GET"
    ) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          output: {
            inputs: {
              snapshot_id: snapshotId,
              report_version: 1,
              citations: [citationSource],
            },
            snapshot: {
              snapshot_id: snapshotId,
              citations: [citationSource],
            },
            current: true,
            exports: [
              {
                export_id: "exp-docx",
                format: "docx",
                filename: "report.docx",
              },
              {
                export_id: "exp-maps",
                format: "docx_with_maps",
                filename: "report-with-maps.docx",
              },
              {
                export_id: "exp-zip",
                format: "artifacts_zip",
                filename: "artifacts.zip",
              },
            ],
          },
          document: {
            snapshot_id: snapshotId,
            title: "Eastern Africa and Yemen Seasonal Outlook · 2026-06",
            blocks: [
              {
                kind: "reference",
                source: citationSource,
              },
            ],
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

  await expect(page).toHaveURL(`/seasonal-outlook/sessions/${sessionId}`);

  // Select 2 maps; 2nd upload fails once, retaining unsaved selection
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
  await expect(
    page.getByRole("button", { name: "Start evidence extraction" }),
  ).toBeDisabled();

  // Retry saves only the remaining 1 map
  await page.getByRole("button", { name: "Save 1 map(s) to package" }).click();
  await expect(page.getByText("2 / 12 saved")).toBeVisible();

  await page.getByRole("button", { name: "Start evidence extraction" }).click();
  await expect(page.getByText("Northern Kenya")).toBeVisible();

  // Verify V1 -> V2 auto-advance during polling & V2 issue_resolutions rendering (Defects 1 & 6.1)
  await expect(page.getByLabel("Inspecting evidence version")).toHaveValue("2");
  await expect(page.getByLabel("Compare mechanically against")).toHaveValue("1");
  await page.getByText("Review & feedback resolutions (1)").click();
  await expect(
    page.getByText(/Visual review f01__r001 · corrected:/),
  ).toBeVisible();
  await expect(
    page.getByText("Legend explicitly prints 40-60% below average."),
  ).toBeVisible();

  // Submit feedback revision -> V3 & verify automatic V2 -> V3 advance + feedback_resolutions + mechanical diff
  await page
    .getByLabel("Request evidence revision (analyst comments)")
    .fill("Tighten Northern Kenya range to 45-60%.");
  await page.getByRole("button", { name: "Revise evidence" }).click();
  await expect(page.getByLabel("Inspecting evidence version")).toHaveValue("3");
  await expect(page.getByLabel("Compare mechanically against")).toHaveValue("2");
  await expect(
    page.getByText(/Mechanical version diff \(2 changes\)/),
  ).toBeVisible();
  const resDetails = page
    .locator("details")
    .filter({ hasText: "Review & feedback resolutions (1)" });
  if (!(await resDetails.evaluate((el) => (el as HTMLDetailsElement).open))) {
    await resDetails.locator("summary").click();
  }
  await expect(page.getByText("applied", { exact: true })).toBeVisible();
  await expect(
    page.getByText("Confirmed 45-60% class on map legend."),
  ).toBeVisible();
  await expect(page.getByText("(f01__extract__s001)")).toBeVisible();

  // Confirm map evidence -> freezes EvidenceManifest & opens HitlSessionView
  await page
    .getByRole("checkbox", { name: /I confirm that evidence version V3/ })
    .check();
  await page
    .getByRole("button", { name: "Confirm evidence and freeze workspace" })
    .click();

  // Inside HitlSessionView: start drafting, inspect rich-text draft with [S1] citation, non-blocking warnings banner, confirm, assemble, and check 3 exports
  await page.getByRole("button", { name: "Start report drafting" }).click();
  await expect(
    page.getByText(/Below-average MAM rainfall across Northern Kenya/),
  ).toBeVisible();
  await expect(page.getByTestId("reviewer-warnings-banner")).toBeVisible();
  await expect(page.getByText(/\[SO-5\.2\]/)).toBeVisible();

  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await page.getByRole("button", { name: "Assemble report" }).click();
  await page.getByRole("button", { name: "Preview current report" }).click();

  await expect(
    page.getByRole("button", { name: /Create report\.docx/ }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: /Create report-with-maps\.docx/ }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: /Create artifacts\.zip/ }),
  ).toBeVisible();
});
