import { expect, test } from "@playwright/test";
import type { CanonicalDocument } from "../../src/shared-hitl/codec";

const PNG_1X1_BYTES = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
  "base64",
);

const SESSION_ID = "11111111-1111-4111-8111-111111111111";
const VALIDATION_ID = "22222222-2222-4222-8222-222222222222";
const EVIDENCE_ID = "33333333-3333-4333-8333-333333333333";
const SOURCE_1_ID = "44444444-4444-4444-8444-444444444401";
const OUTCOME_RW_ID = "55555555-5555-4555-8555-555555555501";
const OUTCOME_SR_ID = "55555555-5555-4555-8555-555555555502";

const UNIT_COMMODITY_ID = "66666666-6666-4666-8666-666666666601";
const UNIT_FX_ID = "66666666-6666-4666-8666-666666666602";
const UNIT_OVERVIEW_ID = "66666666-6666-4666-8666-666666666603";
const UNIT_HIGHLIGHTS_ID = "66666666-6666-4666-8666-666666666604";

const ART_FX_IMG = "77777777-7777-4777-8777-777777777701";
const ART_FX_JSON = "77777777-7777-4777-8777-777777777702";
const ART_BASKET_IMG = "77777777-7777-4777-8777-777777777703";
const ART_BASKET_JSON = "77777777-7777-4777-8777-777777777704";
const ART_TABLE_CSV = "77777777-7777-4777-8777-777777777705";
const ART_SCOPE = "77777777-7777-4777-8777-777777777706";
const ART_DATASET = "77777777-7777-4777-8777-777777777707";
const ART_PROFILE = "77777777-7777-4777-8777-777777777708";
const ART_BASKET_TABLE = "77777777-7777-4777-8777-777777777709";
const ART_EXPORT_DOCX = "77777777-7777-4777-8777-777777777710";

const SNAPSHOT_ID = "88888888-8888-4888-8888-888888888801";
const EXPORT_ID = "99999999-9999-4999-8999-999999999901";

function artifactRef(id: string, mime = "application/json") {
  return {
    schema_version: "1" as const,
    artifact_id: id,
    mime_type: mime,
    sha256: "a".repeat(64),
    size: 128,
  };
}

function docWithCitation(text: string, withCitation = true): CanonicalDocument {
  return {
    schema_version: "1",
    blocks: [
      {
        schema_version: "1",
        type: "paragraph",
        content: [
          {
            schema_version: "1",
            type: "text",
            text,
            marks: [],
            href: null,
          },
          ...(withCitation
            ? [
                {
                  schema_version: "1" as const,
                  type: "citation" as const,
                  source_id: SOURCE_1_ID,
                },
              ]
            : []),
        ],
      },
    ],
  };
}

function docPlainText(doc: CanonicalDocument): string {
  return doc.blocks
    .flatMap((b) =>
      "items" in b ? b.items.flatMap((i) => i.content) : b.content,
    )
    .map((part) => (part.type === "citation" ? "[S1]" : part.text))
    .join("");
}

test("Scenario 1: Setup configures secondary basket, refreshes DataBridges, validates scope, invalidates on scope mutation, and creates a session", async ({
  page,
}) => {
  let secondaryBasket: Record<string, unknown> | null = null;
  const reportableMonthMethods: string[] = [];
  let legacyCalls = 0;

  page.on("request", (req) => {
    if (req.url().includes("/market-monitor/")) {
      legacyCalls += 1;
    }
  });

  const primaryBasket = {
    basket_version_id: "primary-v1",
    country_iso3: "SSD",
    version_number: 1,
    basket_role: "primary",
    basket_name: "MEB",
    short_description: "National reference basket.",
    scope_type: "national",
    regions: [],
    status: "active",
    created_at: "2026-02-01T00:00:00Z",
    created_by_user_id: "web",
    items: [
      {
        basket_item_id: "bi-1",
        basket_version_id: "primary-v1",
        commodity_id: 1,
        commodity_name: "Maize",
        commodity_name_snapshot: "Maize",
        databridges_unit: "kg",
        unit: "kg",
        sort_order: 0,
        weight_quantity: 10,
      },
    ],
  };

  await page.route("**/api/v1/market-bulletin/**", async (route) => {
    const req = route.request();
    const url = new URL(req.url());
    const path = url.pathname;
    const method = req.method();

    if (path.endsWith("/market-bulletin/health")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          status: "ok",
          api_version: "1",
          service: "market_bulletin",
          runtime_mode: "local",
          market_data_available: true,
          basket_store_available: true,
        }),
      });
      return;
    }

    if (path.endsWith("/market-bulletin/cache/status")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          source: "PriceCache",
          status: "ready",
          has_active_cache: true,
          active_version_id: "cache-v1",
          active_country_count: 1,
          rows_prices: 450,
          warnings: [],
          operator_warnings: [],
        }),
      });
      return;
    }

    if (path.endsWith("/market-bulletin/countries")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          countries: [
            {
              name: "South Sudan",
              iso3: "SSD",
              has_data: true,
              currency_code: "SSP",
              currency_name: "South Sudanese Pound",
              source: "PriceCache",
            },
          ],
          cache_status: {
            source: "PriceCache",
            has_active_cache: true,
            active_version_id: "cache-v1",
          },
          warnings: [],
          operator_warnings: [],
        }),
      });
      return;
    }

    if (path.endsWith("/market-bulletin/sessions") && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          sessions: [],
          next_cursor: null,
        }),
      });
      return;
    }

    if (path.includes("/countries/South%20Sudan/metadata")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          country: "South Sudan",
          iso3: "SSD",
          currency: { code: "SSP", name: "South Sudanese Pound" },
          commodities: [
            {
              id: 1,
              name: "Maize",
              category: "cereals",
              unit: "kg",
              priced: true,
            },
            {
              id: 2,
              name: "Beans",
              category: "pulses",
              unit: "kg",
              priced: true,
            },
            {
              id: 3,
              name: "Sorghum",
              category: "cereals",
              unit: "kg",
              priced: true,
            },
          ],
          unpriced_commodities: [],
          units: [],
          commodity_categories: {
            cereals: ["Maize", "Sorghum"],
            pulses: ["Beans"],
          },
          default_commodities: ["Maize", "Sorghum"],
          regions: ["Central Equatoria", "Western Bahr el Ghazal"],
          markets: [],
          metadata_price_window: { bounded: true, source: "PriceCache" },
          latest_cached_date: "2026-02",
          cache_version_id: "cache-v1",
          source: "PriceCache",
          cache_status: { source: "PriceCache", has_active_cache: true },
          warnings: [],
          operator_warnings: [],
        }),
      });
      return;
    }

    if (path.endsWith("/countries/South%20Sudan/baskets") && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          country: "South Sudan",
          iso3: "SSD",
          primary: primaryBasket,
          secondary: secondaryBasket,
          needs_primary_setup: false,
          has_secondary: Boolean(secondaryBasket),
          second_basket_enabled: true,
        }),
      });
      return;
    }

    if (
      path.endsWith("/countries/South%20Sudan/baskets/secondary") &&
      method === "POST"
    ) {
      const body = JSON.parse(req.postData() || "{}") as {
        basket_name: string;
        short_description: string;
        scope_type: string;
        regions: string[];
        items: Array<{ commodity_id: number; weight_quantity: number }>;
      };
      secondaryBasket = {
        basket_version_id: "secondary-v2",
        country_iso3: "SSD",
        version_number: 2,
        basket_role: "secondary",
        basket_name: body.basket_name,
        short_description: body.short_description,
        scope_type: body.scope_type,
        regions: body.regions,
        status: "active",
        created_at: "2026-02-02T00:00:00Z",
        created_by_user_id: "web",
        items: body.items.map((it, idx) => ({
          basket_item_id: `bi-sec-${idx}`,
          basket_version_id: "secondary-v2",
          commodity_id: it.commodity_id,
          commodity_name: it.commodity_id === 2 ? "Beans" : "Maize",
          commodity_name_snapshot: it.commodity_id === 2 ? "Beans" : "Maize",
          databridges_unit: "kg",
          unit: "kg",
          sort_order: idx,
          weight_quantity: it.weight_quantity,
        })),
      };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          country: "South Sudan",
          iso3: "SSD",
          primary: primaryBasket,
          secondary: secondaryBasket,
          needs_primary_setup: false,
          has_secondary: true,
          second_basket_enabled: true,
        }),
      });
      return;
    }

    if (path.endsWith("/countries/South%20Sudan/reportable-months")) {
      reportableMonthMethods.push(method);
      const body = JSON.parse(req.postData() || "{}") as {
        include_secondary_basket?: boolean;
      };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(
          body.include_secondary_basket && secondaryBasket
            ? {
                country: "South Sudan",
                iso3: "SSD",
                applicable_regions: {
                  primary: ["Central Equatoria", "Western Bahr el Ghazal"],
                  secondary: ["Central Equatoria", "Western Bahr el Ghazal"],
                },
                missing_by_basket_and_month: {},
                reportable_months: ["2026-01"],
                latest_reportable_month: "2026-01",
                latest_primary_reportable_month: "2026-02",
                latest_secondary_reportable_month: "2026-01",
                latest_joint_reportable_month: "2026-01",
                latest_cached_month: "2026-02",
              }
            : {
                country: "South Sudan",
                iso3: "SSD",
                applicable_regions: {
                  primary: ["Central Equatoria", "Western Bahr el Ghazal"],
                  secondary: [],
                },
                missing_by_basket_and_month: {},
                reportable_months: ["2026-02", "2026-01"],
                latest_reportable_month: "2026-02",
                latest_primary_reportable_month: "2026-02",
                latest_cached_month: "2026-02",
              },
        ),
      });
      return;
    }

    if (path.endsWith("/countries/South%20Sudan/reportable-months/refresh")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          country: "South Sudan",
          iso3: "SSD",
          status: "no_update",
          rows_saved: 0,
        }),
      });
      return;
    }

    if (path.endsWith("/market-bulletin/validate-scope") && method === "POST") {
      const cmd = JSON.parse(req.postData() || "{}") as {
        language: string;
        enabled_modules: string[];
      };
      const evals = cmd.enabled_modules.map((mod) =>
        mod === "exchange_rate"
          ? {
              schema_version: "1",
              module_id: "exchange_rate",
              requested: true,
              status: "eligible",
              source: "DataBridges FX",
            }
          : {
              schema_version: "1",
              module_id: mod,
              requested: true,
              status: "not_applicable",
              reason_code: "no_module_prices",
              limitation:
                "No diesel or petrol retail price observations found in 2026-01.",
            },
      );
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          validation_id: VALIDATION_ID,
          valid: true,
          replayed: false,
          scope_sha256: "b".repeat(64),
          country: "South Sudan",
          iso3: "SSD",
          time_period: "2026-01",
          requested_language: cmd.language,
          resolved_language: cmd.language === "auto" ? "en" : cmd.language,
          locale: "fr_FR",
          language_source: "explicit",
          currency_code: "SSP",
          currency_name: "South Sudanese Pound",
          cache_version_id: "cache-v1",
          primary_basket: {
            schema_version: "1",
            role: "primary",
            basket_version_id: "primary-v1",
            version_number: 1,
            basket_name: "MEB",
            scope_type: "national",
            configured_regions: [],
            applicable_regions: ["Central Equatoria", "Western Bahr el Ghazal"],
            component_commodity_ids: [1],
            component_names: ["Maize"],
          },
          secondary_basket_included: true,
          secondary_basket: {
            schema_version: "1",
            role: "secondary",
            basket_version_id: "secondary-v2",
            version_number: 2,
            basket_name: "Urban basket",
            scope_type: "national",
            configured_regions: [],
            applicable_regions: ["Central Equatoria", "Western Bahr el Ghazal"],
            component_commodity_ids: [2],
            component_names: ["Beans"],
          },
          admin1_regions: ["Central Equatoria", "Western Bahr el Ghazal"],
          basket_commodity_ids: [1, 2],
          additional_commodity_ids: [3],
          resolved_commodity_names: ["Maize", "Beans", "Sorghum"],
          requested_modules: cmd.enabled_modules,
          eligible_modules: cmd.enabled_modules.includes("exchange_rate")
            ? ["exchange_rate"]
            : [],
          module_evaluations: evals,
          price_gap_summary: {
            schema_version: "1",
            reference_month: "2026-01",
            window_start: "2025-01",
            window_end: "2026-01",
            backfill_attempted: false,
            backfill_rows_fetched: 0,
            soft_gap_commodities: [],
          },
          warnings: [],
          limitations: [],
        }),
      });
      return;
    }

    if (path.endsWith("/market-bulletin/sessions") && method === "POST") {
      const body = JSON.parse(req.postData() || "{}") as {
        validated_scope_id: string;
        report_title: string | null;
      };
      expect(body.validated_scope_id).toBe(VALIDATION_ID);
      expect(body.report_title).toBe(
        "Bulletin des prix — Soudan du Sud (Janvier 2026)",
      );
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          request_id: "req-sess-1",
          session_id: SESSION_ID,
          operation_id: "op-prep-1",
          session_revision: 1,
          replayed: false,
        }),
      });
      return;
    }

    // Minimal session read after navigation to /price-bulletin/sessions/:id
    if (path.endsWith(`/sessions/${SESSION_ID}`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          session_id: SESSION_ID,
          revision: 1,
          created_at: "2026-02-05T10:00:00Z",
          updated_at: "2026-02-05T10:00:00Z",
          validated_scope_id: VALIDATION_ID,
          scope_sha256: "b".repeat(64),
          country: "South Sudan",
          iso3: "SSD",
          time_period: "2026-01",
          language: "fr",
          locale: "fr_FR",
          currency_code: "SSP",
          primary_basket_version_id: "primary-v1",
          secondary_basket_included: true,
          secondary_basket_version_id: "secondary-v2",
          requested_modules: ["exchange_rate"],
          eligible_modules: ["exchange_rate"],
          retrieval_period: {
            schema_version: "1",
            start: "2025-12-01",
            end: "2026-01-31",
          },
          scope_artifact: artifactRef(ART_SCOPE),
          dataset_artifact: artifactRef(ART_DATASET),
          report_title: "Bulletin des prix — Soudan du Sud (Janvier 2026)",
          configuration_version: "mb-config-v1",
          analytical_version: "mb-analytics-v1",
          prompt_version: "mb-prompt-v1",
          evidence_version_id: null,
          ordered_unit_ids: [],
          active_unit_id: null,
          status: "preparing",
          active_operation_id: "op-prep-1",
          limitations: [],
          current_report_snapshot_id: null,
          available_actions: [],
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/preparation`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          session_id: SESSION_ID,
          revision: 1,
          validated_scope_id: VALIDATION_ID,
          scope_sha256: "b".repeat(64),
          status: "running",
          analysis: "pending",
          scope_artifact: artifactRef(ART_SCOPE),
          dataset_artifact: artifactRef(ART_DATASET),
          numerical_tables: [],
          figures: [],
          diagnostics: [],
          retrieval: "pending",
          context_analysis: "pending",
          frozen_evidence_ready: false,
          graph_namespace: "mb-preparation-v1",
        }),
      });
      return;
    }

    await route.fulfill({ status: 404, body: "Not mocked" });
  });

  await page.goto("/price-bulletin");
  await expect(
    page.getByRole("heading", { name: "Price Bulletin Drafter" }),
  ).toBeVisible();
  await expect(page.getByLabel("Country", { exact: true })).toHaveValue(
    "South Sudan",
  );

  // Create session starts disabled before scope validation
  const createButton = page.getByRole("button", {
    name: "Create session",
    exact: true,
  });
  await expect(createButton).toBeDisabled();

  // Configure & publish a second basket
  await page.getByRole("button", { name: "Add second basket" }).click();
  const secondaryCard = page.getByRole("region", {
    name: "Second basket configuration",
  });
  await secondaryCard.getByLabel("Basket name").fill("Urban basket");
  await secondaryCard
    .getByLabel("Short description")
    .fill("Urban household food basket.");
  await secondaryCard.getByLabel("Include Beans").check();
  await secondaryCard.getByLabel("Quantity for Beans").fill("4");
  await secondaryCard
    .getByRole("button", { name: "Publish second basket" })
    .click();

  await expect(page.getByText("Second basket published.")).toBeVisible();
  await expect(
    page.getByText(
      "changes the latest reportable month from 2026-02 to 2026-01",
    ),
  ).toBeVisible();
  expect(reportableMonthMethods.every((m) => m === "POST")).toBe(true);

  // Refresh from DataBridges
  await page.getByRole("button", { name: "Refresh from DataBridges" }).click();
  await expect(
    page.getByText("DataBridges refresh succeeded but found nothing new."),
  ).toBeVisible();

  // Select French (Français) and optional modules (Exchange rate, Fuel & energy)
  await page.getByLabel("Report language").selectOption("fr");
  const modulesGroup = page.getByRole("group", { name: "Enabled Modules" });
  await modulesGroup.getByLabel("Exchange rate").check();
  await modulesGroup.getByLabel("Fuel & energy").check();

  // Validate bulletin scope
  await page
    .getByRole("button", { name: "Validate bulletin scope", exact: true })
    .click();

  const previewCard = page.getByRole("region", {
    name: "Validated bulletin scope",
  });
  await expect(previewCard).toBeVisible();
  await expect(previewCard).toContainText("Français");
  await expect(previewCard).toContainText("MEB · v1");
  await expect(previewCard).toContainText("Urban basket · v2");
  await expect(previewCard).toContainText("Eligible");
  await expect(previewCard).toContainText("Not applicable");
  await expect(previewCard).toContainText(
    "No diesel or petrol retail price observations found in 2026-01.",
  );
  await expect(createButton).toBeEnabled();

  // Toggling a module clears the validated scope preview until re-validated
  await modulesGroup.getByLabel("Fuel & energy").uncheck();
  await expect(previewCard).toHaveCount(0);
  await expect(createButton).toBeDisabled();

  // Re-validate scope, enter custom title (preserving validation), and create session
  await page
    .getByRole("button", { name: "Validate bulletin scope", exact: true })
    .click();
  await expect(previewCard).toBeVisible();
  await page
    .getByLabel("Report title")
    .fill("Bulletin des prix — Soudan du Sud (Janvier 2026)");
  await expect(createButton).toBeEnabled();

  await createButton.click();
  await expect(page).toHaveURL(
    new RegExp(`/price-bulletin/sessions/${SESSION_ID}$`),
  );
  await expect(
    page.getByRole("link", { name: "Start a new bulletin" }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", {
      name: "Bulletin des prix — Soudan du Sud (Janvier 2026)",
    }),
  ).toBeVisible();
  await expect(page.getByText("Data & statistical analysis")).toBeVisible();
  expect(legacyCalls).toBe(0);
});

test("Scenario 2: Active session handles context failure decision, sequential review, citation focus, charts/values, autosave, rewrite, reopen invalidation, assembly & DOCX download", async ({
  page,
}) => {
  type SimUnit = {
    unit_id: string;
    section_id: string;
    kind:
      "commodity_analysis" | "exchange_rate" | "market_overview" | "highlights";
    module_id: "exchange_rate" | null;
    title: string;
    drafting_position: number;
    document_position: number;
    status: "pending" | "awaiting_review" | "needs_review" | "confirmed";
    revision: number;
    working_doc: CanonicalDocument | null;
    working_revision_id: string | null;
    confirmed_doc: CanonicalDocument | null;
    confirmed_revision_id: string | null;
    working_comment: string;
    invalidation_reasons: string[];
    summary_refresh_required: boolean;
    figure_ids: string[];
    history: Array<{
      revision_id: string;
      origin: "initial_model" | "rewrite" | "human_edit" | "reopen";
      document: CanonicalDocument;
      plain_text: string;
      comment: string | null;
      created_at: string;
    }>;
  };

  let sessionRevision = 1;
  let sessionStatus:
    | "awaiting_context_decision"
    | "ready_for_drafting"
    | "awaiting_review"
    | "needs_review"
    | "review_complete"
    | "completed" = "awaiting_context_decision";
  let evidenceFrozen = false;
  let activeUnitId: string | null = null;
  let assembledSnapshot = false;
  let docxExported = false;
  let startDraftingCalled = false;
  let revCounter = 1;

  const units: SimUnit[] = [
    {
      unit_id: UNIT_COMMODITY_ID,
      section_id: "commodity_analysis",
      kind: "commodity_analysis",
      module_id: null,
      title: "Analyse des produits",
      drafting_position: 0,
      document_position: 2,
      status: "pending",
      revision: 1,
      working_doc: null,
      working_revision_id: null,
      confirmed_doc: null,
      confirmed_revision_id: null,
      working_comment: "",
      invalidation_reasons: [],
      summary_refresh_required: false,
      figure_ids: ["food_basket_trend_primary"],
      history: [],
    },
    {
      unit_id: UNIT_FX_ID,
      section_id: "exchange_rate",
      kind: "exchange_rate",
      module_id: "exchange_rate",
      title: "Taux de change",
      drafting_position: 1,
      document_position: 4,
      status: "pending",
      revision: 1,
      working_doc: null,
      working_revision_id: null,
      confirmed_doc: null,
      confirmed_revision_id: null,
      working_comment: "",
      invalidation_reasons: [],
      summary_refresh_required: false,
      figure_ids: ["exchange_rate_trend"],
      history: [],
    },
    {
      unit_id: UNIT_OVERVIEW_ID,
      section_id: "market_overview",
      kind: "market_overview",
      module_id: null,
      title: "Aperçu du marché",
      drafting_position: 2,
      document_position: 1,
      status: "pending",
      revision: 1,
      working_doc: null,
      working_revision_id: null,
      confirmed_doc: null,
      confirmed_revision_id: null,
      working_comment: "",
      invalidation_reasons: [],
      summary_refresh_required: false,
      figure_ids: ["food_basket_trend_primary"],
      history: [],
    },
    {
      unit_id: UNIT_HIGHLIGHTS_ID,
      section_id: "highlights",
      kind: "highlights",
      module_id: null,
      title: "Faits saillants",
      drafting_position: 3,
      document_position: 0,
      status: "pending",
      revision: 1,
      working_doc: null,
      working_revision_id: null,
      confirmed_doc: null,
      confirmed_revision_id: null,
      working_comment: "",
      invalidation_reasons: [],
      summary_refresh_required: false,
      figure_ids: ["food_basket_trend_primary"],
      history: [],
    },
  ];

  function pushRevision(
    u: SimUnit,
    origin: "initial_model" | "rewrite" | "human_edit" | "reopen",
    doc: CanonicalDocument,
    comment: string | null = null,
  ) {
    const revId = `00000000-0000-4000-8000-${String(revCounter++).padStart(12, "0")}`;
    u.working_doc = doc;
    u.working_revision_id = revId;
    u.revision += 1;
    u.history.unshift({
      revision_id: revId,
      origin,
      document: doc,
      plain_text: docPlainText(doc),
      comment,
      created_at: "2026-02-05T10:15:00Z",
    });
    return revId;
  }

  function advanceQueue() {
    const next = units.find(
      (u) =>
        u.status !== "confirmed" ||
        u.invalidation_reasons.length > 0 ||
        u.summary_refresh_required,
    );
    if (!next) {
      activeUnitId = null;
      sessionStatus = assembledSnapshot ? "completed" : "review_complete";
      return;
    }
    activeUnitId = next.unit_id;
    if (next.status === "pending" || next.summary_refresh_required) {
      const initialProse =
        next.kind === "commodity_analysis"
          ? "Les prix du maïs et du sorgho ont augmenté de 8,4 % en janvier 2026 "
          : next.kind === "exchange_rate"
            ? "La livre sud-soudanaise s'est dépréciée à 1 390 SSP/USD en janvier 2026 "
            : next.kind === "market_overview"
              ? "Le coût du panier MEB national s'est accru sous la pression des céréales "
              : next.summary_refresh_required
                ? "Faits saillants actualisés après révision de l'analyse des produits "
                : "Points clés : hausse généralisée des céréales et dépréciation monétaire ";
      pushRevision(next, "initial_model", docWithCitation(initialProse, true));
      next.summary_refresh_required = false;
      next.status = "awaiting_review";
      sessionStatus = "awaiting_review";
    } else if (next.status === "needs_review") {
      sessionStatus = "needs_review";
    } else {
      sessionStatus = "awaiting_review";
    }
  }

  function serializeUnit(u: SimUnit) {
    return {
      schema_version: "1",
      session_id: SESSION_ID,
      unit_id: u.unit_id,
      revision: u.revision,
      section_id: u.section_id,
      kind: u.kind,
      title: u.title,
      module_id: u.module_id,
      drafting_position: u.drafting_position,
      document_position: u.document_position,
      scope_instructions: [],
      status: u.status,
      working_revision_id: u.working_revision_id,
      confirmed_revision_id: u.confirmed_revision_id,
      evidence_version_id: EVIDENCE_ID,
      dependencies: [],
      dependency_tracking_complete: true,
      invalidation_reasons: u.invalidation_reasons,
      history_revision_ids: u.history.map((h) => h.revision_id),
      evidence_artifact_ids: [],
      figure_ids: u.figure_ids,
      working_comment: u.working_comment,
      summary_refresh_required: u.summary_refresh_required,
    };
  }

  function serializeRevision(
    u: SimUnit,
    revId: string | null,
    doc: CanonicalDocument | null,
  ) {
    if (!revId || !doc) return null;
    const found = u.history.find((h) => h.revision_id === revId);
    return {
      schema_version: "1",
      revision_id: revId,
      unit_id: u.unit_id,
      parent_revision_id: null,
      origin: found?.origin ?? "initial_model",
      document: doc,
      plain_text: docPlainText(doc),
      markdown: docPlainText(doc),
      content_sha256: "c".repeat(64),
      created_at: found?.created_at ?? "2026-02-05T10:15:00Z",
      comment: found?.comment ?? null,
    };
  }

  const outcomes = [
    {
      schema_version: "1",
      outcome_id: OUTCOME_RW_ID,
      revision: 1,
      provider: "reliefweb",
      status: "succeeded",
      attempt: 1,
      completed_at: "2026-02-05T10:02:00Z",
      diagnostic_code: null,
      sources: [
        {
          schema_version: "1",
          source_id: SOURCE_1_ID,
          label: "S1",
          provider: "reliefweb",
          title: "WFP South Sudan Market Update — January 2026",
          source: "WFP",
          published_date: "2026-01-28",
          url: "https://reliefweb.int/report/south-sudan/wfp-market-update-jan-2026",
        },
      ],
    },
    {
      schema_version: "1",
      outcome_id: OUTCOME_SR_ID,
      revision: 1,
      provider: "seerist",
      status: "failed",
      attempt: 1,
      completed_at: "2026-02-05T10:02:05Z",
      diagnostic_code: "provider_timeout",
      sources: [],
    },
  ];

  const citations = [
    {
      schema_version: "1",
      source_id: SOURCE_1_ID,
      label: "S1",
      provider: "reliefweb",
      title: "WFP South Sudan Market Update — January 2026",
      source: "WFP",
      published_date: "2026-01-28",
      url: "https://reliefweb.int/report/south-sudan/wfp-market-update-jan-2026",
    },
  ];

  await page.route("**/api/v1/market-bulletin/**", async (route) => {
    const req = route.request();
    const url = new URL(req.url());
    const path = url.pathname;
    const method = req.method();

    if (path.endsWith(`/sessions/${SESSION_ID}`) && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          session_id: SESSION_ID,
          revision: sessionRevision,
          created_at: "2026-02-05T10:00:00Z",
          updated_at: "2026-02-05T10:20:00Z",
          validated_scope_id: VALIDATION_ID,
          scope_sha256: "b".repeat(64),
          country: "South Sudan",
          iso3: "SSD",
          time_period: "2026-01",
          language: "fr",
          locale: "fr_FR",
          currency_code: "SSP",
          primary_basket_version_id: "primary-v1",
          secondary_basket_included: true,
          secondary_basket_version_id: "secondary-v2",
          requested_modules: ["exchange_rate"],
          eligible_modules: ["exchange_rate"],
          retrieval_period: {
            schema_version: "1",
            start: "2025-12-01",
            end: "2026-01-31",
          },
          scope_artifact: artifactRef(ART_SCOPE),
          dataset_artifact: artifactRef(ART_DATASET),
          report_title: "Bulletin des prix — Soudan du Sud (Janvier 2026)",
          configuration_version: "mb-config-v1",
          analytical_version: "mb-analytics-v1",
          prompt_version: "mb-prompt-v1",
          evidence_version_id: evidenceFrozen ? EVIDENCE_ID : null,
          ordered_unit_ids: evidenceFrozen ? units.map((u) => u.unit_id) : [],
          active_unit_id: activeUnitId,
          status: sessionStatus,
          active_operation_id: null,
          limitations: evidenceFrozen
            ? [
                "Seerist context unavailable (provider_timeout); analyst continued with ReliefWeb.",
              ]
            : [],
          current_report_snapshot_id: assembledSnapshot ? SNAPSHOT_ID : null,
          available_actions: [],
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/preparation`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          session_id: SESSION_ID,
          revision: sessionRevision,
          validated_scope_id: VALIDATION_ID,
          scope_sha256: "b".repeat(64),
          status: evidenceFrozen ? "ready" : "partial",
          analysis: "succeeded",
          scope_artifact: artifactRef(ART_SCOPE),
          dataset_artifact: artifactRef(ART_DATASET),
          profile: artifactRef(ART_PROFILE),
          basket_definitions_table: artifactRef(ART_BASKET_TABLE),
          numerical_tables: [
            {
              schema_version: "1",
              name: "market_bulletin_price_data.csv",
              label: "Monthly Price Series (CSV)",
              mime_type: "text/csv",
              artifact: artifactRef(ART_TABLE_CSV, "text/csv"),
            },
          ],
          figures: [
            {
              schema_version: "1",
              figure_id: "food_basket_trend_primary",
              status: "ready",
              image: artifactRef(ART_BASKET_IMG, "image/png"),
              input_data: artifactRef(ART_BASKET_JSON),
              metadata: artifactRef(ART_BASKET_JSON),
              section_ids: ["market_overview", "highlights"],
              unit_ids: [UNIT_OVERVIEW_ID, UNIT_HIGHLIGHTS_ID],
              units: "SSP / basket",
              coverage: { markets_monitored: 14 },
            },
            {
              schema_version: "1",
              figure_id: "exchange_rate_trend",
              status: "ready",
              image: artifactRef(ART_FX_IMG, "image/png"),
              input_data: artifactRef(ART_FX_JSON),
              metadata: artifactRef(ART_FX_JSON),
              section_ids: ["exchange_rate"],
              unit_ids: [UNIT_FX_ID],
              units: "SSP / USD",
              coverage: { observations: 15 },
            },
          ],
          diagnostics: [],
          retrieval: evidenceFrozen ? "limited" : "awaiting_decision",
          context_analysis: evidenceFrozen ? "integrated_drafting" : "pending",
          frozen_evidence_ready: evidenceFrozen,
          graph_namespace: "mb-preparation-v1",
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/sources`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          session_id: SESSION_ID,
          revision: 1,
          outcomes,
          retry_providers: [],
          acknowledged_failures: [],
          assessment_only: false,
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${SESSION_ID}/context-decision`) &&
      method === "POST"
    ) {
      const cmd = JSON.parse(req.postData() || "{}") as { decision: string };
      expect(cmd.decision).toBe("continue_available");
      evidenceFrozen = true;
      sessionRevision += 1;
      sessionStatus = "ready_for_drafting";
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          request_id: "req-ctx",
          session_id: SESSION_ID,
          operation_id: "op-ctx-1",
          session_revision: sessionRevision,
          replayed: false,
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/evidence`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          evidence_version_id: EVIDENCE_ID,
          session_id: SESSION_ID,
          created_at: "2026-02-05T10:05:00Z",
          validated_scope_id: VALIDATION_ID,
          scope_sha256: "b".repeat(64),
          analytical_constraints_sha256: "d".repeat(64),
          analytical_profile: artifactRef(ART_PROFILE),
          basket_definitions_table: artifactRef(ART_BASKET_TABLE),
          analytical_version: "mb-analytics-v1",
          source_outcomes: outcomes,
          figures: [
            {
              schema_version: "1",
              figure_id: "food_basket_trend_primary",
              status: "ready",
              image: artifactRef(ART_BASKET_IMG, "image/png"),
              input_data: artifactRef(ART_BASKET_JSON),
              metadata: artifactRef(ART_BASKET_JSON),
              section_ids: ["market_overview", "highlights"],
            },
            {
              schema_version: "1",
              figure_id: "exchange_rate_trend",
              status: "ready",
              image: artifactRef(ART_FX_IMG, "image/png"),
              input_data: artifactRef(ART_FX_JSON),
              metadata: artifactRef(ART_FX_JSON),
              section_ids: ["exchange_rate"],
            },
          ],
          numerical_tables: [
            {
              schema_version: "1",
              name: "market_bulletin_price_data.csv",
              label: "Monthly Price Series (CSV)",
              mime_type: "text/csv",
              artifact: artifactRef(ART_TABLE_CSV, "text/csv"),
            },
          ],
          relevance: [
            {
              schema_version: "1",
              unit_id: UNIT_COMMODITY_ID,
              source_ids: [SOURCE_1_ID],
              figure_ids: ["food_basket_trend_primary"],
              artifact_ids: [ART_TABLE_CSV],
            },
            {
              schema_version: "1",
              unit_id: UNIT_FX_ID,
              source_ids: [SOURCE_1_ID],
              figure_ids: ["exchange_rate_trend"],
              artifact_ids: [ART_FX_IMG, ART_FX_JSON],
            },
            {
              schema_version: "1",
              unit_id: UNIT_OVERVIEW_ID,
              source_ids: [SOURCE_1_ID],
              figure_ids: ["food_basket_trend_primary"],
              artifact_ids: [],
            },
            {
              schema_version: "1",
              unit_id: UNIT_HIGHLIGHTS_ID,
              source_ids: [SOURCE_1_ID],
              figure_ids: ["food_basket_trend_primary"],
              artifact_ids: [],
            },
          ],
          preparation: {
            schema_version: "1",
            analysis_complete: true,
            basket_table_complete: true,
            numerical_tables_complete: true,
            sources_resolved: true,
            context_complete: true,
            applicable_figures_complete: true,
            artifacts_verified: true,
          },
          acknowledged_failures: [],
          citations,
          limitations: [],
          context_policy: "integrated-drafting-v1",
          unit_plan: units.map(serializeUnit),
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/unit-plan`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          evidence_version_id: EVIDENCE_ID,
          units: units.map(serializeUnit),
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${SESSION_ID}/drafting/start`) &&
      method === "POST"
    ) {
      startDraftingCalled = true;
      sessionRevision += 1;
      advanceQueue();
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          request_id: "req-draft-start",
          session_id: SESSION_ID,
          operation_id: "op-draft-1",
          session_revision: sessionRevision,
          replayed: false,
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/operations/op-draft-1`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          operation_id: "op-draft-1",
          session_id: SESSION_ID,
          request_id: "req-draft-start",
          kind: "draft",
          expected_session_revision: sessionRevision - 1,
          status: "succeeded",
          attempt: 1,
          ended_at: "2026-02-05T10:10:00Z",
        }),
      });
      return;
    }

    const unitMatch =
      /\/units\/([0-9a-f-]+)(?:\/(draft|rewrite|confirm|reopen))?$/.exec(path);
    if (unitMatch) {
      const targetId = unitMatch[1]!;
      const subAction = unitMatch[2] ?? null;
      const target = units.find((u) => u.unit_id === targetId)!;

      if (!subAction && method === "GET") {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            schema_version: "1",
            unit: serializeUnit(target),
            working_revision: serializeRevision(
              target,
              target.working_revision_id,
              target.working_doc,
            ),
            confirmed_revision: serializeRevision(
              target,
              target.confirmed_revision_id,
              target.confirmed_doc,
            ),
            review_id: `rev-lock-${target.unit_id}`,
            history: target.history.map((h) => ({
              schema_version: "1",
              revision_id: h.revision_id,
              unit_id: target.unit_id,
              parent_revision_id: null,
              origin: h.origin,
              document: h.document,
              plain_text: h.plain_text,
              markdown: h.plain_text,
              content_sha256: "c".repeat(64),
              created_at: h.created_at,
              comment: h.comment,
            })),
          }),
        });
        return;
      }

      if (subAction === "draft" && method === "PUT") {
        const body = JSON.parse(req.postData() || "{}") as {
          request_id: string;
          document: CanonicalDocument;
          comment: string;
        };
        target.working_comment = body.comment ?? "";
        const newRevId = pushRevision(
          target,
          "human_edit",
          body.document,
          body.comment || null,
        );
        sessionRevision += 1;
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            schema_version: "1",
            request_id: body.request_id,
            session_revision: sessionRevision,
            unit_revision: target.revision,
            working_revision: serializeRevision(
              target,
              newRevId,
              body.document,
            ),
            replayed: false,
          }),
        });
        return;
      }

      if (subAction === "rewrite" && method === "POST") {
        const body = JSON.parse(req.postData() || "{}") as {
          request_id: string;
          document: CanonicalDocument;
          comment: string;
        };
        target.working_comment = body.comment;
        pushRevision(target, "human_edit", body.document, body.comment);
        pushRevision(
          target,
          "rewrite",
          docWithCitation(
            `Version réécrite selon consignes (${body.comment}) : 1 390 SSP/USD `,
            true,
          ),
          body.comment,
        );
        sessionRevision += 1;
        await route.fulfill({
          status: 202,
          contentType: "application/json",
          body: JSON.stringify({
            schema_version: "1",
            request_id: body.request_id,
            session_id: SESSION_ID,
            operation_id: "op-rewrite-1",
            session_revision: sessionRevision,
            replayed: false,
          }),
        });
        return;
      }

      if (subAction === "confirm" && method === "POST") {
        const body = JSON.parse(req.postData() || "{}") as {
          request_id: string;
          document: CanonicalDocument;
          comment: string;
        };
        const previousConfirmedText = target.confirmed_doc
          ? docPlainText(target.confirmed_doc)
          : null;
        const newConfirmedText = docPlainText(body.document);
        const revId = pushRevision(target, "human_edit", body.document);
        target.confirmed_doc = body.document;
        target.confirmed_revision_id = revId;
        target.status = "confirmed";
        target.invalidation_reasons = [];
        target.summary_refresh_required = false;

        // If an upstream section changed after prior confirmation, invalidate Market Overview & Highlights
        if (
          previousConfirmedText !== null &&
          previousConfirmedText !== newConfirmedText &&
          target.unit_id === UNIT_COMMODITY_ID
        ) {
          const overview = units.find((u) => u.unit_id === UNIT_OVERVIEW_ID)!;
          overview.status = "needs_review";
          overview.invalidation_reasons = [
            "Upstream section Analyse des produits changed after confirmation.",
          ];
          const highlights = units.find(
            (u) => u.unit_id === UNIT_HIGHLIGHTS_ID,
          )!;
          highlights.status = "needs_review";
          highlights.summary_refresh_required = true;
          highlights.invalidation_reasons = [
            "Highlights require regeneration after upstream section changes.",
          ];
          assembledSnapshot = false;
        }

        sessionRevision += 1;
        advanceQueue();

        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            schema_version: "1",
            request_id: body.request_id,
            session_revision: sessionRevision,
            unit_revision: target.revision,
            confirmed_revision: serializeRevision(target, revId, body.document),
            confirmation: {
              schema_version: "1",
              confirmation_id: "conf-1",
              request_id: body.request_id,
              session_id: SESSION_ID,
              unit_id: target.unit_id,
              revision_id: revId,
              content_sha256: "c".repeat(64),
              session_revision: sessionRevision,
              evidence_version_id: EVIDENCE_ID,
              dependencies: [],
              actor: "analyst",
              confirmed_at: "2026-02-05T10:25:00Z",
            },
            next_operation_id: null,
            replayed: false,
          }),
        });
        return;
      }

      if (subAction === "reopen" && method === "POST") {
        const body = JSON.parse(req.postData() || "{}") as {
          request_id: string;
        };
        target.status = "awaiting_review";
        pushRevision(
          target,
          "reopen",
          target.confirmed_doc ?? target.working_doc!,
        );
        activeUnitId = target.unit_id;
        sessionStatus = "awaiting_review";
        sessionRevision += 1;
        await route.fulfill({
          status: 202,
          contentType: "application/json",
          body: JSON.stringify({
            schema_version: "1",
            request_id: body.request_id,
            session_id: SESSION_ID,
            operation_id: "op-reopen-1",
            session_revision: sessionRevision,
            replayed: false,
          }),
        });
        return;
      }
    }

    if (
      path.endsWith(`/artifacts/${ART_FX_IMG}`) ||
      path.endsWith(`/artifacts/${ART_BASKET_IMG}`)
    ) {
      await route.fulfill({
        status: 200,
        contentType: "image/png",
        body: PNG_1X1_BYTES,
      });
      return;
    }

    if (path.endsWith(`/artifacts/${ART_FX_JSON}`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          currency_code: "SSP",
          months: ["2025-11", "2025-12", "2026-01"],
          official_rate: [1310, 1345, 1390],
        }),
      });
      return;
    }

    if (path.endsWith(`/artifacts/${ART_TABLE_CSV}`)) {
      await route.fulfill({
        status: 200,
        contentType: "text/csv",
        body: "country,month,commodity,price\nSouth Sudan,2026-01,Maize,1200\n",
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/reports`) && method === "GET") {
      const allConfirmed = units.every(
        (u) =>
          u.status === "confirmed" &&
          u.invalidation_reasons.length === 0 &&
          !u.summary_refresh_required,
      );
      const blockingReason = !allConfirmed
        ? units.some(
            (u) =>
              u.kind !== "highlights" &&
              (u.status !== "confirmed" || u.invalidation_reasons.length > 0),
          )
          ? "report_unit_not_current"
          : "report_summary_not_current"
        : assembledSnapshot
          ? "report_already_assembled"
          : null;

      const reportOutput = assembledSnapshot
        ? [
            {
              schema_version: "1",
              current: true,
              inputs: {
                schema_version: "1",
                snapshot_id: SNAPSHOT_ID,
                session_id: SESSION_ID,
                report_version: 1,
                session_revision: sessionRevision,
                evidence_version_id: EVIDENCE_ID,
                evidence_sha256: "e".repeat(64),
                title: "Bulletin des prix — Soudan du Sud (Janvier 2026)",
                country: "South Sudan",
                iso3: "SSD",
                time_period: "2026-01",
                language: "fr",
                currency_code: "SSP",
                retrieval_period: {
                  schema_version: "1",
                  start: "2025-12-01",
                  end: "2026-01-31",
                },
                configuration_version: "mb-config-v1",
                analytical_version: "mb-analytics-v1",
                units: [],
                preparation: {},
                citations,
                acknowledged_failures: [],
                limitations: [],
                identity_sha256: "f".repeat(64),
                created_at: "2026-02-05T10:30:00Z",
              },
              snapshot: {
                schema_version: "1",
                snapshot_id: SNAPSHOT_ID,
                session_id: SESSION_ID,
                report_version: 1,
                session_revision: sessionRevision,
                evidence_version_id: EVIDENCE_ID,
                confirmed_revisions: [],
                report_blocks: artifactRef(ART_PROFILE),
                basket_definitions_table: artifactRef(ART_BASKET_TABLE),
                citations,
                created_at: "2026-02-05T10:30:00Z",
                exports: [],
              },
              exports: docxExported
                ? [
                    {
                      schema_version: "1",
                      export_id: EXPORT_ID,
                      session_id: SESSION_ID,
                      snapshot_id: SNAPSHOT_ID,
                      operation_id: "op-exp-1",
                      artifact: artifactRef(
                        ART_EXPORT_DOCX,
                        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                      ),
                      filename: `market-bulletin-v1-${SNAPSHOT_ID}.docx`,
                      created_at: "2026-02-05T10:31:00Z",
                    },
                  ]
                : [],
              unavailable_export_ids: [],
            },
          ]
        : [];

      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          eligible: allConfirmed && !assembledSnapshot,
          blocking_reason: blockingReason,
          current_snapshot_id: assembledSnapshot ? SNAPSHOT_ID : null,
          outputs: reportOutput,
          next_cursor: null,
          active_operation: null,
          retry_operations: [],
        }),
      });
      return;
    }

    if (
      path.endsWith(`/sessions/${SESSION_ID}/reports/assemble`) &&
      method === "POST"
    ) {
      assembledSnapshot = true;
      sessionRevision += 1;
      sessionStatus = "completed";
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          request_id: "req-assemble",
          session_id: SESSION_ID,
          operation_id: "op-assemble-1",
          session_revision: sessionRevision,
          replayed: false,
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/reports/${SNAPSHOT_ID}`)) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          output: {
            schema_version: "1",
            current: true,
            inputs: {
              schema_version: "1",
              snapshot_id: SNAPSHOT_ID,
              report_version: 1,
              citations,
            },
            snapshot: {
              schema_version: "1",
              snapshot_id: SNAPSHOT_ID,
              citations,
            },
            exports: docxExported
              ? [
                  {
                    schema_version: "1",
                    export_id: EXPORT_ID,
                    session_id: SESSION_ID,
                    snapshot_id: SNAPSHOT_ID,
                    operation_id: "op-exp-1",
                    artifact: artifactRef(ART_EXPORT_DOCX),
                    filename: `market-bulletin-v1-${SNAPSHOT_ID}.docx`,
                    created_at: "2026-02-05T10:31:00Z",
                  },
                ]
              : [],
            unavailable_export_ids: [],
          },
          document: {
            schema_version: "1",
            block_version: "mb-report-blocks-v1",
            template_version: "mb-report-template-v1",
            renderer_version: "mb-docx-v1",
            snapshot_id: SNAPSHOT_ID,
            language: "fr",
            title: "Suivi des marchés - South Sudan - Janvier 2026",
            blocks: [
              {
                schema_version: "1",
                kind: "title",
                text: "Faits saillants",
                level: 1,
              },
              {
                schema_version: "1",
                kind: "rich_text",
                unit_id: UNIT_HIGHLIGHTS_ID,
                block: {
                  schema_version: "1",
                  kind: "paragraph",
                  ordered: false,
                  list_depth: 0,
                  list_start: 1,
                  content: [
                    {
                      schema_version: "1",
                      type: "text",
                      text: "Faits saillants actualisés après révision de l'analyse des produits ",
                      marks: [],
                      href: null,
                    },
                    {
                      schema_version: "1",
                      type: "citation",
                      source_id: SOURCE_1_ID,
                    },
                  ],
                },
              },
              {
                schema_version: "1",
                kind: "table",
                title: "Définitions des paniers alimentaires",
                columns: [
                  {
                    schema_version: "1",
                    key: "basket",
                    label: "Panier / rôle",
                    alignment: "left",
                    width_hint: 1.2,
                  },
                  {
                    schema_version: "1",
                    key: "scope",
                    label: "Portée",
                    alignment: "left",
                    width_hint: 1,
                  },
                  {
                    schema_version: "1",
                    key: "composition",
                    label: "Composition",
                    alignment: "left",
                    width_hint: 2,
                  },
                ],
                rows: [
                  ["MEB (Principal)", "National", "10 kg Maize"],
                  ["Urban basket (Secondaire)", "National", "4 kg Beans"],
                ],
              },
              {
                schema_version: "1",
                kind: "figure",
                figure_id: "exchange_rate_trend",
                image: artifactRef(ART_FX_IMG, "image/png"),
                caption: "Évolution du taux de change (SSP/USD)",
                alt_text: "exchange rate trend · SSP / USD",
                section_ids: ["exchange_rate"],
              },
              {
                schema_version: "1",
                kind: "note",
                role: "methodology",
                text: "Méthodologie et limites : données mensuelles DataBridges vérifiées.",
              },
              {
                schema_version: "1",
                kind: "reference",
                source: citations[0],
              },
            ],
          },
        }),
      });
      return;
    }

    if (path.endsWith(`/sessions/${SESSION_ID}/exports`) && method === "POST") {
      docxExported = true;
      sessionRevision += 1;
      await route.fulfill({
        status: 202,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "1",
          request_id: "req-exp",
          session_id: SESSION_ID,
          operation_id: "op-exp-1",
          session_revision: sessionRevision,
          replayed: false,
        }),
      });
      return;
    }

    if (path.endsWith(`/exports/${EXPORT_ID}/download`)) {
      await route.fulfill({
        status: 200,
        contentType:
          "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        headers: {
          "Content-Disposition": `attachment; filename="market-bulletin-v1-${SNAPSHOT_ID}.docx"`,
        },
        body: Buffer.from("PK\x03\x04-synthetic-market-bulletin-docx"),
      });
      return;
    }

    await route.fulfill({ status: 404, body: `Not mocked: ${method} ${path}` });
  });

  await page.goto(`/price-bulletin/sessions/${SESSION_ID}`);

  // 1. Preparation card & context decision
  await expect(
    page.getByText("Preparing market bulletin workspace"),
  ).toBeVisible();
  await expect(page.getByText("Français")).toBeVisible();
  await expect(
    page.locator(".source-outcome-pill").filter({ hasText: "ReliefWeb:" }),
  ).toContainText("1 article");
  await expect(
    page.locator(".source-outcome-pill").filter({ hasText: "Seerist:" }),
  ).toContainText("provider_timeout");

  await page
    .getByRole("button", { name: "Continue with available evidence" })
    .click();

  await expect(
    page.getByText(
      "Preparation complete · 2 charts ready · 1 external source included",
    ),
  ).toBeVisible();

  // 2. Start report drafting -> POST /drafting/start
  await page.getByRole("button", { name: "Start report drafting" }).click();
  expect(startDraftingCalled).toBe(true);

  const editor = page.getByRole("textbox", { name: "Section editor" });
  await expect(editor).toContainText(
    "Les prix du maïs et du sorgho ont augmenté",
  );

  // 3. Click inline [S1] citation atom -> switches EvidencePanel to Sources & focuses [S1]
  await editor.getByRole("button", { name: "View source S1" }).click();
  const selectedSourceLink = page.locator(
    '.evidence-panel [data-selected="true"] [data-source-link]',
  );
  await expect(selectedSourceLink).toBeVisible();
  await expect(selectedSourceLink).toBeFocused();

  // Confirm Unit 1 (Analyse des produits) to reach Unit 2 (Taux de change)
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await expect(
    page
      .getByRole("region", { name: "Section review" })
      .getByRole("heading", { name: "Taux de change" }),
  ).toBeVisible();

  // 4. Inspect exchange_rate_trend chart, numerical values, and downloads in EvidencePanel
  await page
    .getByRole("button", { name: "Charts and values", exact: true })
    .click();
  const fxDetails = page
    .locator(".evidence-panel details")
    .filter({ hasText: "exchange rate trend · ready" });
  await fxDetails.locator("summary").click();
  await expect(fxDetails.locator("img")).toBeVisible();
  await fxDetails
    .getByRole("button", { name: "Read numerical values" })
    .click();
  await expect(
    page.getByText("Underlying numerical values", { exact: true }),
  ).toBeVisible();
  await expect(page.locator(".evidence-panel")).toContainText(
    "1310, 1345, 1390",
  );

  const downloadsDrawer = page
    .locator(".evidence-panel details")
    .filter({ hasText: "All numerical downloads" });
  await downloadsDrawer.locator("summary").click();
  await expect(
    downloadsDrawer.getByRole("link", { name: "Monthly Price Series (CSV)" }),
  ).toBeVisible();

  // 5. Type analyst edit -> verify 600ms debounced PUT /draft -> Saved
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Note analyste sur le marché parallèle.");
  await expect(page.getByTestId("save-state")).toHaveText("Saved", {
    timeout: 10000,
  });

  // 6. Comment-guided Rewrite section
  await page
    .getByLabel("What should change?")
    .fill("Préciser l'écart avec le taux parallèle");
  await page.getByRole("button", { name: "Rewrite section" }).click();
  await expect(editor).toContainText(
    "Version réécrite selon consignes (Préciser l'écart avec le taux parallèle)",
  );

  // Confirm Unit 2 (Taux de change), Unit 3 (Aperçu du marché), and Unit 4 (Faits saillants)
  for (let i = 0; i < 3; i++) {
    await page
      .getByRole("button", { name: "Confirm exact visible section" })
      .click();
  }
  await expect(
    page.getByText(/All sections are confirmed and current/),
  ).toBeVisible();

  // 7. Reopen Unit 1 (Analyse des produits), edit & confirm -> verify downstream invalidation
  const outline = page.getByRole("navigation", { name: "Report outline" });
  await outline.getByRole("button", { name: /Analyse des produits/ }).click();
  await page.getByRole("button", { name: "Reopen section" }).click();
  await expect(
    page
      .getByRole("region", { name: "Section review" })
      .getByRole("heading", { name: "Analyse des produits" }),
  ).toBeVisible();

  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Ajustement régional Juba (+11 %).");
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();

  // Market Overview is now active with needs_review badge and invalidation banner
  await expect(
    outline.getByRole("button", { name: /Aperçu du marché/ }),
  ).toContainText("needs review");
  await expect(
    page.getByText(
      "Upstream section Analyse des produits changed after confirmation.",
    ),
  ).toBeVisible();
  await expect(
    page.getByText(
      "Some sections need review. Confirm them and review the refreshed Highlights.",
    ),
  ).toBeVisible();

  // Re-confirm Market Overview and refreshed Highlights
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await expect(editor).toContainText(
    "Faits saillants actualisés après révision de l'analyse des produits",
  );
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await expect(
    page.getByText(/All sections are confirmed and current/),
  ).toBeVisible();

  // 8. Assemble report, preview Basket Definitions ReportTable + figure + references, and export DOCX
  await page.getByRole("button", { name: "Assemble report" }).click();
  await page.getByRole("button", { name: "Preview current report" }).click();

  const reportArticle = page.getByRole("article", {
    name: "Report preview version 1",
  });
  await expect(reportArticle).toBeVisible();
  await expect(
    reportArticle.getByRole("region", {
      name: "Définitions des paniers alimentaires",
    }),
  ).toContainText("Urban basket (Secondaire)");
  await expect(
    reportArticle.getByText("Évolution du taux de change (SSP/USD)"),
  ).toBeVisible();
  await expect(
    reportArticle.getByText(
      "[S1] WFP South Sudan Market Update — January 2026 — WFP (2026)",
    ),
  ).toBeVisible();

  await page.getByRole("button", { name: "Create DOCX for version 1" }).click();
  await page.getByRole("button", { name: "Preview current report" }).click();

  const downloadLink = page.getByRole("link", {
    name: "Download DOCX · version 1",
    exact: true,
  });
  await expect(downloadLink).toBeVisible();
  const downloadPromise = page.waitForEvent("download");
  await downloadLink.click();
  const download = await downloadPromise;
  expect(download.suggestedFilename()).toContain("market-bulletin-v1-");
});
