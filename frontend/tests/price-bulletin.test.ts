import { afterEach, describe, expect, test, vi } from "vitest";
import { getMarketMonitorHealth } from "../src/api/client";
import { resolveRoute } from "../src/app/App";
import {
  ApiFailure,
  createBulletinSession,
  getReportableMonths,
  listBulletinSessions,
  refreshReportableMonths,
  validateBulletinScope,
} from "../src/features/price-bulletin/api";
import {
  BasketUIValidationError,
  additionalCommodityIds,
  buildBasketSavePayload,
  buildEditorRows,
  lockedCommodityIds,
  runCommodityNames,
  scopeOverlapErrors,
} from "../src/features/price-bulletin/basketUi";
import {
  buildScopeDraftKey,
  resolveCurrentScopePreview,
  type ScopeDraftInputs,
} from "../src/features/price-bulletin/scopeValidation";
import type {
  FoodBasket,
  ScopeValidationPreview,
} from "../src/features/price-bulletin/types";
import { orderedLiveOutputSections } from "../src/shared-ui/LiveOutputsPanel";

afterEach(() => {
  vi.unstubAllGlobals();
});

const RAW_COMMODITIES = [
  { id: 1, name: "Maize", unit: "kg", priced: true },
  { id: 2, name: "Beans", unit: "kg", priced: true },
  { id: 3, name: "Oil", unit: "litre", priced: false },
];

describe("Price Bulletin basketUi helpers", () => {
  test("buildEditorRows retains unavailable saved items and excludes unpriced options", () => {
    const basket: FoodBasket = {
      basket_version_id: "p-v1",
      basket_role: "primary",
      basket_name: "MEB",
      scope_type: "national",
      items: [
        {
          commodity_id: 1,
          commodity_name_snapshot: "Old Maize",
          weight_quantity: 2,
        },
        {
          commodity_id: 99,
          commodity_name_snapshot: "Legacy cereal",
          databridges_unit: "bag",
          weight_quantity: 3,
        },
      ],
    };
    const rows = buildEditorRows(RAW_COMMODITIES, basket);
    expect(rows.map((r) => r.commodityId)).toEqual([1, 2, 99]);
    expect(rows[0]).toMatchObject({
      include: true,
      available: true,
      commodity: "Maize",
      quantity: 2,
    });
    expect(rows[2]).toMatchObject({
      include: true,
      available: false,
      commodity: "Legacy cereal",
      unit: "bag",
    });
  });

  test("buildBasketSavePayload enforces MEB default, custom primary description, and positive weights", () => {
    const valid = buildBasketSavePayload({
      role: "primary",
      basketName: "",
      shortDescription: "",
      scopeType: "national",
      selectedRegions: [],
      availableRegions: ["Juba"],
      editedRows: [
        {
          include: true,
          available: true,
          commodityId: 1,
          commodity: "Maize",
          unit: "kg",
          quantity: 5,
          note: "",
        },
      ],
    });
    expect(valid.basket_name).toBe("MEB");
    expect(valid.items).toEqual([
      { commodity_id: 1, weight_quantity: 5, item_note: null },
    ]);

    expect(() =>
      buildBasketSavePayload({
        role: "primary",
        basketName: "Custom Basket",
        shortDescription: "",
        scopeType: "national",
        selectedRegions: [],
        availableRegions: ["Juba"],
        editedRows: [
          {
            include: true,
            available: true,
            commodityId: 1,
            commodity: "Maize",
            unit: "kg",
            quantity: 5,
            note: "",
          },
        ],
      }),
    ).toThrow(BasketUIValidationError);
  });

  test("locked and additional commodity selection and scopeOverlapErrors match VAM contract", () => {
    const primary: FoodBasket = {
      basket_version_id: "p1",
      basket_role: "primary",
      basket_name: "MEB",
      scope_type: "national",
      items: [
        {
          commodity_id: 1,
          commodity_name_snapshot: "Maize",
          weight_quantity: 5,
        },
      ],
    };
    const secondary: FoodBasket = {
      basket_version_id: "s1",
      basket_role: "secondary",
      basket_name: "Urban",
      scope_type: "selected_regions",
      regions: ["Juba"],
      items: [
        {
          commodity_id: 2,
          commodity_name_snapshot: "Beans",
          weight_quantity: 2,
        },
      ],
    };
    const locked = lockedCommodityIds(primary, secondary);
    expect(locked).toEqual([1, 2]);
    expect(
      additionalCommodityIds(
        [...RAW_COMMODITIES, { id: 4, name: "Salt", unit: "kg", priced: true }],
        locked,
      ),
    ).toEqual([4]);
    expect(
      runCommodityNames(
        [...RAW_COMMODITIES, { id: 4, name: "Salt", unit: "kg", priced: true }],
        { includedBaskets: [primary], additionalIds: [4] },
      ),
    ).toEqual(["Maize", "Salt"]);

    expect(
      scopeOverlapErrors([primary, secondary], {
        reportRegions: ["Wau"],
        availableRegions: ["Juba", "Wau"],
      })[0],
    ).toContain("no configured region");
  });

  test("orderedLiveOutputSections prioritizes databridges, seerist, reliefweb", () => {
    const ordered = orderedLiveOutputSections({
      reliefweb: { kind: "documents" },
      extra: { kind: "other" },
      seerist: { kind: "documents" },
      databridges: { kind: "table" },
    });
    expect(ordered.map(([name]) => name)).toEqual([
      "databridges",
      "seerist",
      "reliefweb",
      "extra",
    ]);
  });
});

describe("Market Bulletin HITL API client, routing & scope invalidation", () => {
  test("resolveRoute maps /price-bulletin and /price-bulletin/sessions/:id cleanly", () => {
    expect(resolveRoute("/price-bulletin")).toEqual({
      kind: "price-bulletin",
      sessionIdFromPath: null,
    });
    expect(resolveRoute("/price-bulletin/sessions/mb-sess-01?tab=1")).toEqual({
      kind: "price-bulletin",
      sessionIdFromPath: "mb-sess-01",
    });
  });

  test("queries /api/v1/market-bulletin/* with exact HTTP verbs, JSON bodies, and ErrorResponse decoding", async () => {
    const calls: Array<{ url: string; method: string; body?: unknown }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        const body = init?.body ? JSON.parse(String(init.body)) : undefined;
        calls.push({ url, method, body });

        if (url.endsWith("/api/v1/market-bulletin/health")) {
          return new Response(
            JSON.stringify({
              status: "ok",
              service: "market_bulletin",
              runtime_mode: "local",
            }),
            { status: 200 },
          );
        }
        if (url.endsWith("/reportable-months")) {
          return new Response(
            JSON.stringify({
              country: "South Sudan",
              iso3: "SSD",
              reportable_months: ["2026-01"],
              latest_reportable_month: "2026-01",
            }),
            { status: 200 },
          );
        }
        if (url.endsWith("/reportable-months/refresh")) {
          return new Response(
            JSON.stringify({
              country: "South Sudan",
              iso3: "SSD",
              status: "no_update",
              rows_saved: 0,
            }),
            { status: 200 },
          );
        }
        if (url.endsWith("/validate-scope")) {
          return new Response(
            JSON.stringify({
              validation_id: "val-01",
              valid: true,
              scope_sha256: "sha-01",
              country: "South Sudan",
              iso3: "SSD",
              time_period: "2026-01",
              requested_language: "fr",
              resolved_language: "fr",
            }),
            { status: 200 },
          );
        }
        if (
          url.endsWith("/api/v1/market-bulletin/sessions") &&
          method === "POST"
        ) {
          return new Response(
            JSON.stringify({
              request_id: "req-1",
              session_id: "sess-01",
              operation_id: "op-01",
              session_revision: 1,
            }),
            { status: 202 },
          );
        }
        if (url.includes("/api/v1/market-bulletin/sessions?")) {
          return new Response(
            JSON.stringify({
              sessions: [],
              next_cursor: null,
            }),
            { status: 200 },
          );
        }
        return new Response(
          JSON.stringify({
            error: {
              code: "not_found",
              message: "Unknown endpoint",
              retryable: false,
              issues: [],
            },
          }),
          { status: 404 },
        );
      }),
    );

    const health = await getMarketMonitorHealth();
    expect(health.runtime_mode).toBe("local");

    const selection = {
      primary_basket_version_id: "p-v1",
      include_secondary_basket: true,
      secondary_basket_version_id: "s-v2",
      admin1_list: ["Central Equatoria"],
    };
    const months = await getReportableMonths("South Sudan", selection);
    expect(months.latest_reportable_month).toBe("2026-01");

    await refreshReportableMonths("South Sudan", selection);

    const preview = await validateBulletinScope({
      request_id: "req-val",
      country: "South Sudan",
      time_period: "2026-01",
      language: "fr",
      currency_code: "SSP",
      primary_basket_version_id: "p-v1",
      include_secondary_basket: true,
      secondary_basket_version_id: "s-v2",
      admin1_list: ["Central Equatoria"],
      additional_commodity_ids: [3],
      commodity_list: ["Maize", "Beans", "Sorghum"],
      enabled_modules: ["exchange_rate"],
    });
    expect(preview.validation_id).toBe("val-01");

    const created = await createBulletinSession({
      request_id: "req-create",
      validated_scope_id: "val-01",
      scope_sha256: "sha-01",
      report_title: "Custom Bulletin",
    });
    expect(created.session_id).toBe("sess-01");

    await listBulletinSessions("cur-1", 20);

    // Every call targets /api/v1/market-bulletin/* and reportable-months uses POST with JSON body
    expect(calls.every((c) => c.url.includes("/api/v1/market-bulletin/"))).toBe(
      true,
    );
    expect(calls.some((c) => c.url.includes("/market-monitor/"))).toBe(false);
    const reportableCall = calls.find((c) =>
      c.url.endsWith("/countries/South%20Sudan/reportable-months"),
    );
    expect(reportableCall?.method).toBe("POST");
    expect(reportableCall?.body).toEqual(selection);
  });

  test("decodes 422/409 HITL ErrorResponse into ApiFailure", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            schema_version: "1",
            error: {
              schema_version: "1",
              code: "basket_reference_month_missing",
              message: "Primary basket is missing prices in 2026-02",
              retryable: false,
              issues: [
                {
                  schema_version: "1",
                  code: "missing_commodity",
                  message: "Maize missing in Central Equatoria",
                  severity: "error",
                },
              ],
            },
          }),
          { status: 409 },
        ),
      ),
    );

    await expect(
      validateBulletinScope({
        request_id: "req-fail",
        country: "South Sudan",
        time_period: "2026-02",
        language: "auto",
        include_secondary_basket: false,
        admin1_list: [],
        additional_commodity_ids: [],
        commodity_list: ["Maize"],
        enabled_modules: [],
      }),
    ).rejects.toThrow(ApiFailure);
  });

  test("invalidates ScopeValidationPreview immediately when any scope field mutates", () => {
    const baseInputs: ScopeDraftInputs = {
      country: "South Sudan",
      primaryBasketVersionId: "p-v1",
      includeSecondaryBasket: true,
      secondaryBasketVersionId: "s-v2",
      admin1List: ["Central Equatoria", "Western Bahr el Ghazal"],
      timePeriod: "2026-01",
      language: "fr",
      currencyCode: "SSP",
      additionalCommodityIds: [3],
      enabledModules: ["exchange_rate"],
    };
    const fakePreview = {
      validation_id: "val-123",
      valid: true,
      scope_sha256: "sha-123",
    } as ScopeValidationPreview;
    const validated = {
      key: buildScopeDraftKey(baseInputs),
      preview: fakePreview,
    };

    expect(resolveCurrentScopePreview(validated, baseInputs)).toBe(fakePreview);

    const mutations: Array<Partial<ScopeDraftInputs>> = [
      { country: "Sudan" },
      { primaryBasketVersionId: "p-v2" },
      { includeSecondaryBasket: false },
      { secondaryBasketVersionId: "s-v3" },
      { admin1List: ["Central Equatoria"] },
      { timePeriod: "2025-12" },
      { language: "en" },
      { currencyCode: "USD" },
      { additionalCommodityIds: [3, 4] },
      { enabledModules: ["exchange_rate", "fuel_energy"] },
    ];

    for (const patch of mutations) {
      expect(
        resolveCurrentScopePreview(validated, { ...baseInputs, ...patch }),
      ).toBeNull();
    }
  });
});
