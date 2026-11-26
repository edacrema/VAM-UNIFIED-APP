import { expect, test } from "@playwright/test";

test("Price Bulletin workspace configures baskets, checks reportability, refreshes DataBridges, and delivers DOCX", async ({
  page,
}) => {
  let secondaryBasket: Record<string, unknown> | null = null;
  let statusPolls = 0;

  const primaryBasket = {
    basket_version_id: "primary-v1",
    version_number: 1,
    basket_role: "primary",
    basket_name: "MEB",
    short_description: "National reference basket.",
    scope_type: "national",
    regions: [],
    status: "active",
    created_at: "2026-02-01T00:00:00Z",
    items: [
      {
        commodity_id: 1,
        commodity_name_snapshot: "Maize",
        databridges_unit: "kg",
        weight_quantity: 10,
      },
    ],
  };

  await page.route("**/market-monitor/**", async (route) => {
    const req = route.request();
    const url = new URL(req.url());
    const path = url.pathname;
    const method = req.method();

    if (path.endsWith("/market-monitor/health")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ status: "ok", service: "market-monitor" }),
      });
      return;
    }

    if (path.endsWith("/market-monitor/cache/status")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          status: "ready",
          has_active_cache: true,
          active_version_id: "cache-v1",
          active_country_count: 1,
        }),
      });
      return;
    }

    if (path.endsWith("/market-monitor/countries")) {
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
            },
          ],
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
          commodities: [
            { id: 1, name: "Maize", unit: "kg", priced: true },
            { id: 2, name: "Beans", unit: "kg", priced: true },
            { id: 3, name: "Sorghum", unit: "kg", priced: true },
          ],
          default_commodities: ["Maize", "Sorghum"],
          regions: ["Central Equatoria", "Western Bahr el Ghazal"],
          latest_cached_date: "2026-02",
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
        version_number: 2,
        basket_role: "secondary",
        basket_name: body.basket_name,
        short_description: body.short_description,
        scope_type: body.scope_type,
        regions: body.regions,
        status: "active",
        created_at: "2026-02-02T00:00:00Z",
        items: body.items.map((it) => ({
          commodity_id: it.commodity_id,
          commodity_name_snapshot: it.commodity_id === 2 ? "Beans" : "Maize",
          databridges_unit: "kg",
          weight_quantity: it.weight_quantity,
        })),
      };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(secondaryBasket),
      });
      return;
    }

    if (path.endsWith("/countries/South%20Sudan/reportable-months")) {
      const includeSec =
        url.searchParams.get("include_secondary_basket") === "true";
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(
          includeSec && secondaryBasket
            ? {
                country: "South Sudan",
                reportable_months: ["2026-01"],
                latest_reportable_month: "2026-01",
                latest_primary_reportable_month: "2026-02",
                latest_secondary_reportable_month: "2026-01",
                latest_joint_reportable_month: "2026-01",
                latest_cached_month: "2026-02",
              }
            : {
                country: "South Sudan",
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
        body: JSON.stringify({ status: "no_update", rows_saved: 0 }),
      });
      return;
    }

    if (path.endsWith("/market-monitor/generate-async") && method === "POST") {
      statusPolls = 0;
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ run_id: "mm-run-001", status: "pending" }),
      });
      return;
    }

    if (path.endsWith("/market-monitor/status/mm-run-001")) {
      statusPolls += 1;
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(
          statusPolls === 1
            ? {
                run_id: "mm-run-001",
                status: "running",
                current_node: "narrative_writer",
                progress_pct: 65,
              }
            : {
                run_id: "mm-run-001",
                status: "completed",
                current_node: "END",
                progress_pct: 100,
              },
        ),
      });
      return;
    }

    if (path.endsWith("/market-monitor/result/mm-run-001")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          run_id: "mm-run-001",
          country: "South Sudan",
          time_period: "2026-01",
          language: "en",
          report_blocks: [
            { type: "heading", level: 1, text: "Highlights" },
            {
              type: "paragraph",
              text: "Staple food basket costs remained elevated across monitored markets.",
            },
            {
              type: "table",
              meta: {
                table_kind: "basket_definitions",
                headers: {
                  basket: "Basket / role",
                  description: "Description",
                  scope: "Scope",
                  composition: "Composition",
                },
                rows: [
                  {
                    display: {
                      basket: "MEB (Primary)",
                      description: "National reference basket.",
                      scope: "National",
                      composition: "10 kg Maize",
                    },
                  },
                ],
              },
            },
          ],
          visualizations: {},
          warnings: [],
        }),
      });
      return;
    }

    if (path.endsWith("/market-monitor/export-docx/mm-run-001")) {
      await route.fulfill({
        status: 200,
        contentType:
          "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        body: "PK-synthetic-docx-bytes",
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

  // Refresh from DataBridges
  await page.getByRole("button", { name: "Refresh from DataBridges" }).click();
  await expect(
    page.getByText("DataBridges refresh succeeded but found nothing new."),
  ).toBeVisible();

  // Submit async run & verify delivery + preview
  await page.getByRole("button", { name: "Run" }).click();
  await expect(page.getByRole("heading", { name: "Report ready" })).toBeVisible(
    { timeout: 10000 },
  );
  await expect(
    page.getByRole("button", { name: "Download report (.docx)" }),
  ).toBeVisible();

  await page.getByRole("button", { name: "View report on this page" }).click();
  await expect(
    page.getByText(
      "Staple food basket costs remained elevated across monitored markets.",
    ),
  ).toBeVisible();
  await expect(page.getByText("MEB (Primary)")).toBeVisible();
});
