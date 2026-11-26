import { expect, test } from "@playwright/test";
import { mkdir } from "node:fs/promises";
import { resolve } from "node:path";

const preview = {
  valid: true,
  validation_id: "e638fa71-c138-4555-8f26-087b786189c2",
  input_sha256: "a".repeat(64),
  country: "Synthetic Republic",
  assessment_period: { start: "2026-07-01", end: "2026-07-31" },
  assessed_market_count: 2,
  excluded_market_count: 0,
  market_keys: ["market-a", "market-b"],
  issues: [],
  warnings: [],
};
const file = (name: string) => ({
  name,
  mimeType: "text/csv",
  buffer: Buffer.from("controlled upload; validation response is injected"),
});

test("validation can finish after the normal API deadline without starting a report", async ({
  page,
}) => {
  test.setTimeout(60000);
  let created = false;
  await page.route("**/api/v1/mfi/sessions", async (route) => {
    if (route.request().method() === "POST") {
      created = true;
      await route.abort();
    } else {
      await route.fulfill({ json: { sessions: [], next_cursor: null } });
    }
  });
  await page.route("**/api/v1/mfi/validate-csv", async (route) => {
    // A genuinely slow response must survive the ordinary 25-second deadline.
    await new Promise((resolve) => setTimeout(resolve, 27000));
    await route.fulfill({ json: preview });
  });
  await page.goto("/mfi");
  await page.getByLabel("Report title").fill("Slow assessment");
  await page.getByLabel("Processed CSV").setInputFiles(file("slow.csv"));
  await expect(
    page.getByRole("status").filter({ hasText: "Uploading and validating" }),
  ).toContainText("up to two minutes");
  const create = page.getByRole("button", {
    name: "Create session",
    exact: true,
  });
  await expect(create).toBeDisabled();
  await expect(create).toBeEnabled({ timeout: 40000 });
  await expect(page.getByRole("alert")).toHaveCount(0);
  await expect(page.getByLabel("Report title")).toHaveValue("Slow assessment");
  expect(created).toBe(false);
});

test("shows pending validation and rejects an old preview after a different upload fails", async ({
  page,
}) => {
  await page.route("**/api/v1/mfi/sessions", (route) =>
    route.fulfill({ json: { sessions: [], next_cursor: null } }),
  );
  let release!: () => void;
  const held = new Promise<void>((resolve) => (release = resolve));
  let attempts = 0;
  await page.route("**/api/v1/mfi/validate-csv", async (route) => {
    attempts++;
    if (attempts === 1) {
      await held;
      await route.fulfill({ json: preview });
    } else {
      await route.abort("failed");
    }
  });
  await page.goto("/mfi");
  const create = page.getByRole("button", {
    name: "Create session",
    exact: true,
  });
  await expect(create).toBeVisible();
  await expect(create).toBeDisabled();
  await page.getByLabel("Report title").fill("Keep this title");
  await page.getByLabel("Processed CSV").setInputFiles(file("first.csv"));
  await expect(
    page.getByRole("status").filter({ hasText: "Uploading and validating" }),
  ).toBeVisible();
  await expect(create).toBeDisabled();
  release();
  await expect(create).toBeEnabled();
  await page.getByLabel("Processed CSV").setInputFiles(file("second.csv"));
  await expect(page.getByRole("alert")).toContainText("CSV validation failed");
  await expect(
    page.getByText("Validated assessment", { exact: true }),
  ).toHaveCount(0);
  await expect(create).toBeDisabled();
  await expect(page.getByLabel("Report title")).toHaveValue("Keep this title");
  await expect(
    page.getByRole("button", { name: "Retry validation" }),
  ).toBeVisible();
});

test("a timed-out upload can be retried without reselecting the file or losing its title", async ({
  page,
}) => {
  await page.addInitScript(() => {
    const fetch = window.fetch.bind(window);
    let fail = true;
    window.fetch = (...args) => {
      if (fail && String(args[0]).endsWith("/api/v1/mfi/validate-csv")) {
        fail = false;
        return Promise.reject(
          new DOMException("signal timed out", "TimeoutError"),
        );
      }
      return fetch(...args);
    };
  });
  await page.route("**/api/v1/mfi/sessions", (route) =>
    route.fulfill({ json: { sessions: [], next_cursor: null } }),
  );
  let retryBody = "";
  await page.route("**/api/v1/mfi/validate-csv", async (route) => {
    retryBody = route.request().postData() ?? "";
    await route.fulfill({ json: preview });
  });
  await page.goto("/mfi");
  await page.getByLabel("Report title").fill("Retained report title");
  await page.getByLabel("Processed CSV").setInputFiles(file("retry.csv"));
  await expect(page.getByRole("alert")).toContainText(
    "CSV validation timed out. Your file and title are retained.",
  );
  await expect(
    page.getByRole("button", { name: "Create session", exact: true }),
  ).toBeDisabled();
  await page.getByRole("button", { name: "Retry validation" }).click();
  await expect(
    page.getByRole("button", { name: "Create session", exact: true }),
  ).toBeEnabled();
  await expect(page.getByLabel("Report title")).toHaveValue(
    "Retained report title",
  );
  expect(retryBody).toContain('filename="retry.csv"');
  await expect(page.getByRole("alert")).toHaveCount(0);
});

test("actual CSV validation enables creation without starting a report", async ({
  page,
}) => {
  test.setTimeout(150000);
  let created = false;
  await page.route("**/api/v1/mfi/sessions", async (route) => {
    if (route.request().method() === "POST") {
      created = true;
      await route.abort();
    } else {
      await route.continue();
    }
  });
  await page.goto("/mfi");
  const response = page.waitForResponse(
    (r) => r.url().endsWith("/api/v1/mfi/validate-csv"),
    { timeout: 125000 },
  );
  await page
    .getByLabel("Processed CSV")
    .setInputFiles(
      resolve(process.env.MFI_QA_CSV ?? "../qa/p08/synthetic.csv"),
    );
  await expect(
    page.getByRole("button", { name: "Create session", exact: true }),
  ).toBeEnabled({ timeout: 125000 });
  expect((await response).status()).toBe(200);
  await expect(
    page.getByText("Validated assessment", { exact: true }),
  ).toBeVisible();
  expect(created).toBe(false);
  const output = resolve(process.env.MFI_QA_DIR ?? "../qa/p08/browser");
  await mkdir(output, { recursive: true });
  await page.screenshot({
    path: resolve(output, "upload-validated.png"),
    fullPage: true,
  });
});
