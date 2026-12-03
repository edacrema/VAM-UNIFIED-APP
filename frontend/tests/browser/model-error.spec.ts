import { test, expect } from "@playwright/test";
import { resolve } from "node:path";
import { mkdir } from "node:fs/promises";

test("model access failure explains recovery and retains saved assessment", async ({
  page,
}) => {
  test.setTimeout(180000);
  const api = process.env.MFI_QA_API ?? "http://127.0.0.1:8000";
  await page.request.put(api + "/qa/scenario", {
    data: {
      draft: ["authorization"],
    },
  });
  await page.goto("/mfi");
  await page
    .getByLabel("Processed CSV")
    .setInputFiles(resolve(process.env.MFI_QA_CSV!));
  await expect(
    page.getByText("Validated assessment", { exact: true }),
  ).toBeVisible();
  await page.getByLabel("Report title").fill("Controlled model error check");
  await page
    .getByRole("button", { name: "Create session", exact: true })
    .click();
  await expect(page).toHaveURL(/\/sessions\//);
  // Preparation freezes evidence without calling a model; the authorization
  // failure belongs to explicitly started drafting.
  const start = page.getByRole("button", { name: "Start report drafting" });
  await expect(start).toBeVisible({ timeout: 120000 });
  await start.click();
  await expect(
    page.getByRole("heading", {
      name: "Operation failed · saved work retained",
    }),
  ).toBeVisible({ timeout: 120000 });
  await expect(page.getByText(/Model access was denied/)).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Retry operation", exact: true }),
  ).toBeEnabled();
  const id = page.url().split("/").pop()!;
  const preparation = await (
    await page.request.get(api + `/api/v1/mfi/sessions/${id}/preparation`)
  ).json();
  expect(preparation.analysis).toBe("succeeded");
  expect(preparation.graph_namespace).toBe("mfi-preparation-v3");
  const output = resolve(process.env.MFI_QA_DIR!);
  await mkdir(output, { recursive: true });
  await page.screenshot({
    path: resolve(output, "model-error-desktop.png"),
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.getByText(/Model access was denied/)).toBeVisible();
  await page.screenshot({
    path: resolve(output, "model-error-narrow.png"),
    fullPage: true,
  });
});
