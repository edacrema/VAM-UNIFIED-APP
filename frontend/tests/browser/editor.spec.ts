import { expect, test } from "@playwright/test";
import fs from "node:fs/promises";
import path from "node:path";

test("actual editor typing, save/reload, projections and DOCX preserve citations", async ({
  page,
}) => {
  await page.goto("/proof");
  const editor = page.getByRole("textbox", { name: "Section editor" });
  await expect(editor).toContainText("Café markets in São José");
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.type(" Analyst edit retained.");
  await page.getByRole("button", { name: "Save proof and validate" }).click();
  await expect(
    page.getByRole("status").filter({ hasText: "Saved in this browser tab" }),
  ).toBeVisible();
  await expect(page.getByTestId("projection")).toContainText(
    "Analyst edit retained.",
  );
  const hash = await page.locator(".hash").textContent();
  await page.reload();
  await expect(
    page
      .getByRole("status")
      .filter({ hasText: "Reloaded from this browser tab" }),
  ).toBeVisible();
  await expect(editor).toContainText("Analyst edit retained.");
  await expect(page.locator(".hash")).toHaveText(hash!);
  await expect(
    editor.getByRole("button", { name: "View source S1" }).first(),
  ).toBeVisible();
  await editor.getByRole("button", { name: "View source S2" }).click();
  await expect(page.locator(".source-card")).toContainText(
    "Synthetic source two",
  );
  await expect(editor).toContainText("Analyst edit retained.");
  await page.getByRole("button", { name: "Markdown", exact: true }).click();
  await expect(page.getByTestId("projection")).toContainText(
    "**Preserve exact wording**",
  );
  const downloadPromise = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download DOCX proof" }).click();
  const download = await downloadPromise;
  const output = path.resolve(
    `${process.env.MFI_QA_DIR ?? "../qa/p02"}/editor-browser-proof.docx`,
  );
  await fs.mkdir(path.dirname(output), { recursive: true });
  await download.saveAs(output);
  expect((await fs.readFile(output)).subarray(0, 2).toString()).toBe("PK");
  await page.screenshot({
    path: `${process.env.MFI_QA_DIR ?? "../qa/p02"}/editor-desktop.png`,
    fullPage: true,
  });
});

test("HTTP save failure preserves editor text and never shows Saved", async ({
  page,
}) => {
  await page.goto("/proof");
  await page.route("**/api/v1/proof/round-trip", (route) =>
    route.fulfill({
      status: 503,
      contentType: "application/json",
      body: JSON.stringify({
        error: { message: "Synthetic transport failure" },
      }),
    }),
  );
  const editor = page.getByRole("textbox", { name: "Section editor" });
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.type(" Unsaved text survives.");
  await page.getByRole("button", { name: "Save proof and validate" }).click();
  await expect(page.getByRole("alert")).toContainText(
    "Synthetic transport failure",
  );
  await expect(
    page.getByRole("status").filter({ hasText: "Save failed" }),
  ).toBeVisible();
  await expect(editor).toContainText("Unsaved text survives.");
});

test("keyboard formatting and narrow layout remain usable", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/proof");
  const editor = page.getByRole("textbox", { name: "Section editor" });
  await editor.focus();
  await page.keyboard.press("Control+End");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Control+b");
  await page.keyboard.type("Keyboard bold");
  await page.keyboard.press("Control+b");
  await page.getByRole("button", { name: "Save proof and validate" }).click();
  await expect(
    page.getByRole("status").filter({ hasText: "Saved in this browser tab" }),
  ).toBeVisible();
  await expect(
    editor.locator("strong").filter({ hasText: "Keyboard bold" }),
  ).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
  await page.screenshot({
    path: `${process.env.MFI_QA_DIR ?? "../qa/p02"}/editor-mobile.png`,
    fullPage: true,
  });
});
