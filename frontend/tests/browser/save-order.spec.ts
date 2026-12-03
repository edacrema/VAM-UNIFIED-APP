import { test, expect } from "@playwright/test";
import { resolve } from "node:path";
const api = process.env.MFI_QA_API ?? "http://127.0.0.1:8000";
test.setTimeout(180000);
test("in-flight older autosave cannot replace the newest visible confirmation", async ({
  page,
}) => {
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"] },
  });
  await page.goto("/mfi");
  await page
    .getByLabel("Processed CSV")
    .setInputFiles(
      resolve(process.env.MFI_QA_CSV ?? "../qa/p08/synthetic.csv"),
    );
  await expect(
    page.getByText("Validated assessment", { exact: true }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Create session", exact: true })
    .click();
  await expect(page).toHaveURL(/\/sessions\//);
  const id = page.url().split("/").pop()!;
  await expect(
    page.getByRole("button", { name: "Start report drafting" }),
  ).toBeVisible({ timeout: 120000 });
  await page.getByRole("button", { name: "Start report drafting" }).click();
  await expect(
    page.getByRole("button", { name: "Confirm exact visible section" }),
  ).toBeVisible({ timeout: 30000 });
  const session = await (
    await page.request.get(api + `/api/v1/mfi/sessions/${id}`)
  ).json();
  let release!: () => void;
  const held = new Promise<void>((r) => {
    release = r;
  });
  let entered!: () => void;
  const started = new Promise<void>((r) => {
    entered = r;
  });
  await page.route("**/units/*/draft", async (route) => {
    const response = await route.fetch();
    entered();
    await held;
    await route.fulfill({ response });
  });
  const editor = page.getByRole("textbox", { name: "Section editor" });
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Older save.");
  await started;
  await page.keyboard.insertText(" NEWEST visible acceptance.");
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  release();
  await expect(editor).not.toContainText("NEWEST visible acceptance", {
    timeout: 30000,
  });
  const detail = await (
    await page.request.get(
      api + `/api/v1/mfi/sessions/${id}/units/${session.active_unit_id}`,
    )
  ).json();
  expect(detail.confirmed_revision.plain_text).toContain(
    "Older save. NEWEST visible acceptance.",
  );
  const records = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(records.confirmations).toHaveLength(1);
  expect(
    records.operations.filter((o: { kind: string }) => o.kind === "confirm"),
  ).toHaveLength(1);
});
