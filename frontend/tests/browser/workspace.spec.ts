import { test, expect, type Page } from "@playwright/test";
import { resolve } from "node:path";
import { mkdir } from "node:fs/promises";
const api = process.env.MFI_QA_API ?? "http://127.0.0.1:8000";
const output = resolve(process.env.MFI_QA_DIR ?? "../qa/p08/browser");
test.setTimeout(300000);
test.describe.configure({ mode: "serial" });
async function setup(page: Page, scenario: Record<string, unknown> = {}) {
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"], ...scenario },
  });
  await page.goto("/mfi");
  await page
    .getByLabel("Processed CSV")
    .setInputFiles(
      resolve(process.env.MFI_QA_CSV ?? "../qa/p08/synthetic.csv"),
    );
  await expect(
    page.getByText("Validated assessment", { exact: true }),
  ).toBeVisible({ timeout: 120000 });
  await page.getByLabel("Report title").fill("Controlled browser assessment");
  await page
    .getByRole("button", { name: "Create session", exact: true })
    .click();
  await expect(page).toHaveURL(/\/sessions\//, { timeout: 60000 });
  return page.url().split("/").pop()!;
}
async function review(page: Page) {
  await expect(
    page.getByRole("button", { name: "Start review slice" }),
  ).toBeVisible({ timeout: 120000 });
  const accepted = page.waitForResponse(
    (r) =>
      r.url().endsWith("/drafting/start") && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Start review slice" }).click();
  expect((await accepted).status()).toBe(202);
  const id = page.url().split("/").pop()!;
  await expect
    .poll(
      async () => {
        const saved = await state(page, id);
        return !saved.active_operation_id && saved.status === "awaiting_review";
      },
      { timeout: 90000 },
    )
    .toBe(true);
  await expect(
    page.getByRole("button", { name: "Confirm exact visible section" }),
  ).toBeVisible({ timeout: 30000 });
  return page.getByRole("textbox", { name: "Section editor" });
}
async function state(page: Page, id: string) {
  return (await page.request.get(api + `/api/v1/mfi/sessions/${id}`)).json();
}
async function unit(page: Page, id: string) {
  const session = await state(page, id);
  return (
    await page.request.get(
      api + `/api/v1/mfi/sessions/${id}/units/${session.active_unit_id}`,
    )
  ).json();
}

for (const mode of [
  "slow acknowledgement",
  "lost acknowledgement",
  "lost request",
] as const) {
  test(`first section opens without refresh after a ${mode}`, async ({
    page,
  }) => {
    const id = await setup(page);
    const slow = mode === "slow acknowledgement";
    const start = page.getByRole("button", {
      name: slow ? "Start review slice" : "Start full review",
    });
    await expect(start).toBeEnabled({ timeout: 120000 });
    const navigations: string[] = [];
    page.on("framenavigated", (frame) => {
      if (frame === page.mainFrame()) navigations.push(frame.url());
    });
    const submittedIds: string[] = [];
    let lookups = 0;
    await page.route("**/operations", async (route) => {
      lookups++;
      await route.continue();
    });
    await page.route(
      slow ? "**/drafting/start" : "**/drafting/continue",
      async (route) => {
        submittedIds.push(route.request().postDataJSON().request_id);
        if (mode === "lost request" && submittedIds.length === 1) {
          await route.abort("failed");
          return;
        }
        const response = await route.fetch();
        expect(response.status()).toBe(202);
        if (slow) {
          await new Promise((resolve) => setTimeout(resolve, 27000));
        }
        if (mode === "lost acknowledgement") {
          // The real API committed the draft, but the browser never gets its ID.
          await route.abort("timedout");
        } else {
          await route.fulfill({ response });
        }
      },
    );
    // The tracker must also recover from an unavailable status read.
    await page.route("**/operations/*", (route) => route.abort("failed"), {
      times: 1,
    });
    await start.click();
    await expect(start).toBeDisabled();
    const editor = page.getByRole("textbox", { name: "Section editor" });
    await expect(editor).toBeEditable({ timeout: 120000 });
    await expect(page.locator(".connection").last()).toHaveText(
      "awaiting review",
    );
    const detail = await unit(page, id);
    const prose = detail.working_revision.document.blocks[0].content[0].text;
    expect(prose.length).toBeGreaterThan(0);
    await expect(editor).toContainText(prose);
    await expect(
      page.getByText(
        "Working revision: " + detail.working_revision.revision_id,
      ),
    ).toBeVisible();
    const records = await (
      await page.request.get(api + `/qa/records/${id}`)
    ).json();
    expect(
      records.operations.filter((o: { kind: string }) => o.kind === "draft"),
    ).toHaveLength(1);
    expect(submittedIds).toHaveLength(mode === "lost request" ? 2 : 1);
    expect(new Set(submittedIds).size).toBe(1);
    expect(slow ? lookups === 0 : lookups >= 1).toBe(true);
    expect(navigations).toEqual([]);
    await expect(page.getByRole("alert")).toHaveCount(0);
  });
}

test("preparation, actual evidence, durable edits, restore, exact pending confirm and second unit", async ({
  page,
}) => {
  const id = await setup(page);
  const editor = await review(page);
  await page.getByLabel("All evidence").check();
  await expect(
    page.getByRole("button", { name: "Context findings" }),
  ).toHaveCount(0);
  await page.getByRole("button", { name: "Sources", exact: true }).click();
  await expect(
    page.locator(".evidence-panel .source-card").first(),
  ).toContainText("[S1]");
  await expect(
    page
      .locator(".evidence-panel .source-card")
      .first()
      .getByRole("link", { name: "Open source" }),
  ).toBeVisible();
  await expect(page.locator(".evidence-panel")).not.toContainText(
    "Market supplies were interrupted",
  );
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Analyst saved café wording.");
  await expect(page.getByTestId("save-state")).toHaveText("Saved", {
    timeout: 10000,
  });
  const saved = await unit(page, id);
  expect(saved.working_revision.plain_text).toContain(
    "Analyst saved café wording.",
  );
  await page.reload();
  await expect(editor).toContainText("Analyst saved café wording.", {
    timeout: 30000,
  });
  await page.getByRole("button", { name: "Bold", exact: true }).click();
  // Tiptap restores DOM focus on the next animation frame after toolbar clicks.
  // Type only once the editor actually owns focus; keep Confirm before debounce.
  await expect(editor).toBeFocused();
  await page.keyboard.insertText(" EXACT visible bold acceptance.");
  await expect(editor).toContainText("EXACT visible bold acceptance.");
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await expect(
    page.getByRole("textbox", { name: "Section editor" }),
  ).not.toContainText("EXACT visible bold acceptance", { timeout: 30000 });
  const records = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(records.confirmations).toHaveLength(1);
  const first = await (
    await page.request.get(
      api + `/api/v1/mfi/sessions/${id}/units/${saved.unit.unit_id}`,
    )
  ).json();
  expect(first.confirmed_revision.plain_text).toContain(
    "EXACT visible bold acceptance.",
  );
  expect(JSON.stringify(first.confirmed_revision.document)).toContain('"bold"');
  expect(
    records.calls.filter((c: { status: string }) => c.status === "succeeded"),
  ).toHaveLength(2);
  await page
    .getByRole("button", { name: "Charts and values", exact: true })
    .click();
  await page
    .locator(".evidence-panel details")
    .first()
    .locator("summary")
    .click();
  await expect(page.locator(".evidence-panel img").first()).toBeVisible();
  await page
    .getByRole("button", { name: "Read numerical values" })
    .first()
    .click();
  await expect(
    page.getByText("Underlying numerical values", { exact: true }),
  ).toBeVisible();
  await mkdir(output, { recursive: true });
  await page.screenshot({
    path: resolve(output, "workspace-desktop.png"),
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({
    path: resolve(output, "workspace-narrow.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth + 1,
    ),
  ).toBeTruthy();
});

test("failed save and stale second tab preserve local text through recovery", async ({
  page,
  context,
}) => {
  const id = await setup(page);
  const editor = await review(page);
  const second = await context.newPage();
  await second.goto(page.url());
  await expect(
    second.getByRole("textbox", { name: "Section editor" }),
  ).toBeVisible({ timeout: 30000 });
  await page.route("**/units/*/draft", async (route) => {
    await route.fulfill({
      status: 503,
      contentType: "application/json",
      body: JSON.stringify({
        schema_version: "1",
        error: {
          schema_version: "1",
          code: "storage_unavailable",
          message: "Controlled storage failure",
          retryable: true,
        },
      }),
    });
  });
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Local unsaved failure text.");
  await expect(page.getByTestId("save-state")).toHaveText("Save failed");
  await expect(editor).toContainText("Local unsaved failure text.");
  expect((await unit(page, id)).working_revision.plain_text).not.toContain(
    "Local unsaved failure text.",
  );
  await page.unroute("**/units/*/draft");
  await page.getByRole("button", { name: "Retry save", exact: true }).click();
  await expect(page.getByTestId("save-state")).toHaveText("Saved");
  const editor2 = second.getByRole("textbox", { name: "Section editor" });
  await editor2.click();
  await second.keyboard.press("Control+End");
  await second.keyboard.insertText(" Second tab local wording.");
  await expect(second.getByTestId("save-state")).toHaveText("Conflict");
  await expect(editor2).toContainText("Second tab local wording.");
  await second
    .getByRole("button", { name: "Restore server revision · keep local text" })
    .click();
  await expect(editor2).toContainText("Second tab local wording.");
  await second.getByRole("button", { name: "Retry save", exact: true }).click();
  await expect(second.getByTestId("save-state")).toHaveText("Saved");
  expect((await unit(second, id)).working_revision.plain_text).toContain(
    "Second tab local wording.",
  );
  await second.close();
});

test("lost Confirm response replays one accepted confirmation and successor", async ({
  page,
}) => {
  const id = await setup(page);
  const editor = await review(page);
  let lost = false;
  await page.route("**/units/*/confirm", async (route) => {
    if (!lost) {
      lost = true;
      await route.fetch();
      await route.abort("failed");
    } else await route.continue();
  });
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Lost response exact acceptance.");
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await expect(
    page.getByRole("textbox", { name: "Section editor" }),
  ).not.toContainText("Lost response exact acceptance", { timeout: 30000 });
  const records = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(records.confirmations).toHaveLength(1);
  expect(
    records.operations.filter((o: { kind: string }) => o.kind === "confirm"),
  ).toHaveLength(1);
});

test("two tabs replay one command and reject changed intent without losing local text", async ({
  page,
  context,
}) => {
  const id = await setup(page);
  await review(page);
  const second = await context.newPage();
  await second.goto(page.url());
  const editor2 = second.getByRole("textbox", { name: "Section editor" });
  await expect(editor2).toBeVisible({ timeout: 30000 });
  await second.route("**/units/*/draft", (route) => route.abort("failed"));
  await editor2.click();
  await second.keyboard.press("Control+End");
  await second.keyboard.insertText(" Second tab retained local decision.");
  await expect(second.getByTestId("save-state")).toHaveText("Save failed");
  let checked!: () => void;
  const verified = new Promise<void>((resolve) => {
    checked = resolve;
  });
  await page.route("**/units/*/confirm", async (route) => {
    const body = route.request().postDataJSON();
    const original = await route.fetch();
    expect(original.status()).toBe(200);
    const accepted = await original.json();
    const duplicate = await second.request.post(route.request().url(), {
      data: body,
    });
    expect(duplicate.status()).toBe(200);
    expect((await duplicate.json()).next_operation_id).toBe(
      accepted.next_operation_id,
    );
    expect((await duplicate.json()).replayed).toBe(true);
    const changed = await second.request.post(route.request().url(), {
      data: { ...body, comment: "Changed command intent" },
    });
    expect(changed.status()).toBe(409);
    expect((await changed.json()).error.code).toBe("idempotency_conflict");
    await route.fulfill({ response: original });
    checked();
  });
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await verified;
  await expect(editor2).toContainText("Second tab retained local decision.");
  const records = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(records.confirmations).toHaveLength(1);
  expect(
    records.operations.filter((o: { kind: string }) => o.kind === "confirm"),
  ).toHaveLength(1);
  const out = resolve(process.env.MFI_QA_DIR ?? "../qa/round7/browser");
  await second.screenshot({
    path: resolve(out, "two-tab-retained-text.png"),
    fullPage: true,
  });
  await second.close();
});

test("explicit source Continue then generation failure retains accepted section", async ({
  page,
}) => {
  const id = await setup(page, { seerist: "failed" });
  await expect(
    page.getByRole("button", { name: "Continue with available evidence" }),
  ).toBeVisible({ timeout: 120000 });
  expect((await state(page, id)).status).toBe("awaiting_context_decision");
  await page
    .getByRole("button", { name: "Continue with available evidence" })
    .click();
  await review(page);
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["authorization"] },
  });
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  await expect(
    page.getByRole("heading", {
      name: "Operation failed · saved work retained",
    }),
  ).toBeVisible({ timeout: 30000 });
  const records = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(records.confirmations).toHaveLength(1);
  expect(
    records.calls.some(
      (c: { failure_class: string }) =>
        c.failure_class === "model_authorization_failed",
    ),
  ).toBeTruthy();
});

test("source Retry and keyboard editing retain lists and citation atoms", async ({
  page,
}) => {
  const id = await setup(page, { seerist: "failed" });
  await expect(
    page.getByRole("button", { name: "Retry failed sources", exact: true }),
  ).toBeVisible({ timeout: 120000 });
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"] },
  });
  await page
    .getByRole("button", { name: "Retry failed sources", exact: true })
    .click();
  const editor = await review(page);
  const citations = editor.locator(".citation");
  await expect(citations.first()).toBeVisible();
  const originalCitationCount = await citations.count();
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.press("Enter");
  await page.keyboard.insertText("Keyboard list item");
  await page.getByRole("button", { name: "Bullet list", exact: true }).click();
  await page.getByText("Links and citations", { exact: true }).click();
  await page.getByRole("button", { name: "Insert S1", exact: true }).click();
  await expect(page.getByTestId("save-state")).toHaveText("Saved", {
    timeout: 10000,
  });
  const saved = await unit(page, id);
  expect(JSON.stringify(saved.working_revision.document)).toContain(
    '"citation"',
  );
  expect(JSON.stringify(saved.working_revision.document)).toContain('"list"');
  await page.reload();
  await expect(editor).toContainText("Keyboard list item", { timeout: 30000 });
  await expect(citations).toHaveCount(originalCitationCount + 1);
  await expect(citations.last()).toBeVisible();
  await citations.last().click();
  await expect(
    page.locator('.evidence-panel [data-selected="true"] [data-source-link]'),
  ).toBeFocused();
});
