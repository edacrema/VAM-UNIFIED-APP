import { test, expect, type Page } from "@playwright/test";
import { resolve } from "node:path";
import { mkdir, writeFile } from "node:fs/promises";

const api = process.env.MFI_QA_API ?? "http://127.0.0.1:8000";
test.setTimeout(900000);

async function session(page: Page, id: string) {
  return (await page.request.get(api + `/api/v1/mfi/sessions/${id}`)).json();
}
async function active(page: Page, id: string) {
  const s = await session(page, id);
  return (
    await page.request.get(
      api + `/api/v1/mfi/sessions/${id}/units/${s.active_unit_id}`,
    )
  ).json();
}
async function restart(page: Page) {
  const oldPid = (await (await page.request.get(api + "/qa/runtime")).json())
    .pid;
  expect((await page.request.post(api + "/qa/restart")).status()).toBe(200);
  await expect
    .poll(
      async () => {
        try {
          return (
            (await (await page.request.get(api + "/qa/runtime")).json()).pid !==
            oldPid
          );
        } catch {
          return false;
        }
      },
      { timeout: 60000 },
    )
    .toBe(true);
  await page.reload();
}
async function settle(page: Page, id: string) {
  await expect
    .poll(
      async () => {
        const state = await session(page, id);
        return (
          !state.active_operation_id &&
          [
            "awaiting_review",
            "needs_review",
            "review_complete",
            "operation_failed",
            "completed",
          ].includes(state.status)
        );
      },
      { timeout: 45000 },
    )
    .toBe(true);
  const settled = await session(page, id);
  await expect(page.locator(".connection").last()).toHaveText(
    settled.status.replaceAll("_", " "),
    { timeout: 30000 },
  );
  if (["awaiting_review", "needs_review"].includes(settled.status)) {
    const detail = await active(page, id);
    await expect(
      page.getByText(
        `Working revision: ${detail.working_revision.revision_id}`,
      ),
    ).toBeVisible({ timeout: 30000 });
    await expect(
      page.getByRole("button", { name: "Confirm exact visible section" }),
    ).toBeEnabled();
  }
}
async function confirm(page: Page, id: string) {
  const accepted = page.waitForResponse(
    (r) => r.url().endsWith("/confirm") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: "Confirm exact visible section" })
    .click();
  expect((await accepted).status()).toBe(200);
  await settle(page, id);
}

async function reopen(page: Page, id: string) {
  const accepted = page.waitForResponse(
    (r) => r.url().endsWith("/reopen") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: "Reopen section", exact: true })
    .click();
  expect((await accepted).status()).toBe(202);
  await settle(page, id);
}

async function output(page: Page, id: string, version: number, out: string) {
  const assembling = page.waitForResponse(
    (r) =>
      r.url().endsWith("/reports/assemble") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: "Assemble report", exact: true })
    .click();
  expect((await assembling).status()).toBe(202);
  await settle(page, id);
  const snapshotId = (await session(page, id)).current_report_snapshot_id;
  await page.getByRole("button", { name: "Preview current report" }).click();
  await expect(
    page.getByRole("article", { name: `Report preview version ${version}` }),
  ).toBeVisible();
  const preview = await (
    await page.request.get(
      api + `/api/v1/mfi/sessions/${id}/reports/${snapshotId}`,
    )
  ).json();
  expect(preview.output.current).toBe(true);
  expect(
    preview.document.blocks
      .filter((b: { kind: string }) => b.kind === "title")
      .slice(0, 3)
      .map((b: { text: string }) => b.text),
  ).toEqual(["Executive summary", "Country context", "Assessment overview"]);
  const exporting = page.waitForResponse(
    (r) => r.url().endsWith("/exports") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: `Create DOCX for version ${version}` })
    .click();
  expect((await exporting).status()).toBe(202);
  await settle(page, id);
  await page.getByRole("button", { name: "Preview current report" }).click();
  const downloading = page.waitForEvent("download");
  await page
    .getByRole("link", {
      name: `Download DOCX · version ${version}`,
      exact: true,
    })
    .click();
  const file = await downloading;
  expect(file.suggestedFilename()).toContain(`mfi-report-v${version}-`);
  await file.saveAs(resolve(out, `report-v${version}.docx`));
  await writeFile(
    resolve(out, `preview-v${version}.json`),
    JSON.stringify(preview),
  );
  return snapshotId;
}

test("full queue, exact rewrite during save, suspended reopen, history and fresh summary", async ({
  page,
}) => {
  const out = resolve(process.env.MFI_QA_DIR ?? "../qa/round5/browser");
  await mkdir(out, { recursive: true });
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"], seerist: "failed" },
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
    page.getByRole("button", { name: "Retry failed sources" }),
  ).toBeVisible({ timeout: 120000 });
  await expect
    .poll(
      async () => {
        const state = await session(page, id);
        return (
          state.status === "awaiting_context_decision" &&
          !state.active_operation_id
        );
      },
      { timeout: 30000 },
    )
    .toBe(true);
  const beforeSources = await (
    await page.request.get(api + `/api/v1/mfi/sessions/${id}/sources`)
  ).json();
  await restart(page);
  await expect(
    page.getByRole("button", { name: "Retry failed sources" }),
  ).toBeVisible({ timeout: 30000 });
  expect(
    await (
      await page.request.get(api + `/api/v1/mfi/sessions/${id}/sources`)
    ).json(),
  ).toEqual(beforeSources);
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"] },
  });
  const retriedSources = page.waitForResponse(
    (r) =>
      r.url().endsWith("/context-decision") && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Retry failed sources" }).click();
  expect((await retriedSources).status()).toBe(202);
  await expect(
    page.getByRole("button", { name: "Start report drafting" }),
  ).toBeVisible({ timeout: 120000 });
  const afterSources = await (
    await page.request.get(api + `/api/v1/mfi/sessions/${id}/sources`)
  ).json();
  expect(
    afterSources.outcomes.find(
      (o: { provider: string }) => o.provider === "reliefweb",
    ),
  ).toEqual(
    beforeSources.outcomes.find(
      (o: { provider: string }) => o.provider === "reliefweb",
    ),
  );
  await page.getByRole("button", { name: "Start report drafting" }).click();
  await expect(
    page.getByRole("button", { name: "Rewrite section", exact: true }),
  ).toBeVisible({ timeout: 30000 });
  const first = await active(page, id);
  const editor = page
    .getByRole("region", { name: "Section review" })
    .getByRole("textbox", { name: "Section editor" })
    .first();
  let release!: () => void;
  const held = new Promise<void>((r) => {
    release = r;
  });
  let entered!: () => void;
  const started = new Promise<void>((r) => {
    entered = r;
  });
  let fulfilled!: () => void;
  const finished = new Promise<void>((r) => {
    fulfilled = r;
  });
  await page.route("**/units/*/draft", async (route) => {
    const response = await route.fetch();
    entered();
    await held;
    await route.fulfill({ response });
    fulfilled();
  });
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Older visible save.");
  await started;
  await page.keyboard.insertText(" NEWEST rewrite input.");
  await page
    .getByLabel("What should change?")
    .fill("Exact separate rewrite comment – café");
  const rewriting = page.waitForResponse(
    (r) => r.url().endsWith("/rewrite") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: "Rewrite section", exact: true })
    .click();
  release();
  await finished;
  await page.unroute("**/units/*/draft");
  expect((await rewriting).status()).toBe(202);
  await settle(page, id);
  await expect(editor).not.toContainText("NEWEST rewrite input", {
    timeout: 30000,
  });
  await expect(page.getByLabel("What should change?")).toHaveValue(
    "Exact separate rewrite comment – café",
  );
  await page.getByRole("region", { name: "Section review" }).screenshot({
    path: resolve(out, "rewrite-review.png"),
  });
  let records = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(records.confirmations).toHaveLength(0);
  expect(records.actions).toHaveLength(1);
  const receipt = records.actions[0];
  expect(
    (
      await page.request.get(
        api +
          `/api/v1/mfi/sessions/${id}/artifacts/${receipt.submitted_artifact.artifact_id}`,
      )
    ).status(),
  ).toBe(404);
  expect(receipt.comment).toBe("Exact separate rewrite comment – café");
  await page.getByText("Prior versions", { exact: true }).click();
  const detail = await active(page, id);
  const submittedRevision = detail.history.find(
    (r: { revision_id: string }) =>
      r.revision_id === receipt.submitted_revision_id,
  );
  expect(submittedRevision.plain_text).toContain(
    "Older visible save. NEWEST rewrite input.",
  );
  await page
    .getByLabel("Prior version")
    .selectOption(submittedRevision.revision_id);
  await page
    .getByRole("button", { name: "Restore this version as working text" })
    .click();
  await expect(editor).toContainText("NEWEST rewrite input");
  await page.getByText("Prior versions", { exact: true }).click();
  await expect(page.getByTestId("save-state")).toHaveText("Saved");
  const beforeRestart = await active(page, id);
  await restart(page);
  await settle(page, id);
  expect(await active(page, id)).toEqual(beforeRestart);
  await expect(editor).toContainText("NEWEST rewrite input");
  await expect(page.getByLabel("What should change?")).toHaveValue(
    "Exact separate rewrite comment – café",
  );
  await confirm(page, id);
  const second = await active(page, id);
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Suspended newest visible text.");
  await page.getByLabel("What should change?").fill("Suspended comment");
  await page
    .getByRole("navigation", { name: "Report outline" })
    .getByRole("button", { name: new RegExp(first.unit.title) })
    .first()
    .click();
  await reopen(page, id);
  await expect(editor).toContainText("NEWEST rewrite input");
  await confirm(page, id); // unchanged: restores the suspended section with no call
  await expect(editor).toContainText("Suspended newest visible text.");
  await expect(page.getByLabel("What should change?")).toHaveValue(
    "Suspended comment",
  );
  expect((await active(page, id)).unit.unit_id).toBe(second.unit.unit_id);
  for (
    let i = 0;
    i < 25 && (await session(page, id)).status !== "review_complete";
    i++
  )
    await confirm(page, id);
  await expect(
    page.getByText(/All sections are confirmed and current/),
  ).toBeVisible();
  const plan = await (
    await page.request.get(api + `/api/v1/mfi/sessions/${id}/unit-plan`)
  ).json();
  const country = plan.units.at(-2);
  const firstSnapshot = await output(page, id, 1, out);
  const oldPid = (await (await page.request.get(api + "/qa/runtime")).json())
    .pid;
  expect((await page.request.post(api + "/qa/restart")).status()).toBe(200);
  await expect
    .poll(
      async () => {
        try {
          return (
            (await (await page.request.get(api + "/qa/runtime")).json()).pid !==
            oldPid
          );
        } catch {
          return false;
        }
      },
      { timeout: 60000 },
    )
    .toBe(true);
  await page.reload();
  await settle(page, id);
  expect((await session(page, id)).current_report_snapshot_id).toBe(
    firstSnapshot,
  );
  await page
    .getByRole("navigation", { name: "Report outline" })
    .getByRole("button", { name: new RegExp(country.title) })
    .click();
  await reopen(page, id);
  await editor.click();
  await page.keyboard.press("Control+End");
  await page.keyboard.insertText(" Changed country context.");
  await page
    .getByLabel("What should change?")
    .fill("Keep while reading prior report");
  await page.getByLabel("Report version").selectOption(firstSnapshot);
  await expect(
    page.getByRole("heading", { name: "Final report", exact: true }),
  ).toBeFocused();
  await expect(
    page.getByText("Version 1 · Historical report", { exact: true }),
  ).toBeVisible();
  await expect(editor).toContainText("Changed country context.");
  await expect(page.getByLabel("What should change?")).toHaveValue(
    "Keep while reading prior report",
  );
  await expect(
    page.getByRole("button", { name: "Create DOCX for version 1" }),
  ).toHaveCount(0);
  await page.getByLabel("Report version").selectOption("");
  await expect(
    page.getByRole("article", { name: "Report preview version 1" }),
  ).toHaveCount(0);
  await expect(
    page.getByText("Loading verified preview…", { exact: true }),
  ).toHaveCount(0);
  let operationPages = 0;
  await page.route(/\/operations(?:\?|$)/, async (route) => {
    const url = new URL(route.request().url());
    url.searchParams.set("limit", "2");
    const response = await route.fetch({ url: url.toString() });
    operationPages++;
    await route.fulfill({ response });
  });
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["authorization"] },
  });
  await confirm(page, id);
  await expect(
    page.getByText("Operation failed · saved work retained", {
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Retry operation", exact: true }),
  ).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({
    path: resolve(out, "stale-summary-narrow.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"] },
  });
  const retried = page.waitForResponse(
    (r) => r.url().endsWith("/retry") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: "Retry operation", exact: true })
    .click();
  expect(operationPages).toBeGreaterThan(1);
  expect((await retried).status()).toBe(202);
  await settle(page, id);
  expect((await active(page, id)).unit.kind).toBe("executive_summary");
  await confirm(page, id);
  await expect(
    page.getByText(/All sections are confirmed and current/),
  ).toBeVisible();
  records = await (await page.request.get(api + `/qa/records/${id}`)).json();
  const calls = records.calls.filter(
    (c: { status: string }) => c.status === "succeeded",
  );
  expect(calls).toHaveLength(plan.units.length + 2); // one rewrite and one regenerated summary
  await expect(
    page.getByRole("heading", { name: "Review complete", exact: true }),
  ).toBeVisible();
  await page.screenshot({
    path: resolve(out, "full-review-desktop.png"),
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({
    path: resolve(out, "full-review-narrow.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });
  const secondSnapshot = await output(page, id, 2, out);
  expect(secondSnapshot).not.toBe(firstSnapshot);
  await page.getByLabel("Report version").selectOption(firstSnapshot);
  await expect(
    page.getByRole("heading", { name: "Final report", exact: true }),
  ).toBeFocused();
  await expect(
    page.getByText("Version 1 · Historical report", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("link", {
      name: "Download DOCX · version 1 (historical)",
    }),
  ).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await page
    .getByRole("heading", { name: "Final report", exact: true })
    .scrollIntoViewIfNeeded();
  await page.screenshot({ path: resolve(out, "historical-report-narrow.png") });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });
  await page.getByLabel("Report version").selectOption(secondSnapshot);
  await expect(
    page.getByRole("heading", { name: "Final report", exact: true }),
  ).toBeFocused();
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"], export_failure: true },
  });
  const failedExport = page.waitForResponse(
    (r) => r.url().endsWith("/exports") && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Create DOCX for version 2" }).click();
  const failedIntent = await failedExport;
  expect(failedIntent.status()).toBe(202);
  const failedRequestId = failedIntent.request().postDataJSON().request_id;
  await settle(page, id);
  const exportOperations = await (
    await page.request.get(api + `/api/v1/mfi/sessions/${id}/operations`)
  ).json();
  const failedId = exportOperations.operations.find(
    (o: { request_id: string }) => o.request_id === failedRequestId,
  ).operation_id;
  expect((await session(page, id)).status).toBe("operation_failed");
  await page.getByRole("button", { name: "Preview current report" }).click();
  await expect(
    page.getByRole("article", { name: "Report preview version 2" }),
  ).toBeVisible();
  await page.request.put(api + "/qa/scenario", {
    data: { model: ["valid"], draft: ["valid"] },
  });
  const retryExport = page.waitForResponse(
    (r) => r.url().endsWith("/retry") && r.request().method() === "POST",
  );
  await page
    .getByRole("button", { name: "Retry operation", exact: true })
    .click();
  expect((await retryExport).status()).toBe(202);
  await settle(page, id);
  const finalRecords = await (
    await page.request.get(api + `/qa/records/${id}`)
  ).json();
  expect(finalRecords.snapshots).toHaveLength(2);
  const retryOperation = finalRecords.operations.find(
    (o: { retry_of: string }) => o.retry_of === failedId,
  );
  expect(retryOperation.report_snapshot_id).toBe(secondSnapshot);
  expect(retryOperation.status).toBe("succeeded");
  expect(finalRecords.calls).toHaveLength(records.calls.length);
  expect((await session(page, id)).prompt_version).toBe("mfi-prompt-4b-v1");
  for (const call of finalRecords.calls) {
    expect(call.prompt_identity.prompt_version).toBe("mfi-prompt-4b-v1");
    expect(call.template_version).toBe(call.configuration.template_version);
    expect(call.template_version).toBe(call.prompt_identity.template_version);
  }
  await writeFile(
    resolve(out, "report-lifecycle-records.json"),
    JSON.stringify({
      session_id: id,
      firstSnapshot,
      secondSnapshot,
      failedId,
      records: finalRecords,
    }),
  );
});
