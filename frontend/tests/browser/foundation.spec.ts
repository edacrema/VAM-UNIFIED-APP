import { expect, test } from "@playwright/test";

test("unified hub reaches the backend and navigates across drafters and docs", async ({
  page,
}) => {
  await page.goto("/");
  await expect(
    page.getByRole("status").filter({ hasText: "Backend connected" }),
  ).toContainText("Backend connected · local mode");
  await expect(
    page.getByRole("heading", { name: "VAM LLM Unified Drafters" }),
  ).toBeVisible();
  await expect(
    page.getByRole("link", { name: "Open Price Bulletin Drafter" }),
  ).toBeVisible();
  await expect(
    page.getByRole("link", { name: "Open MFI Drafter 2.0" }),
  ).toBeVisible();
  await expect(
    page.getByRole("link", { name: "Open Seasonal Outlook Drafter" }),
  ).toBeVisible();

  await page.getByRole("link", { name: "Onboarding", exact: true }).click();
  await expect(
    page.getByRole("heading", { name: "Tester Onboarding", exact: true }),
  ).toBeVisible();

  await page.getByRole("link", { name: "How to Use", exact: true }).click();
  await expect(
    page.getByRole("heading", { name: "How to Use the Tools", exact: true }),
  ).toBeVisible();

  await page
    .getByRole("link", { name: "MFI Drafter 2.0", exact: true })
    .click();
  await expect(
    page.getByRole("heading", { name: "MFI Drafter 2.0", exact: true }),
  ).toBeVisible();
});
