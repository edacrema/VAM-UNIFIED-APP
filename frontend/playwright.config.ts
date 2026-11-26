import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "./tests/browser",
  globalSetup: "./tests/browser/global-setup.ts",
  use: {
    baseURL: process.env.MFI_QA_FRONTEND ?? "http://127.0.0.1:5173",
    headless: true,
  },
  reporter: "list",
  outputDir: `${process.env.MFI_QA_DIR ?? "../qa/p02"}/browser-results`,
});
