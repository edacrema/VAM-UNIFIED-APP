import { request } from "@playwright/test";

export default async function waitForServices() {
  const client = await request.newContext();
  try {
    for (const url of [
      `${process.env.MFI_QA_API ?? "http://127.0.0.1:8000"}/api/v1/health`,
      process.env.MFI_QA_FRONTEND ?? "http://127.0.0.1:5173",
    ]) {
      const deadline = Date.now() + 60000;
      let ready = false;
      while (Date.now() < deadline) {
        try {
          if ((await client.get(url, { timeout: 2000 })).ok()) {
            ready = true;
            break;
          }
        } catch {
          // Separate native services can still be importing during startup.
        }
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
      if (!ready)
        throw new Error(`Browser service did not become ready: ${url}`);
    }
  } finally {
    await client.dispose();
  }
}
