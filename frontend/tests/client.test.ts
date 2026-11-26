import { afterEach, expect, test, vi } from "vitest";
import { getHealth } from "../src/api/client";

afterEach(() => vi.unstubAllGlobals());

test("reports HTTP errors instead of a successful connection", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response("", { status: 503 })),
  );
  await expect(getHealth()).rejects.toThrow("HTTP 503");
});
