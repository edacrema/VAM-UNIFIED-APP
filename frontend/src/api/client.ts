import type { components } from "./generated";
import type { components as MbComponents } from "./marketBulletinGenerated";
import { mbApiBase, mfiApiBase, vamApiBase } from "./config";

export type Health = components["schemas"]["Health"];
export type MarketMonitorHealth = MbComponents["schemas"]["Health"];

export const apiBase = mfiApiBase;
export { mbApiBase, mfiApiBase, vamApiBase };

export async function getHealth(signal?: AbortSignal): Promise<Health> {
  const response = await fetch(`${mfiApiBase}/api/v1/health`, { signal });
  if (!response.ok) throw new Error(`Backend returned HTTP ${response.status}`);
  return response.json() as Promise<Health>;
}

export interface SeasonalServiceSummary {
  service: string;
  enabled: boolean;
  configuration_errors?: string[];
  model?: string;
}

export async function getMarketMonitorHealth(
  signal?: AbortSignal,
): Promise<MarketMonitorHealth> {
  const response = await fetch(`${mbApiBase}/api/v1/market-bulletin/health`, {
    signal,
  });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json() as Promise<MarketMonitorHealth>;
}

export async function getSeasonalSummary(
  signal?: AbortSignal,
): Promise<SeasonalServiceSummary> {
  const response = await fetch(`${vamApiBase}/api/v1/seasonal-outlook/info`, {
    signal,
  });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json() as Promise<SeasonalServiceSummary>;
}

async function proofRequest(
  path: string,
  request: components["schemas"]["ProofRequest"],
) {
  const response = await fetch(`${mfiApiBase}/api/v1/proof/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  });
  if (!response.ok) {
    const result =
      (await response.json()) as components["schemas"]["ErrorResponse"];
    throw new Error(result.error?.message ?? `HTTP ${response.status}`);
  }
  return response;
}

export async function proofRoundTrip(
  request: components["schemas"]["ProofRequest"],
): Promise<components["schemas"]["ProofResult"]> {
  return (await proofRequest("round-trip", request)).json();
}

export async function proofDocx(
  request: components["schemas"]["ProofRequest"],
): Promise<Blob> {
  return (await proofRequest("docx", request)).blob();
}
