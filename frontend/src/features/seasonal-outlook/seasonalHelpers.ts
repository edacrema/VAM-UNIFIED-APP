import type {
  LlmCallRecord,
  LlmDiagnosticsData,
} from "../../shared-ui/LlmDiagnosticsPanel";
import type {
  CalendarSeason,
  EvidenceChange,
  PendingMapItem,
  PublicOperation,
  SeasonMode,
  SeasonalEvidenceDocument,
  SeasonalLimits,
  SeasonalMapRecord,
  SeasonalOperation,
  SeasonalRegion,
  SeasonalServiceInfo,
  StagedMap,
} from "./types";

export const PRODUCTS: Record<string, string> = {
  observed: "Observed rainfall (% of average)",
  short_term: "Pure ten-day forecast",
  mixed: "One-month observations + forecast",
  seasonal_rain: "Seasonal rainfall forecast",
  seasonal_temperature: "Seasonal temperature forecast",
  other: "Other / not yet identified",
};

export const DEFAULT_LIMITS: SeasonalLimits = {
  maps: 12,
  file_bytes: 30_000_000,
  total_bytes: 50_000_000,
  pixels: 45_000_000,
};

export function resolveLimits(
  info?: SeasonalServiceInfo | null,
): SeasonalLimits {
  if (!info) return DEFAULT_LIMITS;
  if (info.limits) return info.limits;
  return {
    maps: info.max_maps ?? DEFAULT_LIMITS.maps,
    file_bytes: info.max_image_bytes ?? DEFAULT_LIMITS.file_bytes,
    total_bytes: info.max_total_bytes ?? DEFAULT_LIMITS.total_bytes,
    pixels: info.max_image_pixels ?? DEFAULT_LIMITS.pixels,
  };
}

const METADATA_FIELDS = [
  "title_as_read",
  "product_kind",
  "variable",
  "metric",
  "units",
  "reference_baseline",
  "period_as_read",
  "valid_start",
  "valid_end",
  "issue_date",
  "geographic_coverage",
  "legend_as_read",
  "readability",
] as const;

const CONTRACT_FAILURE_CODES = new Set([
  "llm_empty_or_unreadable_response",
  "llm_response_truncated",
  "llm_invalid_json",
  "llm_response_contract_error",
]);

function mod12(n: number): number {
  return ((n % 12) + 12) % 12;
}

export function basename(filename: string): string {
  const parts = filename.split(/[/\\]/);
  return parts[parts.length - 1] || filename;
}

export function suggestedProduct(filename: string): string {
  const name = basename(filename);
  const match =
    /^\d{2}_(observed|short_term|mixed|seasonal_rain|seasonal_temperature)__.+$/.exec(
      name,
    );
  return match?.[1] ?? "other";
}

export function regionOption(region: SeasonalRegion): string {
  if (region.option_label) return region.option_label;
  const code = region.map_codes[0] || region.region_id.toUpperCase();
  return `${code} — ${region.label}`;
}

function circularWindow(
  anchor: number,
  count: number,
  direction: -1 | 1,
): Set<number> {
  const result = new Set<number>();
  const steps = Math.max(0, Math.trunc(count));
  for (let step = 1; step <= steps; step += 1) {
    result.add(mod12(anchor - 1 + direction * step) + 1);
  }
  return result;
}

export function seasonMode(
  month: number,
  rainyMonths: number[],
  preseasonLeadMonths = 1,
  closingReviewMonths = 1,
): SeasonMode {
  if (rainyMonths.length === 0) {
    return "excluded";
  }
  if (rainyMonths.includes(month)) {
    return "past_and_future";
  }
  const leadCount = Math.max(0, Math.min(3, Math.trunc(preseasonLeadMonths)));
  const closingCount = Math.max(
    0,
    Math.min(2, Math.trunc(closingReviewMonths)),
  );
  const first = rainyMonths[0];
  const last = rainyMonths[rainyMonths.length - 1];
  const inLead = circularWindow(first, leadCount, -1).has(month);
  const inClosing = circularWindow(last, closingCount, 1).has(month);
  if (inClosing && inLead) {
    return "past_and_future";
  }
  if (inClosing) {
    return "past_only";
  }
  if (inLead) {
    return "future_only";
  }
  return "excluded";
}

export function parseMonthFromIsoDate(reportDate: string): number | null {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(reportDate.trim());
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return null;
  const check = new Date(Date.UTC(year, month - 1, day));
  if (
    check.getUTCFullYear() !== year ||
    check.getUTCMonth() !== month - 1 ||
    check.getUTCDate() !== day
  ) {
    return null;
  }
  return month;
}

export function calendarFor(
  region: SeasonalRegion | null | undefined,
  reportDate: string,
): CalendarSeason[] {
  if (!region) return [];
  const month = parseMonthFromIsoDate(reportDate);
  if (month === null) return [];
  return region.seasons.map((s) => ({
    season_id: s.season_id,
    label: s.label,
    rainy_months: s.rainy_months,
    mode: seasonMode(
      month,
      s.rainy_months,
      s.preseason_lead_months ?? 1,
      s.closing_review_months ?? 1,
    ),
  }));
}

export function checklist(calendar: CalendarSeason[]): string[] {
  const modes = new Set(calendar.map((c) => c.mode));
  const wanted = new Set<string>();
  if (modes.has("past_and_future") || modes.has("past_only")) {
    wanted.add("observed");
  }
  if (modes.has("past_and_future") || modes.has("future_only")) {
    wanted.add("short_term");
    wanted.add("mixed");
    wanted.add("seasonal_rain");
    wanted.add("seasonal_temperature");
  }
  return Object.keys(PRODUCTS).filter((key) => wanted.has(key));
}

function deepEqual(a: unknown, b: unknown): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

export function evidenceDiff(
  v1: SeasonalEvidenceDocument,
  v2: SeasonalEvidenceDocument,
): EvidenceChange[] {
  const changes: EvidenceChange[] = [];
  const beforeById = new Map((v1.maps ?? []).map((m) => [m.figure_id, m]));
  for (const current of v2.maps ?? []) {
    const old = beforeById.get(current.figure_id);
    if (!old) continue;
    for (const field of [...METADATA_FIELDS, "limitations"] as const) {
      if (!deepEqual(old[field], current[field])) {
        changes.push({
          figure_id: current.figure_id,
          target: "metadata",
          field,
          before: old[field],
          after: current[field],
        });
      }
    }
    const oldSignals = new Map(
      (old.signals ?? []).map((s) => [s.evidence_id, s]),
    );
    const newSignals = new Map(
      (current.signals ?? []).map((s) => [s.evidence_id, s]),
    );
    const allIds = Array.from(
      new Set([...oldSignals.keys(), ...newSignals.keys()]),
    ).sort();
    for (const eid of allIds) {
      const prevSig = oldSignals.get(eid);
      const nextSig = newSignals.get(eid);
      if (!deepEqual(prevSig, nextSig)) {
        changes.push({
          figure_id: current.figure_id,
          target: "signal",
          evidence_id: eid,
          action: !prevSig ? "added" : !nextSig ? "removed" : "modified",
          before: prevSig ?? null,
          after: nextSig ?? null,
        });
      }
    }
  }
  return changes;
}

export function orderedOperations(
  operations:
    | Record<string, SeasonalOperation>
    | ReadonlyArray<SeasonalOperation | PublicOperation>
    | undefined
    | null,
): Array<SeasonalOperation | PublicOperation> {
  if (!operations) return [];
  const items = Array.isArray(operations)
    ? [...operations]
    : Object.values(operations);
  return items.sort((a, b) => {
    const ta =
      typeof a.created_at === "number"
        ? a.created_at
        : Date.parse(String(a.created_at || "")) || 0;
    const tb =
      typeof b.created_at === "number"
        ? b.created_at
        : Date.parse(String(b.created_at || "")) || 0;
    return ta - tb;
  });
}

export function seasonalLlmDiagnostics(
  operations: ReadonlyArray<SeasonalOperation | PublicOperation>,
): LlmDiagnosticsData | null {
  const calls: LlmCallRecord[] = [];
  let succeeded = 0;
  let failed = 0;
  let contractFailed = 0;
  let currentCallId: string | null = null;

  for (const op of operations) {
    const nodeLabel = "kind" in op && op.kind ? op.kind : ("phase" in op ? op.phase : undefined);
    const actionLabel = "action" in op && op.action ? op.action : nodeLabel;
    for (const raw of op.calls ?? []) {
      const status =
        raw.status === "validated" || raw.status === "response_saved"
          ? "succeeded"
          : raw.status === "failed"
            ? "failed"
            : "running";
      if (status === "succeeded") succeeded += 1;
      if (status === "failed") {
        failed += 1;
        if (raw.failure_code && CONTRACT_FAILURE_CODES.has(raw.failure_code)) {
          contractFailed += 1;
        }
      }
      if (status === "running" && raw.call_id) {
        currentCallId = raw.call_id;
      }
      const startedIso =
        typeof raw.started_at === "number"
          ? new Date(raw.started_at * 1000).toISOString()
          : raw.started_at;
      const durationMs =
        "latency_ms" in raw && typeof raw.latency_ms === "number"
          ? raw.latency_ms
          : "duration_seconds" in raw && typeof raw.duration_seconds === "number"
            ? Math.round(raw.duration_seconds * 1000)
            : null;
      const modelName =
        ("model" in raw && raw.model) ||
        ("requested_model" in raw && raw.requested_model) ||
        ("profile" in raw ? raw.profile : undefined);
      calls.push({
        call_id: raw.call_id,
        node: nodeLabel,
        operation: raw.stage || actionLabel,
        artifact_type: "prompt_version" in raw ? raw.prompt_version : undefined,
        correction_attempt: raw.attempt,
        status,
        started_at: startedIso,
        duration_ms: durationMs,
        model: modelName,
        failure_code: raw.failure_code || null,
        disposition: raw.finish_reason || null,
      });
    }
  }

  if (calls.length === 0) return null;
  return {
    current_call_id: currentCallId,
    succeeded_calls: succeeded,
    recovered_calls: 0,
    failed_calls: failed,
    contract_failed_calls: contractFailed,
    payload_persistence_failures: 0,
    calls,
  };
}

export async function sha256Hex(
  bytes: ArrayBuffer | Uint8Array,
): Promise<string> {
  const view =
    bytes instanceof Uint8Array
      ? (bytes.buffer.slice(
          bytes.byteOffset,
          bytes.byteOffset + bytes.byteLength,
        ) as ArrayBuffer)
      : bytes;
  const digest = await crypto.subtle.digest("SHA-256", view);
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

export async function deterministicRequestId(seed: string): Promise<string> {
  const bytes = new TextEncoder().encode(seed);
  const hex = await sha256Hex(bytes);
  return hex.slice(0, 48);
}

export function randomRequestId(prefix = "req"): string {
  const uuid = crypto.randomUUID().replace(/-/g, "");
  return `${prefix}_${uuid}`;
}

export interface PendingValidationResult {
  readyToUpload: PendingMapItem[];
  skippedAlreadySaved: PendingMapItem[];
  errors: string[];
}

function savedMapHash(m: SeasonalMapRecord | StagedMap): string {
  return "sha256" in m ? m.sha256 : m.object.sha256;
}

function savedMapSize(m: SeasonalMapRecord | StagedMap): number {
  return "byte_length" in m ? m.byte_length : m.object.size || 0;
}

export function validatePendingMaps(
  pending: PendingMapItem[],
  savedMaps: ReadonlyArray<SeasonalMapRecord | StagedMap>,
  reportDate: string,
  limits: SeasonalLimits = DEFAULT_LIMITS,
): PendingValidationResult {
  const errors: string[] = [];
  const savedHashes = new Set(savedMaps.map(savedMapHash));
  const readyToUpload: PendingMapItem[] = [];
  const skippedAlreadySaved: PendingMapItem[] = [];
  const seenPending = new Set<string>();

  for (const item of pending) {
    if (savedHashes.has(item.sha256)) {
      skippedAlreadySaved.push(item);
      continue;
    }
    if (seenPending.has(item.sha256)) {
      errors.push(`Duplicate image in selection: ${item.file.name}.`);
      continue;
    }
    seenPending.add(item.sha256);

    const lower = item.file.name.toLowerCase();
    if (
      !lower.endsWith(".png") &&
      !lower.endsWith(".jpg") &&
      !lower.endsWith(".jpeg") &&
      !lower.endsWith(".webp")
    ) {
      errors.push(
        `${item.file.name}: Use PNG, JPEG, or WebP forecast map images.`,
      );
    }
    if (item.file.size <= 0 || item.file.size > limits.file_bytes) {
      errors.push(
        `${item.file.name}: Each image must be between 1 byte and ${Math.round(limits.file_bytes / 1_000_000)} MB.`,
      );
    }
    if (item.decodeError) {
      errors.push(`${item.file.name}: ${item.decodeError}`);
    }
    if (
      item.width !== null &&
      item.height !== null &&
      item.width * item.height > limits.pixels
    ) {
      errors.push(
        `${item.file.name}: Image exceeds ${Math.round(limits.pixels / 1_000_000)} million pixels.`,
      );
    }
    if (!PRODUCTS[item.product]) {
      errors.push(`${item.file.name}: Select a valid product category.`);
    }
    if (item.issueDate && reportDate && item.issueDate > reportDate) {
      errors.push(
        `${item.file.name}: Issue date (${item.issueDate}) cannot be later than report cutoff (${reportDate}).`,
      );
    }
    if (item.note.length > 10_000) {
      errors.push(`${item.file.name}: Note exceeds 10,000 characters.`);
    }
    readyToUpload.push(item);
  }

  const totalCount = savedMaps.length + readyToUpload.length;
  if (totalCount > limits.maps) {
    errors.push(
      `At most ${limits.maps} maps are allowed per analysis (${totalCount} selected/saved).`,
    );
  }
  const savedBytes = savedMaps.reduce((acc, m) => acc + savedMapSize(m), 0);
  const newBytes = readyToUpload.reduce((acc, m) => acc + m.file.size, 0);
  if (savedBytes + newBytes > limits.total_bytes) {
    errors.push(
      `Combined map size exceeds ${Math.round(limits.total_bytes / 1_000_000)} MB.`,
    );
  }

  return { readyToUpload, skippedAlreadySaved, errors };
}
