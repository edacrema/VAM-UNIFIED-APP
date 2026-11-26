import type { BasketItem, FoodBasket, RawCommodity } from "./types";

export const PRIMARY_ROLE = "primary";
export const SECONDARY_ROLE = "secondary";
export const NATIONAL_SCOPE = "national";
export const SELECTED_REGIONS_SCOPE = "selected_regions";
export const DEFAULT_PRIMARY_NAME = "MEB";

export class BasketUIValidationError extends Error {
  errors: string[];
  constructor(errors: string[]) {
    const cleaned = errors.map((e) => e.trim()).filter(Boolean);
    super(cleaned.join(" "));
    this.errors = cleaned;
  }
}

export interface BasketEditorRow {
  include: boolean;
  available: boolean;
  commodityId: number;
  commodity: string;
  unit: string;
  quantity: number;
  note: string;
}

export interface CatalogCommodity {
  id: number;
  name: string;
  unit: string;
}

function cleanText(value: unknown): string {
  return String(value ?? "").trim();
}

function caseKey(value: unknown): string {
  return cleanText(value).toLowerCase();
}

function intOrNull(value: unknown): number | null {
  if (typeof value === "number" && Number.isInteger(value)) return value;
  if (typeof value === "string" && value.trim() !== "") {
    const parsed = Number(value);
    if (Number.isInteger(parsed)) return parsed;
  }
  return null;
}

export function basketItemName(
  item: Partial<BasketItem> | null | undefined,
): string {
  if (!item) return "";
  return cleanText(item.commodity_name_snapshot || item.commodity_name);
}

export function basketItems(
  basket: FoodBasket | null | undefined,
): BasketItem[] {
  if (!basket || !Array.isArray(basket.items)) return [];
  return basket.items;
}

export function commodityCatalog(
  rawCommodities: Array<RawCommodity | string> | undefined,
): Map<number, CatalogCommodity> {
  const catalog = new Map<number, CatalogCommodity>();
  if (!Array.isArray(rawCommodities)) return catalog;
  for (const raw of rawCommodities) {
    if (!raw || typeof raw !== "object" || raw.priced === false) continue;
    const id = intOrNull(raw.id);
    const name = cleanText(raw.name);
    if (id === null || catalog.has(id) || !name) continue;
    catalog.set(id, {
      id,
      name,
      unit: cleanText(raw.unit || raw.unit_name),
    });
  }
  return catalog;
}

export function buildEditorRows(
  rawCommodities: Array<RawCommodity | string> | undefined,
  basket: FoodBasket | null | undefined,
): BasketEditorRow[] {
  const catalog = commodityCatalog(rawCommodities);
  const savedById = new Map<number, BasketItem>();
  for (const item of basketItems(basket)) {
    const id = intOrNull(item.commodity_id);
    if (id !== null && !savedById.has(id)) {
      savedById.set(id, item);
    }
  }

  const rows: BasketEditorRow[] = [];
  for (const [id, commodity] of catalog.entries()) {
    const saved = savedById.get(id);
    rows.push({
      include: Boolean(saved),
      available: true,
      commodityId: id,
      commodity: commodity.name,
      unit: commodity.unit,
      quantity: Number(saved?.weight_quantity ?? 0),
      note: cleanText(saved?.item_note),
    });
  }

  for (const [id, saved] of savedById.entries()) {
    if (catalog.has(id)) continue;
    rows.push({
      include: true,
      available: false,
      commodityId: id,
      commodity: basketItemName(saved) || `Commodity ${id}`,
      unit: cleanText(saved.databridges_unit || saved.unit),
      quantity: Number(saved.weight_quantity ?? 0),
      note: cleanText(saved.item_note),
    });
  }

  return rows;
}

export function unavailableBasketRegions(
  basket: FoodBasket | null | undefined,
  availableRegions: string[],
): string[] {
  if (!basket || !Array.isArray(basket.regions)) return [];
  const available = new Set(availableRegions.map(caseKey).filter(Boolean));
  return basket.regions
    .map(cleanText)
    .filter((r) => r && !available.has(caseKey(r)));
}

export function canonicalRegions(
  selected: string[],
  availableRegions: string[],
): { normalized: string[]; invalid: string[] } {
  const availableByKey = new Map<string, string>();
  for (const region of availableRegions) {
    const text = cleanText(region);
    if (text) availableByKey.set(caseKey(text), text);
  }
  const normalized: string[] = [];
  const invalid: string[] = [];
  const seen = new Set<string>();
  for (const value of selected) {
    const text = cleanText(value);
    const key = caseKey(text);
    if (!key || seen.has(key)) continue;
    seen.add(key);
    const canonical = availableByKey.get(key);
    if (canonical === undefined) invalid.push(text);
    else normalized.push(canonical);
  }
  return { normalized, invalid };
}

export function buildBasketSavePayload(params: {
  role: string;
  basketName: string;
  shortDescription: string;
  scopeType: string;
  selectedRegions: string[];
  availableRegions: string[];
  editedRows: BasketEditorRow[];
  changeNote?: string;
  createdByUserId?: string;
}) {
  const roleValue = caseKey(params.role);
  const errors: string[] = [];
  if (roleValue !== PRIMARY_ROLE && roleValue !== SECONDARY_ROLE) {
    errors.push(`Unsupported basket role: ${params.role}.`);
  }

  let name = cleanText(params.basketName);
  if (roleValue === PRIMARY_ROLE) {
    if (!name || caseKey(name) === caseKey(DEFAULT_PRIMARY_NAME)) {
      name = DEFAULT_PRIMARY_NAME;
    }
  } else if (!name) {
    errors.push("Second basket name is required.");
  }

  const description = cleanText(params.shortDescription) || null;
  if (
    roleValue === PRIMARY_ROLE &&
    name !== DEFAULT_PRIMARY_NAME &&
    !description
  ) {
    errors.push(
      "A short description is required for a custom primary basket name.",
    );
  }
  if (roleValue === SECONDARY_ROLE && !description) {
    errors.push("Second basket description is required.");
  }

  let scopeValue = caseKey(params.scopeType);
  if (scopeValue !== NATIONAL_SCOPE && scopeValue !== SELECTED_REGIONS_SCOPE) {
    errors.push(`Unsupported basket scope: ${params.scopeType}.`);
    scopeValue = NATIONAL_SCOPE;
  }

  let regions: string[] = [];
  if (scopeValue === SELECTED_REGIONS_SCOPE) {
    const resolved = canonicalRegions(
      params.selectedRegions,
      params.availableRegions,
    );
    regions = resolved.normalized;
    if (resolved.invalid.length > 0) {
      errors.push(
        `Unavailable basket regions: ${resolved.invalid.join(", ")}.`,
      );
    }
    if (regions.length === 0) {
      errors.push(
        "Select at least one available region for a selected-region basket.",
      );
    }
  }

  const items: Array<{
    commodity_id: number;
    weight_quantity: number;
    item_note: string | null;
  }> = [];
  const seenIds = new Set<number>();

  for (const row of params.editedRows) {
    if (!row.include) continue;
    const id = intOrNull(row.commodityId);
    const label =
      cleanText(row.commodity) || String(row.commodityId || "Unknown");
    if (id === null) {
      errors.push(`${label} has an invalid commodity ID.`);
      continue;
    }
    if (seenIds.has(id)) {
      errors.push(`Commodity ${label} is selected more than once.`);
      continue;
    }
    seenIds.add(id);
    if (!row.available) {
      errors.push(
        `${label} is no longer priced in the active cache; remove or replace it before publishing.`,
      );
      continue;
    }
    const quantity = Number(row.quantity ?? 0);
    if (!Number.isFinite(quantity) || quantity <= 0) {
      errors.push(`${label} needs a positive quantity.`);
      continue;
    }
    items.push({
      commodity_id: id,
      weight_quantity: quantity,
      item_note: cleanText(row.note) || null,
    });
  }

  if (
    items.length === 0 &&
    !errors.some((e) => e.includes("positive quantity"))
  ) {
    errors.push("Select at least one available commodity for the basket.");
  }

  if (errors.length > 0) {
    throw new BasketUIValidationError(errors);
  }

  return {
    basket_role: roleValue,
    basket_name: name,
    short_description: description,
    scope_type: scopeValue,
    regions,
    items,
    change_note: cleanText(params.changeNote) || null,
    created_by_user_id: cleanText(params.createdByUserId) || "web",
  };
}

export function lockedCommodityIds(
  ...baskets: Array<FoodBasket | null | undefined>
): number[] {
  const locked: number[] = [];
  const seen = new Set<number>();
  for (const basket of baskets) {
    for (const item of basketItems(basket)) {
      const id = intOrNull(item.commodity_id);
      if (id !== null && !seen.has(id)) {
        seen.add(id);
        locked.push(id);
      }
    }
  }
  return locked;
}

export function additionalCommodityIds(
  rawCommodities: Array<RawCommodity | string> | undefined,
  lockedIds: Iterable<number>,
): number[] {
  const catalog = commodityCatalog(rawCommodities);
  const locked = new Set<number>(lockedIds);
  const result: number[] = [];
  for (const id of catalog.keys()) {
    if (!locked.has(id)) result.push(id);
  }
  return result;
}

export function sanitizeSelectedCommodityIds(
  selected: number[],
  allowedIds: Iterable<number>,
): number[] {
  const allowed = new Set<number>(allowedIds);
  const result: number[] = [];
  const seen = new Set<number>();
  for (const id of selected) {
    if (allowed.has(id) && !seen.has(id)) {
      seen.add(id);
      result.push(id);
    }
  }
  return result;
}

export function runCommodityNames(
  rawCommodities: Array<RawCommodity | string> | undefined,
  params: {
    includedBaskets: Array<FoodBasket | null | undefined>;
    additionalIds: number[];
  },
): string[] {
  const catalog = commodityCatalog(rawCommodities);
  const names: string[] = [];
  const seen = new Set<string>();
  const append = (val: unknown) => {
    const text = cleanText(val);
    const key = caseKey(text);
    if (text && !seen.has(key)) {
      seen.add(key);
      names.push(text);
    }
  };
  for (const basket of params.includedBaskets) {
    for (const item of basketItems(basket)) {
      const id = intOrNull(item.commodity_id);
      const current = id !== null ? catalog.get(id) : undefined;
      append(current ? current.name : basketItemName(item));
    }
  }
  for (const id of sanitizeSelectedCommodityIds(
    params.additionalIds,
    catalog.keys(),
  )) {
    const item = catalog.get(id);
    if (item) append(item.name);
  }
  return names;
}

export function scopeOverlapErrors(
  includedBaskets: Array<FoodBasket | null | undefined>,
  params: { reportRegions: string[]; availableRegions: string[] },
): string[] {
  const avail = canonicalRegions(
    params.availableRegions,
    params.availableRegions,
  ).normalized;
  const sel = canonicalRegions(
    params.reportRegions,
    params.availableRegions,
  ).normalized;
  const effective = sel.length > 0 ? sel : avail;
  const effectiveKeys = new Set(effective.map(caseKey));
  const errors: string[] = [];

  for (const basket of includedBaskets) {
    if (!basket) continue;
    if (caseKey(basket.scope_type) !== SELECTED_REGIONS_SCOPE) continue;
    const configuredKeys = new Set(
      (basket.regions ?? []).map(caseKey).filter(Boolean),
    );
    const hasOverlap = [...configuredKeys].some((k) => effectiveKeys.has(k));
    if (hasOverlap) continue;
    const role = caseKey(basket.basket_role) || "basket";
    const name = cleanText(basket.basket_name) || role;
    if (role === SECONDARY_ROLE) {
      errors.push(
        `The secondary basket '${name}' has no configured region in the selected report regions. Select an overlapping region or uncheck the secondary basket.`,
      );
    } else {
      errors.push(
        `The primary basket '${name}' has no configured region in the selected report regions. Select at least one overlapping region.`,
      );
    }
  }
  return errors;
}

export function basketDefinitionTableDisplay(
  meta: Record<string, unknown>,
): { headers: string[]; rows: string[][] } | null {
  if (Array.isArray(meta.headers) && Array.isArray(meta.rows)) {
    return {
      headers: meta.headers.map((h) => String(h ?? "")),
      rows: meta.rows.map((r) =>
        Array.isArray(r) ? r.map((c) => String(c ?? "")) : [],
      ),
    };
  }
  const baskets = Array.isArray(meta.baskets) ? meta.baskets : [];
  if (!baskets.length) return null;
  const headers = ["Basket", "Role", "Scope", "Commodity", "Quantity", "Unit"];
  const rows: string[][] = [];
  for (const b of baskets) {
    if (!b || typeof b !== "object") continue;
    const rec = b as Record<string, unknown>;
    const bName = cleanText(rec.basket_name);
    const role = cleanText(rec.basket_role);
    const scope = cleanText(rec.scope_label || rec.scope_type);
    const items = Array.isArray(rec.items) ? rec.items : [];
    for (const item of items) {
      if (!item || typeof item !== "object") continue;
      const it = item as Record<string, unknown>;
      rows.push([
        bName,
        role,
        scope,
        cleanText(it.commodity_name_snapshot || it.commodity_name),
        String(it.weight_quantity ?? ""),
        cleanText(it.databridges_unit || it.unit),
      ]);
    }
  }
  return rows.length ? { headers, rows } : null;
}
