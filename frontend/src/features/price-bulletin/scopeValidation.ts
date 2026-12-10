import type {
  OptionalModuleId,
  RequestedLanguage,
  ScopeValidationPreview,
} from "./types";

export interface ScopeDraftInputs {
  country: string;
  primaryBasketVersionId: string | null;
  includeSecondaryBasket: boolean;
  secondaryBasketVersionId: string | null;
  admin1List: ReadonlyArray<string>;
  timePeriod: string;
  language: RequestedLanguage;
  currencyCode: string;
  additionalCommodityIds: ReadonlyArray<number>;
  enabledModules: ReadonlyArray<OptionalModuleId>;
}

export interface ValidatedScopeState {
  key: string;
  preview: ScopeValidationPreview;
}

export function buildScopeDraftKey(inputs: ScopeDraftInputs): string {
  const normalizedRegions = [...inputs.admin1List]
    .map((r) => r.trim())
    .filter(Boolean)
    .sort((a, b) => a.localeCompare(b));
  const normalizedAdditional = [...inputs.additionalCommodityIds].sort(
    (a, b) => a - b,
  );
  const normalizedModules = [...inputs.enabledModules].sort();
  return JSON.stringify({
    country: inputs.country.trim(),
    primaryBasketVersionId: inputs.primaryBasketVersionId ?? null,
    includeSecondaryBasket: Boolean(inputs.includeSecondaryBasket),
    secondaryBasketVersionId: inputs.includeSecondaryBasket
      ? (inputs.secondaryBasketVersionId ?? null)
      : null,
    admin1List: normalizedRegions,
    timePeriod: inputs.timePeriod.trim(),
    language: inputs.language,
    currencyCode: inputs.currencyCode.trim().toUpperCase(),
    additionalCommodityIds: normalizedAdditional,
    enabledModules: normalizedModules,
  });
}

export function resolveCurrentScopePreview(
  validated: ValidatedScopeState | null,
  currentInputs: ScopeDraftInputs,
): ScopeValidationPreview | null {
  if (!validated) return null;
  return validated.key === buildScopeDraftKey(currentInputs)
    ? validated.preview
    : null;
}
