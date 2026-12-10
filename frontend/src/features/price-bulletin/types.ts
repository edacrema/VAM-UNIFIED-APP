import type { components } from "../../api/marketBulletinGenerated";

export type MbSchema = components["schemas"];

export type CacheStatus = MbSchema["CacheStatusResponse"];
export type CountryOption = MbSchema["SupportedCountryItem"];
export type CountriesResponse = MbSchema["CountryListResponse"];
export type CountryCommodity = MbSchema["CountryCommodityItem"];
export type CountryMetadata = MbSchema["CountryMetadataResponse"];

export type OptionalModuleId =
  | "exchange_rate"
  | "fuel_energy"
  | "livestock_animal_products"
  | "labour_market";

export type RequestedLanguage =
  MbSchema["ScopeValidationPreview"]["requested_language"];
export type ReportLanguage = MbSchema["ReportSession"]["language"];

export type ValidateScopeCommand = MbSchema["ValidateScopeCommand"];
export type ScopeValidationPreview = MbSchema["ScopeValidationPreview"];
export type LockedBasketPreview = MbSchema["LockedBasketPreview"];
export type ModuleEligibilityPreview = MbSchema["ModuleEligibilityPreview"];
export type CreateSessionCommand = MbSchema["CreateSessionCommand"];
export type AcceptedOperation = MbSchema["AcceptedOperation"];
export type ReportSession = MbSchema["ReportSession"];
export type SessionList = MbSchema["SessionList"];
export type ReportableMonthsRequest = MbSchema["ReportableMonthsRequest"];
export type ReportableMonthsResponse = MbSchema["ReportableMonthsResponse"];
export type RefreshMonthsResponse = MbSchema["RefreshReportableMonthsResponse"];
export type BasketConfiguration = MbSchema["CountryBasketsResponse"];
export type ArchiveSecondaryBasketResponse =
  MbSchema["ArchiveSecondaryBasketResponse"];
export type BasketHistoryResponse = MbSchema["BasketHistoryResponse"];
export type BasketVersionDTO = MbSchema["BasketVersionDTO"];

export interface RawCommodity {
  id?: number;
  name: string;
  category?: string;
  unit_id?: number | null;
  unit?: string | null;
  unit_name?: string | null;
  priced?: boolean;
}

export interface BasketItem {
  basket_item_id?: string;
  basket_version_id?: string;
  commodity_id: number;
  commodity_name_snapshot?: string;
  commodity_name?: string;
  databridges_unit?: string;
  databridges_unit_id?: number | null;
  unit?: string;
  weight_quantity: number;
  sort_order?: number;
  item_note?: string | null;
}

export interface FoodBasket {
  basket_version_id: string;
  country_iso3?: string;
  version_number?: number;
  basket_role: "primary" | "secondary" | string;
  basket_name: string;
  short_description?: string | null;
  scope_type: "national" | "selected_regions" | string;
  regions?: string[];
  status?: string;
  created_at?: string;
  created_by_user_id?: string;
  change_note?: string | null;
  items: BasketItem[];
}
