import type { LlmDiagnosticsData } from "../../shared-ui/LlmDiagnosticsPanel";
import type { LiveOutputSection } from "../../shared-ui/LiveOutputsPanel";
import type { ReportBlockItem } from "../../shared-ui/ReportBlocksViewer";

export interface CacheStatus {
  status?: string;
  has_active_cache?: boolean;
  active_version_id?: string | null;
  active_country_count?: number;
  rows_prices?: number;
  warnings?: string[];
}

export interface CountryOption {
  name: string;
  iso3?: string;
  has_data?: boolean;
  currency_code?: string | null;
}

export interface CountriesResponse {
  countries: CountryOption[];
  cache_status?: CacheStatus;
  warnings?: string[];
}

export interface RawCommodity {
  id?: number;
  name: string;
  unit?: string;
  unit_name?: string;
  priced?: boolean;
}

export interface CountryMetadata {
  country: string;
  iso3?: string;
  commodities: Array<RawCommodity | string>;
  default_commodities?: string[];
  regions: string[];
  latest_cached_date?: string | null;
  cache_version_id?: string | null;
  warnings?: string[];
}

export interface BasketItem {
  basket_item_id?: string;
  basket_version_id?: string;
  commodity_id: number;
  commodity_name_snapshot?: string;
  commodity_name?: string;
  databridges_unit?: string;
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

export interface BasketConfiguration {
  country: string;
  iso3?: string;
  primary: FoodBasket | null;
  secondary: FoodBasket | null;
  needs_primary_setup?: boolean;
  has_secondary?: boolean;
  second_basket_enabled?: boolean;
  archived_secondary?: FoodBasket | null;
}

export interface BasketHistoryResponse {
  country: string;
  iso3?: string;
  basket_role: string;
  versions: FoodBasket[];
}

export interface ReportableMonthsResponse {
  country?: string;
  reportable_months: string[];
  latest_reportable_month?: string | null;
  latest_primary_reportable_month?: string | null;
  latest_secondary_reportable_month?: string | null;
  latest_joint_reportable_month?: string | null;
  latest_cached_month?: string | null;
  missing_by_month?: Record<string, string[]>;
  warnings?: string[];
}

export interface RefreshMonthsResponse {
  status: string;
  rows_saved?: number;
  new_reportable_months?: string[];
  latest_reportable_month_after?: string | null;
}

export interface GenerateReportPayload {
  country: string;
  time_period: string;
  language: string;
  commodity_list: string[];
  admin1_list: string[];
  currency_code: string;
  enabled_modules: string[];
  previous_report_text: string;
  use_mock_data: boolean;
  primary_basket_version_id: string | null;
  include_secondary_basket: boolean;
  secondary_basket_version_id: string | null;
}

export interface RunStatusResponse {
  run_id: string;
  status:
    "pending" | "running" | "completed" | "failed" | "interrupted" | string;
  current_node?: string | null;
  progress_pct?: number;
  warnings?: string[];
  metadata?: {
    llm_diagnostics?: LlmDiagnosticsData;
    live_outputs?: Record<string, LiveOutputSection>;
    retriever_traces?: unknown[];
    [key: string]: unknown;
  };
  error?: string | null;
  traceback?: string | null;
}

export interface QaFlag {
  section?: string;
  severity?: string;
  details?: string;
  claim?: string;
}

export interface MarketMonitorResult {
  run_id: string;
  country: string;
  time_period: string;
  language: string;
  locale?: string;
  report_sections?: Record<string, string>;
  report_blocks?: ReportBlockItem[];
  visualizations?: Record<string, string>;
  data_statistics?: Record<string, unknown>;
  llm_calls?: number;
  llm_diagnostics?: LlmDiagnosticsData;
  warnings?: string[];
  qa_review?: {
    status?: string;
    correction_attempts?: number;
    flags?: QaFlag[];
  };
  secondary_basket_included?: boolean;
}
