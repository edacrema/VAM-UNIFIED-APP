"""Typed immutable schemas for deterministic Market Bulletin quantitative analysis."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.services.market_monitor.schemas import (
    CanonicalScopeSpec,
    OptionalModuleId,
    ReportLanguage,
)

ANALYSIS_VERSION = "mb-analysis-v1"
WORKFLOW_REVISION = "mb-hitl-v1"

TERMINOLOGY_THRESHOLDS: dict[str, dict[str, Any]] = {
    "hyperinflation": {"monthly_min": 50.0, "scope": "basket_only"},
    "deflation": {"requires_basket_mom_below_band_and_yoy_negative": True, "scope": "basket_only"},
    "severe_inflation": {"yoy_min": 100.0},
    "high_inflation": {"yoy_min": 50.0},
    "severe_depreciation": {"yoy_min": 30.0, "mom_min": 10.0},
    "significant_depreciation": {"yoy_min": 15.0},
    "moderate_depreciation": {"yoy_min": 5.0, "mom_min": 5.0},
    "stable_currency": {"mom_abs_lt": 5.0, "yoy_abs_lt": 5.0},
    "immaterial_fx_movement": {"mom_abs_lt": 2.0, "yoy_abs_lt": 5.0},
}

COMMODITY_CATEGORY_ORDER: tuple[str, ...] = (
    "Cereals",
    "Pulses",
    "Oil",
    "Sugar",
    "Condiments",
    "Vegetables",
    "Livestock",
    "Other",
)


class _FrozenModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class MBAnalysisConfig(_FrozenModel):
    """Injectable deterministic thresholds replacing the legacy `trend_analyst` LLM."""

    ranking_tie_tolerance: float = 1e-6
    stable_mom_band_pct: float = 1.0
    volatile_basket_mom_pct: float = 3.0
    volatile_basket_yoy_pct: float = 15.0
    volatile_commodity_split_share: float = 0.25
    volatile_commodity_move_pct: float = 2.0
    volatile_commodity_spread_pct: float = 20.0
    regional_disparity_min_spread_pct: float = 10.0
    five_year_min_observations: int = 3
    commodity_chart_max_lines: int = 6
    extreme_anomaly_mom_pct: float = 50.0
    extreme_anomaly_median_multiplier: float = 3.0
    panel_drop_warning_pct: float = 25.0
    panel_drop_min_lost_markets: int = 2

    @model_validator(mode="after")
    def _validate_thresholds(self) -> MBAnalysisConfig:
        if self.ranking_tie_tolerance < 0:
            raise ValueError("ranking_tie_tolerance must be non-negative")
        if self.stable_mom_band_pct < 0:
            raise ValueError("stable_mom_band_pct must be non-negative")
        if self.five_year_min_observations < 1:
            raise ValueError("five_year_min_observations must be at least 1")
        if self.commodity_chart_max_lines < 1:
            raise ValueError("commodity_chart_max_lines must be at least 1")
        if not 0.0 < self.volatile_commodity_split_share <= 0.5:
            raise ValueError("volatile_commodity_split_share must be in (0, 0.5]")
        return self


class FiveYearHistoricalStats(_FrozenModel):
    available: bool = False
    sample_count: int = 0
    five_year_mean: float | None = None
    five_year_min: float | None = None
    five_year_max: float | None = None
    vs_five_year_mean_pct: float | None = None
    disclosure_required: bool = False
    disclosure_fraction: str | None = None


class BasketMetricSnapshot(_FrozenModel):
    current_cost: float | None = None
    current_cost_display: str
    current_complete: bool
    mom_change_pct: float | None = None
    mom_change_display: str
    mom_complete: bool
    mom_reference_complete: bool
    yoy_change_pct: float | None = None
    yoy_change_display: str
    yoy_complete: bool
    yoy_reference_complete: bool
    selected_component_count: int
    available_component_count: int
    missing_component_names: tuple[str, ...] = ()


class BasketComponentDecomposition(_FrozenModel):
    commodity_id: int
    commodity_name: str
    unit_id: int | None = None
    unit: str
    quantity: float
    note: str | None = None
    sort_order: int
    absolute_contribution: float | None = None
    share_pct: float | None = None
    regional_contributions: tuple[dict[str, Any], ...] = ()
    interpretation: Literal["cost_composition_only_not_causal_driver"] = (
        "cost_composition_only_not_causal_driver"
    )


class RankedRegionBasketCost(_FrozenModel):
    region: str
    cost: float
    cost_display: str
    mom_change_pct: float | None = None
    yoy_change_pct: float | None = None
    rank_lowest_first: int
    rank_highest_first: int
    selection_order: int


class BasketRegionalRankingSummary(_FrozenModel):
    represented_region_count: int
    total_applicable_region_count: int
    minimum_cost: float
    minimum_regions: tuple[str, ...]
    maximum_cost: float
    maximum_regions: tuple[str, ...]
    spread_abs: float
    spread_pct: float | None = None
    ordered_regions_highest_first: tuple[RankedRegionBasketCost, ...] = ()


class BasketRoleProfile(_FrozenModel):
    role: Literal["primary", "secondary"]
    role_label: str
    basket_version_id: str
    version_number: int
    basket_name: str
    short_description: str | None = None
    scope_type: Literal["national", "selected_regions"]
    scope_label: str
    configured_regions: tuple[str, ...] = ()
    applicable_regions: tuple[str, ...] = ()
    trajectory: Literal["increasing", "decreasing", "stable", "unknown"]
    statistics: BasketMetricSnapshot
    regional_statistics: dict[str, BasketMetricSnapshot] = Field(default_factory=dict)
    regional_rankings: BasketRegionalRankingSummary | None = None
    components: tuple[BasketComponentDecomposition, ...] = ()
    five_year_comparison: FiveYearHistoricalStats = Field(
        default_factory=FiveYearHistoricalStats
    )


class PercentageComparisonRule(_FrozenModel):
    joint_direction_allowed: bool = False
    faster_slower_allowed: bool = False
    shared_direction: Literal["increased", "decreased", "stable"] | None = None


class BasketAntiComparisonPolicy(_FrozenModel):
    direct_absolute_cost_comparison_allowed: Literal[False] = False
    never_merge_add_or_average_baskets: Literal[True] = True
    cost_share_is_composition_not_causal: Literal[True] = True
    selected_regions_not_national: Literal[True] = True
    absolute_cost_rule: str
    effective_geography_matches: bool
    mom: PercentageComparisonRule
    yoy: PercentageComparisonRule
    user_text_policy: str


class BasketContextPayload(_FrozenModel):
    primary: BasketRoleProfile
    secondary_included: bool
    secondary: BasketRoleProfile | None = None
    currency_code: str
    comparison_policy: BasketAntiComparisonPolicy


class CommodityTerminologyFlags(_FrozenModel):
    hyperinflation: bool = False
    severe_inflation: bool = False
    high_inflation: bool = False
    direction: Literal["increasing", "decreasing", "stable", "insufficient_data"]


class CommodityQuantitativeProfile(_FrozenModel):
    commodity_id: int
    commodity_name: str
    category: str
    unit: str
    currency_code: str
    is_primary_basket_component: bool
    is_secondary_basket_component: bool
    current_price: float | None = None
    previous_month_price: float | None = None
    year_ago_price: float | None = None
    mom_change_pct: float | None = None
    yoy_change_pct: float | None = None
    importance_score: float = 0.0
    five_year: FiveYearHistoricalStats = Field(default_factory=FiveYearHistoricalStats)
    terminology: CommodityTerminologyFlags
    monthly_series: dict[str, float | None] = Field(default_factory=dict)


class CommodityCategorySummary(_FrozenModel):
    category: str
    localized_category: str
    commodity_count: int
    commodity_names: tuple[str, ...] = ()
    increasing_count: int = 0
    decreasing_count: int = 0
    stable_count: int = 0
    top_mover_commodity: str | None = None


class CurrencyTerminologyFlags(_FrozenModel):
    severe_depreciation: bool = False
    significant_depreciation: bool = False
    stable_currency: bool = False
    mom_classification: Literal[
        "stable",
        "moderate_depreciation",
        "sharp_depreciation",
        "moderate_appreciation",
        "sharp_appreciation",
        "unavailable",
    ] = "unavailable"
    yoy_classification: Literal[
        "stable",
        "moderate_depreciation",
        "significant_depreciation",
        "severe_depreciation",
        "moderate_appreciation",
        "significant_appreciation",
        "severe_appreciation",
        "unavailable",
    ] = "unavailable"
    immaterial_fx_movement: bool = False


class AnomalyWarning(_FrozenModel):
    commodity_id: int | None = None
    commodity_name: str
    module_id: str | None = None
    reason: Literal["extreme_mom_move", "extreme_vs_median", "both"]
    mom_change_pct: float | None = None
    current_price: float | None = None
    historical_median: float | None = None
    message: str


class PanelCoverageSummary(_FrozenModel):
    target_month_markets: int = 0
    prev_month_markets: int = 0
    yoy_month_markets: int = 0
    mom_drop_pct: float | None = None
    yoy_drop_pct: float | None = None
    coverage_drop_warning: bool = False
    by_region: dict[str, dict[str, int]] = Field(default_factory=dict)


class TopCommodityMover(_FrozenModel):
    rank: int
    commodity_id: int
    commodity_name: str
    category: str
    unit: str = ""
    current_price: float | None = None
    mom_change_pct: float
    yoy_change_pct: float | None = None
    is_core_food: bool = True
    is_primary_basket_component: bool = False
    is_secondary_basket_component: bool = False


class OptionalModuleBasketRelevance(_FrozenModel):
    module_id: OptionalModuleId
    named_basket_mentions_allowed: bool
    rule: str
    basket_links: tuple[dict[str, Any], ...] = ()
    primary_staple_link: dict[str, Any] | None = None
    secondary_purchasing_power_allowed: Literal[False] = False


class OptionalModuleProfile(_FrozenModel):
    module_id: OptionalModuleId
    requested: bool
    status: Literal["eligible", "not_applicable", "disabled"]
    section_title: str
    source: str | None = None
    reason_code: str | None = None
    limitation: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    basket_relevance: OptionalModuleBasketRelevance
    currency_terminology: CurrencyTerminologyFlags | None = None


class MarketBulletinFact(_FrozenModel):
    fact_id: str
    section_scope: str
    subject: str
    statistic: str
    value: float | int | str | bool | None = None
    unit: str
    member_ids: tuple[str, ...] = ()
    rendered_text: str


class FormattedKpiItem(_FrozenModel):
    key: str
    label: str
    role: Literal["primary_basket", "secondary_basket", "commodity", "module"]
    current_display: str
    mom_display: str
    yoy_display: str
    current_raw: float | None = None
    mom_raw: float | None = None
    yoy_raw: float | None = None


class BasketDefinitionsTableRow(_FrozenModel):
    basket_role: Literal["primary", "secondary"]
    role_label: str
    basket_name: str
    short_description: str
    scope_type: Literal["national", "selected_regions"]
    scope_label: str
    regions: tuple[str, ...] = ()
    components: tuple[dict[str, Any], ...] = ()
    basket_version_id: str
    version_number: int
    display: dict[str, str]


class BasketDefinitionsTable(_FrozenModel):
    table_kind: Literal["basket_definitions"] = "basket_definitions"
    language: ReportLanguage
    columns: tuple[str, ...] = ("basket", "description", "scope", "composition")
    headers: dict[str, str]
    display_headers: tuple[str, ...]
    rows: tuple[BasketDefinitionsTableRow, ...]
    display_rows: tuple[tuple[str, ...], ...]


class FigureJobSpec(_FrozenModel):
    figure_id: str
    kind: Literal[
        "food_basket_trend",
        "commodity_trends",
        "regional_comparison",
        "exchange_rate_trend",
        "fuel_prices",
        "livestock_animal_products",
        "labour_market",
    ]
    status: Literal["ready_to_render", "not_applicable"]
    section_ids: tuple[str, ...] = ()
    language: ReportLanguage
    country: str
    time_period: str
    currency_code: str
    title: str | None = None
    caption: str | None = None
    y_axis_label: str | None = None
    x_axis_label: str | None = None
    reason: str | None = None
    data: dict[str, Any] = Field(default_factory=dict)


class MarketBulletinLimitation(_FrozenModel):
    code: str
    severity: Literal["info", "warning"] = "warning"
    module_id: str | None = None
    region: str | None = None
    message: str


class MarketBulletinAnalysisProfile(_FrozenModel):
    analysis_version: str = ANALYSIS_VERSION
    workflow_revision: str = WORKFLOW_REVISION
    scope: CanonicalScopeSpec
    scope_sha256: str
    overall_trajectory: Literal[
        "increasing_prices", "decreasing_prices", "stable", "volatile"
    ]
    trajectory_rationale: dict[str, Any]
    basket_context: BasketContextPayload
    basket_series_national: tuple[dict[str, Any], ...] = ()
    basket_series_regional: tuple[dict[str, Any], ...] = ()
    commodities: tuple[CommodityQuantitativeProfile, ...] = ()
    categories: tuple[CommodityCategorySummary, ...] = ()
    modules: dict[str, OptionalModuleProfile] = Field(default_factory=dict)
    terminology_thresholds: dict[str, Any] = Field(
        default_factory=lambda: dict(TERMINOLOGY_THRESHOLDS)
    )
    terminology_authorizations: dict[str, Any] = Field(default_factory=dict)
    analytical_facts: dict[str, MarketBulletinFact] = Field(default_factory=dict)
    formatted_kpis: tuple[FormattedKpiItem, ...] = ()
    limitations: tuple[MarketBulletinLimitation, ...] = ()
    warnings: tuple[str, ...] = ()
    panel_coverage: PanelCoverageSummary | None = None
    anomaly_warnings: tuple[AnomalyWarning, ...] = ()
    top_commodity_movers: tuple[TopCommodityMover, ...] = ()
    analytical_constraints_sha256: str = ""
