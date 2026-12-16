"""Neutral market-data Protocol ports and boundary DTOs for HITL Market Bulletin.

Concrete implementations live in `app/shared/infrastructure/market_data/`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field


class _FrozenDTO(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class CacheStatusDTO(_FrozenDTO):
    has_active_cache: bool
    active_version_id: str | None = None
    status: str | None = None
    activated_at: datetime | str | None = None
    completed_at: datetime | str | None = None
    rows_prices: int = 0
    rows_commodities: int = 0
    rows_markets: int = 0
    rows_countries: int = 0
    active_country_count: int = 0
    validation_summary: dict[str, Any] = Field(default_factory=dict)
    error_message: str | None = None


class CachedCountrySummaryDTO(_FrozenDTO):
    country_iso3: str
    country_name: str
    cache_version_id: str | None = None
    currency_code: str | None = None
    currency_name: str | None = None
    has_data: bool = False
    date_start: date | str | None = None
    date_end: date | str | None = None
    latest_price_date: date | str | None = None


class CachedCommodityDTO(_FrozenDTO):
    cache_version_id: str
    country_iso3: str
    commodity_id: int
    commodity_name: str
    commodity_unit_id: int | None = None
    commodity_unit_name: str | None = None
    category_name: str | None = None
    active: bool = True
    priced: bool = True


class CachedUnitDTO(_FrozenDTO):
    cache_version_id: str
    commodity_unit_id: int
    commodity_unit_name: str
    conversion_to_kg_l: float | None = None
    active: bool = True


class CachedMarketDTO(_FrozenDTO):
    cache_version_id: str
    country_iso3: str
    market_id: int
    market_name: str
    admin1_name: str | None = None
    admin2_name: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    active: bool = True


class CachedCurrencyDTO(_FrozenDTO):
    cache_version_id: str
    currency_id: int
    currency_code: str | None = None
    currency_name: str


class PriceRowUnitDTO(_FrozenDTO):
    unit_id: int | None = None
    unit_name: str


class CountryCatalogDTO(_FrozenDTO):
    country_iso3: str
    country_name: str
    cache_version_id: str
    availability_cache_version_id: str | None = None
    currency_code: str | None = None
    currency_name: str | None = None
    date_start: date | str | None = None
    date_end: date | str | None = None
    latest_price_date: date | str | None = None
    priced_commodity_ids: tuple[int, ...] = ()
    admin1_names: tuple[str, ...] = ()
    commodities: tuple[CachedCommodityDTO, ...] = ()
    units: tuple[CachedUnitDTO, ...] = ()
    availability_units: tuple[CachedUnitDTO, ...] = ()
    markets: tuple[CachedMarketDTO, ...] = ()
    currencies: tuple[CachedCurrencyDTO, ...] = ()
    price_row_units: dict[int, PriceRowUnitDTO] = Field(default_factory=dict)


class MonthlyPriceRowDTO(_FrozenDTO):
    cache_version_id: str
    country_iso3: str
    commodity_id: int
    market_id: int
    price_date: date
    price: float
    currency_id: int | None = None
    currency_code: str | None = None
    currency_name: str | None = None
    commodity_unit_id: int | None = None
    commodity_unit_name: str | None = None
    price_type_id: int | None = None
    price_type_name: str = ""
    price_flag: str = ""
    original_frequency: str | None = None
    observations: int | None = None
    source_payload_hash: str | None = None
    admin1_name: str | None = None
    admin2_name: str | None = None
    market_name: str | None = None
    commodity_name: str | None = None
    data_source: str | None = None


class ExchangeRateRowDTO(_FrozenDTO):
    country_iso3: str
    date: date
    value: float
    currency_code: str | None = None
    currency_name: str | None = None
    is_official: bool = True


class ExchangeRateFetchDTO(_FrozenDTO):
    rows: tuple[ExchangeRateRowDTO, ...] = ()
    pages: int = 0
    permission_denied: bool = False
    error: str | None = None


class CommodityBackfillOutcomeDTO(_FrozenDTO):
    commodity_id: int
    attempted: bool = True
    fetched_rows: int = 0
    error: str | None = None
    timed_out: bool = False


class TargetedBackfillDTO(_FrozenDTO):
    rows: tuple[MonthlyPriceRowDTO, ...] = ()
    commodity_outcomes: dict[int, CommodityBackfillOutcomeDTO] = Field(default_factory=dict)
    raw_rows_fetched: int = 0
    excluded_non_real_rows: int = 0
    excluded_future_rows: int = 0
    deduplicated_rows: int = 0
    budget_exhausted: bool = False


class CountryCacheRefreshDTO(_FrozenDTO):
    status: Literal["updated", "no_update", "unavailable"]
    source_cache_version_id: str | None = None
    new_cache_version_id: str | None = None
    rows_fetched: int = 0
    rows_real: int = 0
    rows_saved: int = 0
    rows_skipped_existing: int = 0
    excluded_non_real_rows: int = 0
    excluded_future_rows: int = 0
    deduplicated_rows: int = 0
    warnings: tuple[str, ...] = ()
    budget_exhausted: bool = False


class BasketItemDTO(_FrozenDTO):
    basket_item_id: str
    basket_version_id: str
    commodity_id: int
    commodity_name_snapshot: str
    commodity_name: str
    databridges_unit_id: int | None = None
    databridges_unit: str
    unit: str
    weight_quantity: float = Field(gt=0)
    sort_order: int
    item_note: str | None = None


class BasketVersionDTO(_FrozenDTO):
    basket_version_id: str
    country_iso3: str
    version_number: int
    basket_role: Literal["primary", "secondary"]
    basket_name: str
    short_description: str | None = None
    scope_type: Literal["national", "selected_regions"]
    status: str
    created_at: str
    created_by_user_id: str
    cache_version_id_at_creation: str | None = None
    change_note: str | None = None
    regions: tuple[str, ...] = ()
    items: tuple[BasketItemDTO, ...] = ()


class HistoricalFxRowDTO(_FrozenDTO):
    date: date
    close: float = Field(gt=0)


class HistoricalFxFetchDTO(_FrozenDTO):
    available: bool
    configured: bool
    symbol: str
    source: str = "TradingEconomics fallback"
    rows: tuple[HistoricalFxRowDTO, ...] = ()
    error: str | None = None
    timed_out: bool = False


@runtime_checkable
class PriceDataPort(Protocol):
    """Neutral port over PriceCache and bounded DataBridges queries/backfill."""

    def cache_status(self) -> dict[str, Any]: ...

    def list_countries(self) -> list[dict[str, Any]]: ...

    def country_metadata(self, country_iso3: str) -> dict[str, Any] | None: ...

    def list_commodities(self, country_iso3: str) -> list[dict[str, Any]]: ...

    def query_monthly_prices(
        self,
        country_iso3: str,
        *,
        start_date: date | str,
        end_date: date | str,
        commodity_ids: Sequence[int] | None = None,
        admin1_names: Sequence[str] | None = None,
        price_type_name: str | None = None,
    ) -> list[dict[str, Any]]: ...

    def fetch_exchange_rates(
        self,
        country_iso3: str,
        *,
        currency_code: str,
        start_date: date | str,
        end_date: date | str,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]: ...

    def fetch_targeted_backfill(
        self,
        country_iso3: str,
        *,
        commodity_ids: Sequence[int],
        start_date: date | str,
        end_date: date | str,
        cache_version_id: str | None = None,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]: ...

    def refresh_country_cache(
        self,
        country_iso3: str,
        *,
        start_date: date | str,
        end_date: date | str,
        required_commodity_ids: Sequence[int],
        source_cache_version_id: str,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]: ...


@runtime_checkable
class BasketStorePort(Protocol):
    """Neutral port over versioned Primary/Secondary country food baskets."""

    def get_baskets(self, country_iso3: str) -> dict[str, dict[str, Any] | None]: ...

    def get_basket_version(
        self,
        country_iso3: str,
        role: str | None,
        basket_version_id: str,
    ) -> dict[str, Any] | None: ...

    def save_basket(
        self,
        country_iso3: str,
        role: str,
        payload: Mapping[str, Any],
    ) -> dict[str, Any]: ...

    def archive_secondary(self, country_iso3: str) -> dict[str, Any] | None: ...

    def list_history(
        self,
        country_iso3: str,
        role: str,
        *,
        limit: int = 20,
    ) -> list[dict[str, Any]]: ...


@runtime_checkable
class FxFallbackPort(Protocol):
    """Optional fallback port for historical exchange-rate series (e.g. TradingEconomics)."""

    def fetch_historical_fx(
        self,
        currency_code: str,
        start_date: date | str,
        end_date: date | str,
        *,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]: ...
