"""Pure domain catalog, country metadata, reportable-months, and basket facade.

Operates exclusively over `PriceDataPort` and `BasketStorePort` with zero direct
`price_cache`, SQL, or HTTP library imports.
"""

from __future__ import annotations

import math
import os
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any, Literal

import pandas as pd

from app.services.market_monitor.basket_calculation import (
    BasketCalculationSpec,
    BasketScopeValidationError,
    calculate_basket_series,
    canonicalize_run_regions,
)
from app.services.market_monitor.features import (
    SecondBasketFeatureDisabled,
    market_monitor_second_basket_enabled,
    normalize_secondary_request,
)
from app.services.market_monitor.contracts import ContractError
from app.services.market_monitor.ports import (
    BasketVersionDTO,
    CachedCountrySummaryDTO,
    CacheStatusDTO,
    CountryCacheRefreshDTO,
    CountryCatalogDTO,
    MonthlyPriceRowDTO,
)
from app.services.market_monitor.schemas import ApiError, BasketSavePayload
from app.shared.countries import COUNTRY_CURRENCIES, resolve_country

_REAL_PRICE_FLAG_COMPONENTS = frozenset({"actual", "aggregate", "aggregated"})
_NON_RETAIL_PRICE_TYPES = frozenset({"wholesale", "farm gate", "farmgate", "producer"})

_OPERATOR_WARNING_MARKERS = (
    "CommodityUnits/List",
    "price metadata references",
    "non-real monthly price row",
    "future-dated monthly price row",
    "duplicate monthly price",
    "conflicting price values",
)


def current_month_start_utc() -> date:
    today = datetime.now(UTC).date()
    return date(today.year, today.month, 1)


def _date_obj(value: Any) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _date_wire(value: Any) -> str | None:
    parsed = _date_obj(value)
    return parsed.isoformat() if parsed else None


def _datetime_wire(value: Any) -> str | None:
    if value in (None, ""):
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _dedupe_preserve_order(values: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in values:
        text = str(item or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        out.append(text)
    return out


def _sanitize_warning(text: str) -> str:
    cleaned = str(text or "").strip()
    if len(cleaned) > 500:
        return cleaned[:497] + "..."
    return cleaned


def split_warning_audiences(warnings: Sequence[str]) -> tuple[list[str], list[str]]:
    user_warnings: list[str] = []
    operator_warnings: list[str] = []
    for warning in warnings:
        text = str(warning)
        if any(marker in text for marker in _OPERATOR_WARNING_MARKERS):
            operator_warnings.append(text)
        else:
            user_warnings.append(text)
    return user_warnings, operator_warnings


def _extract_cache_warnings(
    status: CacheStatusDTO, *, country_iso3: str | None = None
) -> list[str]:
    raw_items = list((status.validation_summary or {}).get("warnings") or [])
    if country_iso3:
        target = country_iso3.upper()
        country_warnings: list[str] = []
        for item in raw_items:
            if isinstance(item, str):
                country_warnings.append(_sanitize_warning(item))
                continue
            if not isinstance(item, Mapping):
                country_warnings.append(_sanitize_warning(str(item)))
                continue
            item_country = str(item.get("country_iso3") or "").upper()
            warning = item.get("warning")
            if warning and not item_country:
                country_warnings.append(_sanitize_warning(str(warning)))
            if item_country != target:
                continue
            nested = item.get("warnings")
            if isinstance(nested, list):
                country_warnings.extend(
                    _sanitize_warning(str(v)) for v in nested if v
                )
        if status.error_message:
            country_warnings.append(_sanitize_warning(status.error_message))
        return _dedupe_preserve_order(country_warnings)

    warnings: list[str] = []
    unit_warning: str | None = None
    metadata_reference_countries = 0
    metadata_reference_count = 0
    dedup_countries: set[str] = set()
    dedup_rows = 0
    excluded_non_real_countries: set[str] = set()
    excluded_non_real_rows = 0
    conflict_countries: set[str] = set()
    conflict_keys = 0
    other_warnings: list[str] = []

    for item in raw_items:
        if isinstance(item, str):
            other_warnings.append(_sanitize_warning(item))
            continue
        if not isinstance(item, Mapping):
            other_warnings.append(_sanitize_warning(str(item)))
            continue
        warning = item.get("warning")
        if warning:
            sanitized = _sanitize_warning(str(warning))
            if "CommodityUnits/List" in sanitized:
                unit_warning = unit_warning or sanitized
            else:
                other_warnings.append(sanitized)
        nested = item.get("warnings")
        if not isinstance(nested, list):
            continue
        item_country = str(item.get("country_iso3") or "").upper()
        for nested_warning in nested:
            text = str(nested_warning)
            if m := re.search(r"Found\s+(\d+)\s+price metadata references", text):
                metadata_reference_countries += 1
                metadata_reference_count += int(m.group(1))
                continue
            if m := re.search(r"Deduplicated\s+(\d+)\s+duplicate monthly price row", text):
                dedup_rows += int(m.group(1))
                if item_country:
                    dedup_countries.add(item_country)
                continue
            if m := re.search(r"Excluded\s+(\d+)\s+non-real monthly price row", text):
                excluded_non_real_rows += int(m.group(1))
                if item_country:
                    excluded_non_real_countries.add(item_country)
                continue
            if m := re.search(
                r"(\d+)\s+duplicate monthly price key\(s\).*conflicting price values",
                text,
            ):
                conflict_keys += int(m.group(1))
                if item_country:
                    conflict_countries.add(item_country)
                continue
            other_warnings.append(_sanitize_warning(text))

    if unit_warning:
        warnings.append(unit_warning)
    if metadata_reference_countries:
        warnings.append(
            "Price metadata references were missing from current commodity/market metadata for "
            f"{metadata_reference_countries} country/countries ({metadata_reference_count} reference(s)); "
            "historical price rows were still cached."
        )
    if dedup_rows:
        warnings.append(
            f"Deduplicated {dedup_rows} duplicate monthly price row(s) across "
            f"{len(dedup_countries)} country/countries before cache publication."
        )
    if excluded_non_real_rows:
        warnings.append(
            f"Excluded {excluded_non_real_rows} non-real monthly price row(s) across "
            f"{len(excluded_non_real_countries)} country/countries before cache publication; "
            "only actual/aggregate rows are cached."
        )
    if conflict_keys:
        warnings.append(
            f"{conflict_keys} duplicate monthly price key(s) across {len(conflict_countries)} "
            "country/countries had conflicting price values; deterministic best-ranked rows were kept."
        )
    warnings.extend(other_warnings[:10])
    if len(other_warnings) > 10:
        warnings.append(
            f"{len(other_warnings) - 10} additional cache warning(s) omitted from this summary."
        )
    if status.error_message:
        warnings.append(_sanitize_warning(status.error_message))
    return _dedupe_preserve_order(warnings)


def _format_cache_status(status: CacheStatusDTO) -> dict[str, Any]:
    warnings, operator_warnings = split_warning_audiences(_extract_cache_warnings(status))
    return {
        "source": "PriceCache",
        "has_active_cache": status.has_active_cache,
        "active_version_id": status.active_version_id,
        "status": status.status,
        "activated_at": _datetime_wire(status.activated_at),
        "completed_at": _datetime_wire(status.completed_at),
        "rows_prices": status.rows_prices,
        "rows_commodities": status.rows_commodities,
        "rows_markets": status.rows_markets,
        "rows_countries": status.rows_countries,
        "active_country_count": status.active_country_count,
        "validation_summary": status.validation_summary,
        "error_message": status.error_message,
        "warnings": warnings,
        "operator_warnings": operator_warnings,
    }


def bounded_cache_dates(
    start: Any,
    end: Any,
    latest: Any,
    *,
    current_month: date | None = None,
) -> tuple[dict[str, str] | None, str | None, bool]:
    cap = current_month or current_month_start_utc()
    start_d = _date_obj(start)
    end_d = _date_obj(end)
    latest_d = _date_obj(latest) or end_d
    has_future = any(v is not None and v > cap for v in (end_d, latest_d))
    if end_d and end_d > cap:
        end_d = cap
    if latest_d and latest_d > cap:
        latest_d = end_d or cap
    if start_d and end_d and start_d > end_d:
        return None, _date_wire(latest_d), has_future
    if not start_d or not end_d:
        return None, _date_wire(latest_d), has_future
    return {"start": start_d.isoformat(), "end": end_d.isoformat()}, _date_wire(latest_d), has_future


def categorize_commodity_names(commodity_names: Sequence[str]) -> dict[str, list[str]]:
    categories: dict[str, list[str]] = {
        "Cereals": [],
        "Pulses": [],
        "Oil": [],
        "Sugar": [],
        "Condiments": [],
        "Vegetables": [],
        "Livestock": [],
        "Fuel": [],
        "Exchange Rate": [],
        "Milling": [],
        "Wage": [],
        "Other": [],
    }
    for commodity in sorted({str(c).strip() for c in commodity_names if str(c).strip()}):
        lowered = commodity.lower()
        if any(tok in lowered for tok in ("sorghum", "maize", "wheat", "rice", "millet", "bread", "teff", "barley", "flour")):
            categories["Cereals"].append(commodity)
        elif any(tok in lowered for tok in ("beans", "lentil", "pea", "chickpea", "pulse", "cowpea", "groundnut")):
            categories["Pulses"].append(commodity)
        elif "oil" in lowered:
            categories["Oil"].append(commodity)
        elif "sugar" in lowered:
            categories["Sugar"].append(commodity)
        elif "salt" in lowered:
            categories["Condiments"].append(commodity)
        elif any(tok in lowered for tok in ("cabbage", "tomato", "onion", "vegetable", "leaves", "cassava", "sukuma", "pumpkin", "okra", "spinach")):
            categories["Vegetables"].append(commodity)
        elif "livestock" in lowered or any(tok in lowered for tok in ("goat", "sheep", "cattle", "chicken", "camel", "beef", "mutton")):
            categories["Livestock"].append(commodity)
        elif "fuel" in lowered or any(tok in lowered for tok in ("petrol", "diesel", "gasoline")):
            categories["Fuel"].append(commodity)
        elif "exchange" in lowered:
            categories["Exchange Rate"].append(commodity)
        elif "milling" in lowered:
            categories["Milling"].append(commodity)
        elif "wage" in lowered or "labour" in lowered:
            categories["Wage"].append(commodity)
        else:
            categories["Other"].append(commodity)
    return {name: values for name, values in categories.items() if values}


def infer_commodity_category(name: str) -> str:
    grouped = categorize_commodity_names([name])
    return next(iter(grouped.keys()), "Other")


def select_default_commodities(available: Sequence[str], max_items: int = 5) -> list[str]:
    defaults: list[str] = []
    priority_patterns = (
        "maize",
        "wheat",
        "rice",
        "sorghum",
        "millet",
        "beans",
        "lentil",
        "oil",
        "salt",
        "sugar",
    )
    for pattern in priority_patterns:
        for commodity in available:
            if pattern in commodity.lower() and commodity not in defaults:
                defaults.append(commodity)
                break
        if len(defaults) >= max_items:
            return defaults
    for commodity in available:
        if commodity not in defaults:
            defaults.append(commodity)
        if len(defaults) >= max_items:
            break
    return defaults


def is_real_price_flag(flag: Any) -> bool:
    normalized = str(flag or "").strip().lower()
    if not normalized:
        return True
    components = [c.strip() for c in normalized.split(",") if c.strip()]
    return bool(components) and all(
        c in _REAL_PRICE_FLAG_COMPONENTS for c in components
    )


def is_allowed_price_type(
    price_type_name: Any,
    *,
    price_type_mode: Literal["retail_only", "retail_or_blank", "all"] = "retail_only",
) -> bool:
    if price_type_mode == "all":
        return True
    normalized = str(price_type_name or "").strip().lower()
    if not normalized:
        return price_type_mode == "retail_or_blank"
    if normalized in _NON_RETAIL_PRICE_TYPES:
        return False
    return normalized == "retail"


def extract_catalog_unit_maps(
    catalog: CountryCatalogDTO,
) -> tuple[dict[int, float], dict[int, str]]:
    """Extract deterministic unit_id -> conversion_to_kg_l and unit_id -> name maps."""
    conversions: dict[int, float] = {}
    names: dict[int, str] = {}
    for unit in (*catalog.units, *catalog.availability_units):
        uid = int(unit.commodity_unit_id)
        if unit.commodity_unit_name and uid not in names:
            names[uid] = str(unit.commodity_unit_name).strip()
        raw_conv = unit.conversion_to_kg_l
        if raw_conv is not None and uid not in conversions:
            try:
                num = float(raw_conv)
                if math.isfinite(num) and num > 0.0:
                    conversions[uid] = num
            except (TypeError, ValueError):
                pass
    return conversions, names


def price_rows_to_report_frame(
    rows: Sequence[MonthlyPriceRowDTO | Mapping[str, Any]],
    *,
    canonical_country: str,
    iso3: str,
    name_by_id: Mapping[int, str] | None = None,
    price_type_mode: Literal["retail_only", "retail_or_blank", "all"] = "retail_only",
) -> pd.DataFrame:
    """Convert neutral monthly price DTOs/dicts into canonical report price DataFrame."""
    columns = [
        "Country",
        "Country ISO3",
        "Commodity",
        "Commodity ID",
        "Price Type",
        "Price Date",
        "Price",
        "Admin 1",
        "Admin 2",
        "Market Name",
        "Market ID",
        "Unit ID",
        "Unit",
        "Currency",
        "Currency Code",
        "Data Type",
        "Price Flag",
        "Observations",
        "Data Source",
    ]
    parsed_rows = [
        row if isinstance(row, MonthlyPriceRowDTO) else MonthlyPriceRowDTO.model_validate(row)
        for row in rows
    ]
    sorted_rows = sorted(
        parsed_rows,
        key=lambda r: (
            int(r.commodity_id),
            (r.commodity_name or "").strip().lower(),
            (r.price_type_name or "").strip().lower(),
            (r.currency_name or r.currency_code or "").strip().lower(),
            (r.commodity_unit_name or "").strip().lower(),
            r.price_date.isoformat(),
            int(r.market_id),
            (r.market_name or "").strip().lower(),
            (r.price_flag or "").strip().lower(),
            float(r.price),
            int(r.observations) if r.observations is not None else 10**12,
            (r.data_source or "").strip().lower(),
        ),
    )

    records: list[dict[str, Any]] = []
    for row in sorted_rows:
        flag = str(row.price_flag or "").strip().lower()
        if not is_real_price_flag(flag):
            continue
        if not is_allowed_price_type(row.price_type_name, price_type_mode=price_type_mode):
            continue
        price = pd.to_numeric(row.price, errors="coerce")
        price_date = pd.to_datetime(row.price_date, errors="coerce")
        if pd.isna(price) or pd.isna(price_date):
            continue
        numeric_price = float(price)
        if not math.isfinite(numeric_price) or numeric_price <= 0.0:
            continue
        flag_parts = [c.strip() for c in flag.split(",") if c.strip()]
        if any(c in {"aggregate", "aggregated"} for c in flag_parts):
            data_type = "Aggregated"
        elif flag_parts:
            data_type = flag_parts[0].title()
        else:
            data_type = ""
        commodity_label = (
            (name_by_id or {}).get(int(row.commodity_id))
            or row.commodity_name
            or str(row.commodity_id)
        )
        records.append(
            {
                "Country": canonical_country,
                "Country ISO3": iso3,
                "Commodity": commodity_label,
                "Commodity ID": int(row.commodity_id),
                "Price Type": row.price_type_name or "",
                "Price Date": price_date.to_period("M").to_timestamp(),
                "Price": float(price),
                "Admin 1": row.admin1_name or "Unknown",
                "Admin 2": row.admin2_name or "",
                "Market Name": row.market_name or "Unknown",
                "Market ID": int(row.market_id),
                "Unit ID": row.commodity_unit_id,
                "Unit": row.commodity_unit_name or "",
                "Currency": row.currency_name or row.currency_code or "",
                "Currency Code": row.currency_code or "",
                "Data Type": data_type,
                "Price Flag": flag,
                "Observations": row.observations,
                "Data Source": row.data_source or "PriceCache",
            }
        )
    if not records:
        return pd.DataFrame(columns=columns)
    df = pd.DataFrame(records)
    sort_columns = [
        "Commodity ID",
        "Commodity",
        "Price Type",
        "Currency",
        "Unit",
        "Price Date",
        "Market ID",
        "Market Name",
        "Price Flag",
        "Price",
        "Observations",
        "Data Source",
    ]
    return df.sort_values(sort_columns, na_position="last").drop_duplicates().reset_index(drop=True)


def resolve_country_or_error(country: str, *, status_code: int = 404) -> tuple[str, str]:
    try:
        return resolve_country(country)
    except ValueError as exc:
        raise ContractError(
            status_code,
            ApiError(code="invalid_country", message=str(exc)),
        ) from exc


def get_cache_status(deps: Any) -> dict[str, Any]:
    status = CacheStatusDTO.model_validate(deps.price_data.cache_status())
    return _format_cache_status(status)


def list_supported_countries(
    deps: Any,
    *,
    current_month: date | None = None,
) -> dict[str, Any]:
    status = CacheStatusDTO.model_validate(deps.price_data.cache_status())
    formatted_status = _format_cache_status(status)
    if not status.has_active_cache:
        return {
            "countries": [],
            "cache_status": formatted_status,
            "warnings": formatted_status["warnings"],
            "operator_warnings": formatted_status["operator_warnings"],
        }

    cap = current_month or current_month_start_utc()
    countries: list[dict[str, Any]] = []
    for raw in deps.price_data.list_countries():
        entry = CachedCountrySummaryDTO.model_validate(raw)
        date_range, latest_cached_date, _ = bounded_cache_dates(
            entry.date_start,
            entry.date_end,
            entry.latest_price_date,
            current_month=cap,
        )
        countries.append(
            {
                "name": entry.country_name,
                "iso3": entry.country_iso3,
                "currency_code": entry.currency_code,
                "currency_name": entry.currency_name,
                "has_data": entry.has_data,
                "source": "PriceCache",
                "cache_version_id": entry.cache_version_id,
                "latest_cached_date": latest_cached_date,
                "date_range": date_range,
            }
        )
    countries.sort(key=lambda item: str(item["name"]))
    return {
        "countries": countries,
        "cache_status": formatted_status,
        "warnings": formatted_status["warnings"],
        "operator_warnings": formatted_status["operator_warnings"],
    }


def load_validated_country_catalog(
    deps: Any,
    country: str,
    *,
    country_error_status: int = 404,
) -> tuple[str, str, CacheStatusDTO, CountryCatalogDTO]:
    canonical, iso3 = resolve_country_or_error(country, status_code=country_error_status)
    status = CacheStatusDTO.model_validate(deps.price_data.cache_status())
    if not status.has_active_cache:
        raise ContractError(
            503,
            ApiError(
                code="price_cache_unavailable",
                message="No active PriceCache version is available. Run a cache refresh first.",
            ),
        )
    raw_catalog = deps.price_data.country_metadata(iso3)
    if raw_catalog is None:
        raise ContractError(
            503,
            ApiError(
                code="price_cache_unavailable",
                message=f"No active PriceCache metadata/availability is available for {canonical} ({iso3}).",
            ),
        )
    catalog = CountryCatalogDTO.model_validate(raw_catalog)
    return canonical, iso3, status, catalog


def get_country_metadata(
    deps: Any,
    country: str,
    *,
    current_month: date | None = None,
) -> dict[str, Any]:
    canonical, iso3, status, catalog = load_validated_country_catalog(deps, country)
    cap = current_month or current_month_start_utc()
    country_name = catalog.country_name or canonical
    currency = _country_currency(catalog.currency_code, catalog.currency_name, canonical)
    priced_ids = set(catalog.priced_commodity_ids)
    price_units = catalog.price_row_units

    def _commodity_item(item: Any, *, priced: bool) -> dict[str, Any]:
        fallback = price_units.get(item.commodity_id)
        unit_id = item.commodity_unit_id or (fallback.unit_id if fallback else None)
        unit_name = item.commodity_unit_name or (fallback.unit_name if fallback else None)
        return {
            "id": item.commodity_id,
            "name": item.commodity_name,
            "category": item.category_name or infer_commodity_category(item.commodity_name),
            "unit_id": unit_id,
            "unit": unit_name,
            "unit_name": unit_name,
            "priced": priced,
        }

    priced_items = sorted(
        (c for c in catalog.commodities if c.commodity_id in priced_ids),
        key=lambda c: (c.commodity_name.lower(), c.commodity_id),
    )
    unpriced_items = sorted(
        (c for c in catalog.commodities if c.commodity_id not in priced_ids),
        key=lambda c: (c.commodity_name.lower(), c.commodity_id),
    )
    commodities = [_commodity_item(item, priced=True) for item in priced_items]
    unpriced_payload = [_commodity_item(item, priced=False) for item in unpriced_items]
    commodity_names = [str(item["name"]) for item in commodities if item.get("name")]

    units_by_id: dict[int, dict[str, Any]] = {}
    for unit in catalog.units:
        units_by_id[unit.commodity_unit_id] = {
            "id": unit.commodity_unit_id,
            "name": unit.commodity_unit_name,
            "conversion_to_kg_l": unit.conversion_to_kg_l,
            "source": "cached_units",
        }
    for unit in catalog.availability_units:
        units_by_id.setdefault(
            unit.commodity_unit_id,
            {
                "id": unit.commodity_unit_id,
                "name": unit.commodity_unit_name,
                "conversion_to_kg_l": unit.conversion_to_kg_l,
                "source": "price_rows",
            },
        )
    units = sorted(units_by_id.values(), key=lambda item: str(item["name"]).lower())
    markets = sorted(
        (
            {
                "market_id": m.market_id,
                "market_name": m.market_name,
                "admin1_name": m.admin1_name or "",
                "admin1_code": None,
                "admin2_name": m.admin2_name or "",
                "admin2_code": None,
                "latitude": m.latitude,
                "longitude": m.longitude,
                "country": country_name,
                "iso3": iso3,
            }
            for m in catalog.markets
        ),
        key=lambda item: str(item["market_name"]),
    )
    regions = list(catalog.admin1_names) or sorted(
        {str(m["admin1_name"]) for m in markets if m.get("admin1_name")}
    )
    date_range, latest_cached_date, has_future_dates = bounded_cache_dates(
        catalog.date_start,
        catalog.date_end,
        catalog.latest_price_date,
        current_month=cap,
    )
    warnings, operator_warnings = split_warning_audiences(
        _extract_cache_warnings(status, country_iso3=iso3)
    )
    if not priced_ids:
        warnings.append(
            f"PriceCache has no priced commodity IDs for {country_name}; basket setup is disabled."
        )
    if date_range is None:
        warnings.append(f"PriceCache has no monthly price date range for {country_name}.")
    if has_future_dates:
        warnings.append(
            "PriceCache contains future-dated monthly prices for this country; "
            f"time period options are capped at the current month ({cap.strftime('%Y-%m')})."
        )
    if not units:
        warnings.append(
            "No commodity unit metadata is available in the active cache for this country; report rows may show blank units."
        )

    effective_version = catalog.availability_cache_version_id or catalog.cache_version_id
    return {
        "country": country_name,
        "iso3": iso3,
        "currency": currency,
        "commodities": commodities,
        "unpriced_commodities": unpriced_payload,
        "units": units,
        "commodity_categories": categorize_commodity_names(commodity_names),
        "default_commodities": select_default_commodities(commodity_names),
        "regions": regions,
        "markets": markets,
        "date_range": date_range,
        "metadata_price_window": {
            "start": date_range.get("start") if date_range else None,
            "end": date_range.get("end") if date_range else None,
            "months": None,
            "bounded": False,
            "source": "PriceCache",
        },
        "latest_cached_date": latest_cached_date,
        "cache_version_id": effective_version,
        "source": "PriceCache",
        "cache_status": _format_cache_status(status),
        "warnings": warnings,
        "operator_warnings": operator_warnings,
    }


def list_country_commodities(
    deps: Any,
    country: str | None = None,
) -> dict[str, Any]:
    if not country:
        return {
            "commodities": [],
            "categories": {},
            "warning": "Select a country to load PriceCache commodity options.",
        }
    meta = get_country_metadata(deps, country)
    names = [str(item["name"]) for item in meta["commodities"] if item.get("name")]
    return {
        "country": meta["country"],
        "commodities": [{"name": name} for name in names],
        "categories": categorize_commodity_names(names),
    }


def get_country_baskets(
    deps: Any,
    country: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    canonical, iso3 = resolve_country_or_error(country)
    raw = deps.baskets.get_baskets(iso3)
    primary = (
        BasketVersionDTO.model_validate(raw["primary"]).model_dump(mode="json")
        if raw.get("primary")
        else None
    )
    secondary = (
        BasketVersionDTO.model_validate(raw["secondary"]).model_dump(mode="json")
        if raw.get("secondary")
        else None
    )
    return {
        "country": canonical,
        "iso3": iso3,
        "primary": primary,
        "secondary": secondary,
        "needs_primary_setup": primary is None,
        "has_secondary": secondary is not None,
        "second_basket_enabled": market_monitor_second_basket_enabled(environ),
    }


def save_country_basket(
    deps: Any,
    country: str,
    role: str,
    payload: Mapping[str, Any] | BasketSavePayload,
    *,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    canonical, iso3 = resolve_country_or_error(country)
    normalized_role = str(role or "").strip().lower()
    if normalized_role not in {"primary", "secondary"}:
        raise ContractError(
            422,
            ApiError(
                code="invalid_basket_role",
                message=f"Invalid basket role {role!r}; expected 'primary' or 'secondary'.",
            ),
        )
    if normalized_role == "secondary" and not market_monitor_second_basket_enabled(environ):
        err = SecondBasketFeatureDisabled()
        raise ContractError(err.status_code, ApiError(code=err.code, message=str(err)))

    if isinstance(payload, BasketSavePayload):
        body = payload.model_dump(mode="json", exclude_none=True)
        explicit_role = payload.basket_role
    elif isinstance(payload, Mapping):
        body = dict(payload)
        explicit_role = body.get("basket_role") if "basket_role" in body else None
    else:
        raise ContractError(
            422,
            ApiError(code="invalid_basket", message="Basket payload must be an object."),
        )

    if explicit_role is not None and str(explicit_role).strip().lower() != normalized_role:
        raise ContractError(
            422,
            ApiError(
                code="invalid_basket",
                message=f"Basket role {explicit_role!r} does not match the {normalized_role!r} endpoint.",
            ),
        )

    try:
        deps.baskets.save_basket(iso3, normalized_role, body)
    except ValueError as exc:
        raise ContractError(
            422,
            ApiError(code="invalid_basket", message=str(exc)),
        ) from exc
    return get_country_baskets(deps, canonical, environ=environ)


def list_country_basket_history(
    deps: Any,
    country: str,
    role: str,
    *,
    limit: int = 20,
) -> dict[str, Any]:
    canonical, iso3 = resolve_country_or_error(country)
    normalized_role = str(role or "").strip().lower()
    if normalized_role not in {"primary", "secondary"}:
        raise ContractError(
            422,
            ApiError(
                code="invalid_basket_role",
                message=f"Invalid basket role {role!r}; expected 'primary' or 'secondary'.",
            ),
        )
    versions = [
        BasketVersionDTO.model_validate(item).model_dump(mode="json")
        for item in deps.baskets.list_history(iso3, normalized_role, limit=limit)
    ]
    return {
        "country": canonical,
        "iso3": iso3,
        "basket_role": normalized_role,
        "versions": versions,
    }


def archive_secondary_basket(
    deps: Any,
    country: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    if not market_monitor_second_basket_enabled(environ):
        err = SecondBasketFeatureDisabled()
        raise ContractError(err.status_code, ApiError(code=err.code, message=str(err)))
    canonical, iso3 = resolve_country_or_error(country)
    archived_raw = deps.baskets.archive_secondary(iso3)
    archived = (
        BasketVersionDTO.model_validate(archived_raw).model_dump(mode="json")
        if archived_raw
        else None
    )
    response = get_country_baskets(deps, canonical, environ=environ)
    response["archived_secondary"] = archived
    return response


def resolve_locked_baskets(
    deps: Any,
    canonical_country: str,
    iso3: str,
    *,
    primary_basket_version_id: str | None = None,
    include_secondary_basket: bool = True,
    secondary_basket_version_id: str | None = None,
    require_primary: bool = True,
) -> tuple[BasketVersionDTO | None, BasketVersionDTO | None, bool]:
    """Resolve and version-check active primary and optional secondary baskets."""
    raw = deps.baskets.get_baskets(iso3)
    primary = BasketVersionDTO.model_validate(raw["primary"]) if raw.get("primary") else None
    secondary = (
        BasketVersionDTO.model_validate(raw["secondary"]) if raw.get("secondary") else None
    )
    requested_primary = (primary_basket_version_id or "").strip() or None
    if primary is None:
        if requested_primary:
            raise ContractError(
                409,
                ApiError(
                    code="basket_version_conflict",
                    message="The selected primary basket version is no longer active. Refresh the country baskets and try again.",
                ),
            )
        if require_primary:
            raise ContractError(
                409,
                ApiError(
                    code="basket_not_configured",
                    message=(
                        f"No active primary food basket is configured for {canonical_country}. "
                        "Create a primary country basket before generating a bulletin."
                    ),
                ),
            )
        return None, None, False

    if requested_primary and requested_primary != primary.basket_version_id:
        raise ContractError(
            409,
            ApiError(
                code="basket_version_conflict",
                message=(
                    f"The selected primary basket {primary.basket_name!r} version is no longer active. "
                    "Refresh the country baskets and run the report again."
                ),
            ),
        )

    if not include_secondary_basket:
        return primary, None, False

    requested_secondary = (secondary_basket_version_id or "").strip() or None
    if secondary is None:
        if requested_secondary:
            raise ContractError(
                409,
                ApiError(
                    code="basket_version_conflict",
                    message=(
                        "The selected secondary basket version is no longer active. "
                        "Refresh the country baskets and run the report again."
                    ),
                ),
            )
        return primary, None, False

    if requested_secondary and requested_secondary != secondary.basket_version_id:
        raise ContractError(
            409,
            ApiError(
                code="basket_version_conflict",
                message=(
                    f"The selected secondary basket {secondary.basket_name!r} version is no longer active. "
                    "Refresh the country baskets and run the report again."
                ),
            ),
        )
    return primary, secondary, True


def get_reportable_months(
    deps: Any,
    country: str,
    *,
    basket_version_id: str | None = None,
    primary_basket_version_id: str | None = None,
    include_secondary_basket: bool | None = None,
    secondary_basket_version_id: str | None = None,
    admin1_list: Sequence[str] | None = None,
    environ: Mapping[str, str] | None = None,
    current_month: date | None = None,
) -> dict[str, Any]:
    secondary_payload: dict[str, Any] = {
        "secondary_basket_version_id": secondary_basket_version_id,
    }
    if include_secondary_basket is not None:
        secondary_payload["include_secondary_basket"] = include_secondary_basket
    try:
        norm_include_sec, norm_sec_id = normalize_secondary_request(
            secondary_payload,
            enabled=market_monitor_second_basket_enabled(environ),
        )
    except SecondBasketFeatureDisabled as exc:
        raise ContractError(
            exc.status_code, ApiError(code=exc.code, message=str(exc))
        ) from exc

    canonical, iso3, _status, catalog = load_validated_country_catalog(deps, country)
    requested_primary = (primary_basket_version_id or basket_version_id or "").strip() or None
    primary, secondary, secondary_included = resolve_locked_baskets(
        deps,
        canonical,
        iso3,
        primary_basket_version_id=requested_primary,
        include_secondary_basket=norm_include_sec,
        secondary_basket_version_id=norm_sec_id,
        require_primary=False,
    )
    specs: list[BasketCalculationSpec] = []
    if primary is not None:
        specs.append(BasketCalculationSpec.from_snapshot(primary.model_dump(mode="json")))
    if secondary_included and secondary is not None:
        specs.append(BasketCalculationSpec.from_snapshot(secondary.model_dump(mode="json")))

    available_regions = list(catalog.admin1_names) or sorted(
        {str(m.admin1_name) for m in catalog.markets if m.admin1_name}
    )
    try:
        run_regions = canonicalize_run_regions(admin1_list, available_regions)
    except BasketScopeValidationError as exc:
        raise ContractError(
            422, ApiError(code="invalid_region_scope", message=str(exc))
        ) from exc

    cap = current_month or current_month_start_utc()
    cache_version_id = catalog.availability_cache_version_id or catalog.cache_version_id
    start_d = _date_obj(catalog.date_start)
    latest_cached = _date_obj(catalog.date_end)
    if latest_cached and latest_cached > cap:
        latest_cached = cap

    primary_spec = next((s for s in specs if s.role == "primary"), None)
    secondary_spec = next((s for s in specs if s.role == "secondary"), None)
    base: dict[str, Any] = {
        "country": canonical,
        "iso3": iso3,
        "cache_version_id": cache_version_id,
        "basket_version_id": primary_spec.basket_version_id if primary_spec else None,
        "primary_basket_version_id": primary_spec.basket_version_id if primary_spec else None,
        "secondary_basket_version_id": secondary_spec.basket_version_id if secondary_spec else None,
        "secondary_basket_included": bool(secondary_included and secondary_spec is not None),
        "applicable_regions": {"primary": [], "secondary": []},
        "primary_reportable_months": [],
        "secondary_reportable_months": [],
        "joint_reportable_months": [],
        "latest_primary_reportable_month": None,
        "latest_secondary_reportable_month": None,
        "latest_joint_reportable_month": None,
        "missing_by_basket_and_month": {"primary": None, "secondary": None},
        "reportable_months": [],
        "latest_reportable_month": None,
        "latest_cached_month": latest_cached.strftime("%Y-%m") if latest_cached else None,
        "latest_cached_real_month": None,
        "missing_by_month": {},
        "warnings": [],
    }
    if primary_spec is None:
        base["warnings"].append(f"No active food basket is configured for {canonical}.")
        return base
    if start_d is None or latest_cached is None or start_d > latest_cached:
        base["warnings"].append(f"PriceCache has no monthly price date range for {canonical}.")
        return base

    required_ids = sorted({item.commodity_id for spec in specs for item in spec.items})
    if not required_ids:
        base["warnings"].append(
            f"The active primary food basket for {canonical} has no commodities."
        )
        return base

    end_bound = (pd.Timestamp(latest_cached) + pd.offsets.MonthEnd(0)).date()
    raw_rows = deps.price_data.query_monthly_prices(
        iso3,
        start_date=start_d,
        end_date=end_bound,
        commodity_ids=required_ids,
    )
    frame = price_rows_to_report_frame(
        raw_rows,
        canonical_country=canonical,
        iso3=iso3,
        price_type_mode="retail_only",
    )
    if not frame.empty:
        # Enforce single report currency before reportable-month evaluation (MB-1.1).
        target_code = str(catalog.currency_code or "").strip().upper()
        if not target_code:
            fallback_meta = COUNTRY_CURRENCIES.get(canonical, {})
            target_code = str(fallback_meta.get("code") or "").strip().upper()
        codes = frame["Currency Code"].fillna("").astype(str).str.strip().str.upper()
        labels = frame["Currency"].fillna("").astype(str).str.strip()
        keys = codes.where(codes != "", labels.str.casefold())
        distinct_keys = sorted({k for k in keys if k})
        if len(distinct_keys) > 1:
            if target_code and target_code in distinct_keys:
                chosen_key = target_code
            else:
                non_blank = keys[keys != ""]
                chosen_key = str(non_blank.value_counts().idxmax())
            frame = frame[keys == chosen_key].copy()
        latest_real = frame["Price Date"].max()
        if pd.notna(latest_real):
            base["latest_cached_real_month"] = pd.Timestamp(latest_real).strftime("%Y-%m")

    unit_conversions, unit_names_by_id = extract_catalog_unit_maps(catalog)
    months = pd.date_range(start=start_d, end=latest_cached, freq="MS")
    try:
        calculation = calculate_basket_series(
            frame,
            specs,
            full_date_index=months,
            run_regions=run_regions,
            available_regions=available_regions,
            unit_conversions=unit_conversions,
            unit_names_by_id=unit_names_by_id,
        )
    except BasketScopeValidationError as exc:
        raise ContractError(
            422, ApiError(code="invalid_region_scope", message=str(exc))
        ) from exc

    base["applicable_regions"] = {
        "primary": list(calculation.applicable_regions.get("primary", [])),
        "secondary": list(calculation.applicable_regions.get("secondary", [])),
    }
    base["warnings"].extend(calculation.warnings)

    role_reportable: dict[str, list[str]] = {"primary": [], "secondary": []}
    for spec in specs:
        summary = calculation.summaries.get(spec.role, pd.DataFrame())
        if not summary.empty:
            role_reportable[spec.role] = [
                pd.Timestamp(val).strftime("%Y-%m")
                for val in summary.loc[summary["Complete"].astype(bool), "Date"].tolist()
            ]
        base["missing_by_basket_and_month"][spec.role] = _reportability_missing_for_spec(
            spec, calculation
        )

    primary_months = role_reportable["primary"]
    secondary_months = role_reportable["secondary"] if secondary_included else []
    joint_months = (
        [m for m in primary_months if m in set(secondary_months)]
        if secondary_included and secondary_spec is not None
        else list(primary_months)
    )
    base.update(
        {
            "primary_reportable_months": primary_months,
            "secondary_reportable_months": secondary_months,
            "joint_reportable_months": joint_months,
            "latest_primary_reportable_month": primary_months[-1] if primary_months else None,
            "latest_secondary_reportable_month": (
                secondary_months[-1] if secondary_months else None
            ),
            "latest_joint_reportable_month": joint_months[-1] if joint_months else None,
            "reportable_months": joint_months,
            "latest_reportable_month": joint_months[-1] if joint_months else None,
        }
    )
    base["missing_by_month"] = _flatten_effective_missing(
        base["missing_by_basket_and_month"],
        include_secondary=bool(secondary_included and secondary_spec is not None),
    )
    if not joint_months:
        base["warnings"].append(
            f"No complete actual-price basket month is available for {canonical}."
        )
    return base


def refresh_reportable_months(
    deps: Any,
    country: str,
    *,
    basket_version_id: str | None = None,
    primary_basket_version_id: str | None = None,
    include_secondary_basket: bool | None = None,
    secondary_basket_version_id: str | None = None,
    admin1_list: Sequence[str] | None = None,
    budget_deadline: float | None = None,
    environ: Mapping[str, str] | None = None,
    current_month: date | None = None,
) -> dict[str, Any]:
    selection_kwargs = {
        "basket_version_id": basket_version_id,
        "primary_basket_version_id": primary_basket_version_id,
        "include_secondary_basket": include_secondary_basket,
        "secondary_basket_version_id": secondary_basket_version_id,
        "admin1_list": list(admin1_list or ()),
        "environ": environ,
        "current_month": current_month,
    }
    before = get_reportable_months(deps, country, **selection_kwargs)
    canonical = before["country"]
    iso3 = before["iso3"]
    env = os.environ if environ is None else environ
    manual_enabled = str(
        env.get("MARKET_MONITOR_MANUAL_REFRESH_ENABLED", "true")
    ).strip().lower() not in {"0", "false", "no", "off"}
    if not manual_enabled:
        return _build_refresh_response(
            canonical=canonical,
            iso3=iso3,
            status="unavailable",
            before=before,
            warnings=["Manual DataBridges refresh is disabled."],
        )

    source_cache_version_id = str(before.get("cache_version_id") or "").strip()
    if not source_cache_version_id:
        raise ContractError(
            503,
            ApiError(
                code="price_cache_unavailable",
                message=f"No active PriceCache availability is available for {canonical} ({iso3}).",
            ),
        )

    primary, secondary, secondary_included = resolve_locked_baskets(
        deps,
        canonical,
        iso3,
        primary_basket_version_id=(
            primary_basket_version_id or basket_version_id or ""
        ).strip()
        or None,
        include_secondary_basket=bool(before.get("secondary_basket_included")),
        secondary_basket_version_id=secondary_basket_version_id,
        require_primary=False,
    )
    if primary is None:
        return _build_refresh_response(
            canonical=canonical,
            iso3=iso3,
            status="no_update",
            before=before,
            source_cache_version_id=source_cache_version_id,
            warnings=[f"No active food basket is configured for {canonical}; refresh skipped."],
        )

    specs = [BasketCalculationSpec.from_snapshot(primary.model_dump(mode="json"))]
    if secondary_included and secondary is not None:
        specs.append(BasketCalculationSpec.from_snapshot(secondary.model_dump(mode="json")))
    required_ids = sorted({item.commodity_id for spec in specs for item in spec.items})

    cap = current_month or current_month_start_utc()
    latest_rep_str = before.get("latest_reportable_month")
    if latest_rep_str:
        latest_rep = date.fromisoformat(f"{str(latest_rep_str)[:7]}-01")
        start_month = (pd.Timestamp(latest_rep) + pd.DateOffset(months=1)).date().replace(day=1)
    else:
        start_month = (pd.Timestamp(cap) - pd.DateOffset(months=12)).date().replace(day=1)
    end_month = cap
    months_checked = (
        [m.strftime("%Y-%m") for m in pd.date_range(start=start_month, end=end_month, freq="MS")]
        if start_month <= end_month
        else []
    )
    if not months_checked:
        return _build_refresh_response(
            canonical=canonical,
            iso3=iso3,
            status="no_update",
            before=before,
            source_cache_version_id=source_cache_version_id,
            checked_start_month=start_month.strftime("%Y-%m"),
            checked_end_month=end_month.strftime("%Y-%m"),
            months_checked=[],
            required_commodity_ids=required_ids,
            warnings=["The active cache already has a reportable current month."],
        )

    end_bound = (pd.Timestamp(end_month) + pd.offsets.MonthEnd(0)).date()
    outcome = CountryCacheRefreshDTO.model_validate(
        deps.price_data.refresh_country_cache(
            iso3,
            start_date=start_month,
            end_date=end_bound,
            required_commodity_ids=required_ids,
            source_cache_version_id=source_cache_version_id,
            budget_deadline=budget_deadline,
        )
    )
    after = (
        get_reportable_months(deps, country, **selection_kwargs)
        if outcome.status == "updated"
        else before
    )
    return _build_refresh_response(
        canonical=canonical,
        iso3=iso3,
        status=outcome.status,
        before=before,
        after=after,
        source_cache_version_id=source_cache_version_id,
        new_cache_version_id=outcome.new_cache_version_id,
        checked_start_month=start_month.strftime("%Y-%m"),
        checked_end_month=end_month.strftime("%Y-%m"),
        months_checked=months_checked,
        required_commodity_ids=required_ids,
        rows_fetched=outcome.rows_fetched,
        rows_real=outcome.rows_real,
        rows_saved=outcome.rows_saved,
        rows_skipped_existing=outcome.rows_skipped_existing,
        excluded_non_real_rows=outcome.excluded_non_real_rows,
        excluded_future_rows=outcome.excluded_future_rows,
        deduplicated_rows=outcome.deduplicated_rows,
        warnings=list(outcome.warnings),
    )


def _country_currency(
    code: str | None, name: str | None, fallback_country: str
) -> dict[str, str]:
    if code or name:
        return {"code": str(code or "USD"), "name": str(name or code or "US Dollar")}
    return dict(
        COUNTRY_CURRENCIES.get(fallback_country, {"code": "USD", "name": "US Dollar"})
    )


def _reportability_missing_for_spec(
    spec: BasketCalculationSpec, calculation: Any
) -> dict[str, Any]:
    rows = (
        calculation.national[calculation.national["BasketRole"] == spec.role]
        if spec.scope_type == "national"
        else calculation.regional[calculation.regional["BasketRole"] == spec.role]
    )
    months: dict[str, list[dict[str, Any]]] = {}
    if not rows.empty:
        for row in rows.to_dict(orient="records"):
            if bool(row.get("Complete")):
                continue
            label = pd.Timestamp(row["Date"]).strftime("%Y-%m")
            months.setdefault(label, []).append(
                {
                    "region": row.get("Region"),
                    "scope_label": row.get("ScopeLabel"),
                    "missing_component_names": list(
                        row.get("MissingComponentNames") or []
                    ),
                }
            )
    return {
        "basket_version_id": spec.basket_version_id,
        "basket_name": spec.name,
        "scope_type": spec.scope_type,
        "scope_label": (
            "National"
            if spec.scope_type == "national"
            else "Average across selected regions"
        ),
        "months": months,
    }


def _flatten_effective_missing(
    missing_by_role: Mapping[str, Any], *, include_secondary: bool
) -> dict[str, list[str]]:
    roles = ("primary", "secondary") if include_secondary else ("primary",)
    output: dict[str, list[str]] = {}
    for role in roles:
        role_payload = missing_by_role.get(role)
        if not isinstance(role_payload, Mapping):
            continue
        basket_name = str(role_payload.get("basket_name") or role)
        for month, entries in (role_payload.get("months") or {}).items():
            for entry in entries or []:
                region = entry.get("region") if isinstance(entry, Mapping) else None
                names = (
                    entry.get("missing_component_names")
                    if isinstance(entry, Mapping)
                    else None
                ) or []
                for name in names:
                    if include_secondary:
                        label = f"{role} basket {basket_name}"
                        if region:
                            label += f" / {region}"
                        label += f": {name}"
                    else:
                        label = str(name)
                    if label not in output.setdefault(str(month), []):
                        output[str(month)].append(label)
    return output


def _build_refresh_response(
    *,
    canonical: str,
    iso3: str,
    status: str,
    before: dict[str, Any],
    after: dict[str, Any] | None = None,
    source_cache_version_id: str | None = None,
    new_cache_version_id: str | None = None,
    checked_start_month: str | None = None,
    checked_end_month: str | None = None,
    months_checked: list[str] | None = None,
    required_commodity_ids: list[int] | None = None,
    rows_fetched: int = 0,
    rows_real: int = 0,
    rows_saved: int = 0,
    rows_skipped_existing: int = 0,
    excluded_non_real_rows: int = 0,
    excluded_future_rows: int = 0,
    deduplicated_rows: int = 0,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    effective_after = after or before
    before_months = set(before.get("reportable_months") or [])
    after_months = set(effective_after.get("reportable_months") or [])
    return {
        "country": canonical,
        "iso3": iso3,
        "status": status,
        "source_cache_version_id": source_cache_version_id
        or before.get("cache_version_id"),
        "new_cache_version_id": new_cache_version_id,
        "checked_start_month": checked_start_month,
        "checked_end_month": checked_end_month,
        "months_checked": list(months_checked or []),
        "required_commodity_ids": list(required_commodity_ids or []),
        "latest_reportable_month_before": before.get("latest_reportable_month"),
        "latest_reportable_month_after": effective_after.get("latest_reportable_month"),
        "new_reportable_months": sorted(after_months - before_months),
        "rows_fetched": rows_fetched,
        "rows_real": rows_real,
        "rows_saved": rows_saved,
        "rows_skipped_existing": rows_skipped_existing,
        "excluded_non_real_rows": excluded_non_real_rows,
        "excluded_future_rows": excluded_future_rows,
        "deduplicated_rows": deduplicated_rows,
        "missing_by_month": effective_after.get("missing_by_month") or {},
        "missing_by_basket_and_month": effective_after.get(
            "missing_by_basket_and_month"
        )
        or {"primary": None, "secondary": None},
        "reportability_before": before,
        "reportability_after": effective_after,
        "warnings": _dedupe_preserve_order([str(w) for w in (warnings or [])]),
    }
