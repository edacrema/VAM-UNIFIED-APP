"""Two-step scope validation (`validate_scope`) for HITL Market Bulletin.

Analogous to MFI Drafter 2.0's `validate_csv`: validates country/ISO3, target month,
language (`auto` -> locked `en`/`fr`/`es`), active primary & optional secondary food
basket versions, Admin1 region overlap, single report currency, the Price Data Hard
Gate (with deadline-bounded targeted DataBridges backfill), and optional-module data
eligibility — persisting an immutable `validated_scopes` record + frozen dataset
artifact (`id_prefix="mb"`).
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID

import numpy as np
import pandas as pd

from app.services.market_monitor.basket_calculation import (
    BasketCalculationSpec,
    BasketScopeValidationError,
    apply_primary_food_basket_aliases,
    calculate_basket_series,
    canonicalize_run_regions,
    missing_required_commodity_ids,
    normalize_frame_commodity_units,
    resolve_spec_regions,
    target_coverage_gaps,
)
from app.services.market_monitor.features import (
    SecondBasketFeatureDisabled,
    market_monitor_second_basket_enabled,
    normalize_secondary_request,
)
from app.services.market_monitor.catalog_service import (
    current_month_start_utc,
    extract_catalog_unit_maps,
    infer_commodity_category,
    load_validated_country_catalog,
    price_rows_to_report_frame,
    resolve_locked_baskets,
)
from app.services.market_monitor.contracts import ContractError, command_hash
from app.services.market_monitor.identity import (
    canonical_json_bytes,
    validated_scope_uuid,
)
from app.services.market_monitor.ports import (
    CountryCatalogDTO,
    ExchangeRateFetchDTO,
    HistoricalFxFetchDTO,
    MonthlyPriceRowDTO,
    TargetedBackfillDTO,
)
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.schemas import (
    CANONICAL_MODULE_ORDER,
    ApiError,
    CanonicalScopeSpec,
    FrozenMarketDataset,
    Issue,
    LockedBasketPreview,
    ModuleEligibilityPreview,
    OptionalModuleId,
    PriceGapSummary,
    ReportLanguage,
    ScopeValidationPreview,
    ValidatedScopeRecord,
    ValidateScopeCommand,
)
from app.services.market_monitor.i18n import resolve_report_language, t
from app.services.market_monitor.price_backfill import (
    BasketReferenceMonthMissing,
    CommodityGapStatus,
    PriceRequirement,
    ReportPriceBackfillUnavailable,
    ReportPriceGapReport,
)
from app.shared.countries import COUNTRY_CURRENCIES
from app.shared.persistence.ports import ArtifactScope
from app.shared.persistence.records import record

REPORT_LOOKBACK_MONTHS = 13
CHART_HISTORY_MONTHS = 73

_TIME_PERIOD_RE = re.compile(r"^(?P<year>\d{4})-(?P<month>0[1-9]|1[0-2])$")
_KG_UNITS = frozenset({"kg", "kgs", "kilogram", "kilograms"})
_LITRE_UNITS = frozenset({"l", "lt", "liter", "litre", "liters", "litres"})
_HEAD_UNITS = frozenset({"head", "heads"})
_PIECE_UNITS = frozenset({"piece", "pieces", "1 piece", "unit", "units"})

_FX_NEAR_STATIC_MAX_RANGE_RATIO = 0.005
_FX_FOOD_BASKET_USD_MAX = 250.0
_FX_COMMODITY_MEDIAN_USD_MAX = 20.0
_FX_MIN_COMMODITY_USD_SAMPLE = 3


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _dedupe_preserve_order(values: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for value in values:
        text = str(value or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        out.append(text)
    return out


def _module_env_enabled(environ: Mapping[str, str], env_key: str) -> bool:
    raw = environ.get(env_key)
    if raw is None or not str(raw).strip():
        return True
    return str(raw).strip().lower() not in {"0", "false", "no", "off"}


def parse_and_validate_time_period(
    time_period: str,
    *,
    request_id: UUID | None = None,
    current_month: date | None = None,
) -> tuple[str, date]:
    cleaned = str(time_period or "").strip()
    match = _TIME_PERIOD_RE.fullmatch(cleaned)
    if not match:
        raise ContractError(
            422,
            ApiError(
                code="invalid_time_period",
                message=f"Invalid time_period {time_period!r}; expected YYYY-MM.",
                request_id=request_id,
            ),
        )
    target = date(int(match.group("year")), int(match.group("month")), 1)
    cap = current_month or current_month_start_utc()
    if target > cap:
        raise ContractError(
            422,
            ApiError(
                code="future_time_period",
                message=(
                    f"Target time_period {cleaned} is in the future "
                    f"(latest allowed month is {cap.strftime('%Y-%m')})."
                ),
                request_id=request_id,
            ),
        )
    return cleaned, target


def select_single_report_currency(
    df: pd.DataFrame,
    *,
    requested_code: str | None,
    canonical_country: str,
    catalog_currency_code: str | None,
    catalog_currency_name: str | None,
) -> tuple[pd.DataFrame, str, str | None, list[str]]:
    """Select one authoritative currency for all report statistics and series."""
    fallback_meta = COUNTRY_CURRENCIES.get(canonical_country) or {}
    default_code = (
        (catalog_currency_code or "").strip().upper()
        or str(fallback_meta.get("code") or "").strip().upper()
        or "USD"
    )
    default_name = (
        (catalog_currency_name or "").strip()
        or str(fallback_meta.get("name") or "").strip()
        or None
    )
    explicit_code = (requested_code or "").strip().upper() or None

    if df.empty or "Currency" not in df.columns:
        chosen_code = explicit_code or default_code
        chosen_name = default_name if chosen_code == default_code else chosen_code
        return df, chosen_code, chosen_name, []

    labels = df["Currency"].fillna("").astype(str).str.strip()
    codes = (
        df["Currency Code"].fillna("").astype(str).str.strip().str.upper()
        if "Currency Code" in df.columns
        else pd.Series("", index=df.index, dtype=str)
    )
    # Group by canonical Currency Code when present so e.g. "USD" and "US Dollar"
    # sharing Currency Code="USD" are never split as separate currencies (MB-1.1).
    canonical_keys = codes.where(codes != "", labels.str.casefold())
    distinct_keys = sorted({k for k in canonical_keys if k})
    if len(distinct_keys) <= 1:
        selected_key = distinct_keys[0] if distinct_keys else None
        selected_label = (
            str(labels[canonical_keys == selected_key].iloc[0])
            if selected_key is not None and bool((canonical_keys == selected_key).any())
            else None
        )
        resolved_code = _resolve_code_from_subset(
            df, selected_label, explicit_code=explicit_code, default_code=default_code
        )
        return df, resolved_code, selected_label or default_name, []

    preferences: list[str] = []
    if explicit_code:
        preferences.append(explicit_code)
    if default_code:
        preferences.append(default_code)
    if default_name:
        preferences.append(default_name)

    selected_key: str | None = None
    for pref in preferences:
        if not pref:
            continue
        mask = (codes.str.lower() == pref.lower()) | (labels.str.lower() == pref.lower())
        if bool(mask.any()):
            selected_key = str(canonical_keys[mask].iloc[0])
            break
    if selected_key is None:
        non_blank = canonical_keys[canonical_keys != ""]
        selected_key = str(non_blank.value_counts().idxmax())

    filtered = df[canonical_keys == selected_key].copy()
    selected_label = str(labels[canonical_keys == selected_key].iloc[0]) if not filtered.empty else None
    excluded_labels: list[str] = []
    for other_key in distinct_keys:
        if other_key == selected_key:
            continue
        other_mask = canonical_keys == other_key
        other_display = str(labels[other_mask].iloc[0] or other_key)
        if other_display not in excluded_labels:
            excluded_labels.append(other_display)
    excluded = sorted(excluded_labels)
    resolved_code = _resolve_code_from_subset(
        filtered,
        selected_label,
        explicit_code=explicit_code,
        default_code=default_code,
    )
    return filtered, resolved_code, selected_label or default_name, excluded


def filter_frame_to_report_currency(
    df: pd.DataFrame,
    *,
    currency_code: str,
    currency_name: str | None = None,
) -> pd.DataFrame:
    """Strictly filter a price DataFrame to rows matching the authoritative report currency."""
    if df.empty:
        return df
    target_code = (currency_code or "").strip().upper()
    target_name_cf = (currency_name or "").strip().casefold()
    codes = (
        df["Currency Code"].fillna("").astype(str).str.strip()
        if "Currency Code" in df.columns
        else pd.Series("", index=df.index, dtype=str)
    )
    labels = (
        df["Currency"].fillna("").astype(str).str.strip()
        if "Currency" in df.columns
        else pd.Series("", index=df.index, dtype=str)
    )
    has_code = codes != ""
    has_label = labels != ""
    code_match = has_code & (codes.str.upper() == target_code)
    label_match = (~has_code) & has_label & (
        (labels.str.upper() == target_code)
        | (bool(target_name_cf) & (labels.str.casefold() == target_name_cf))
    )
    both_blank = (~has_code) & (~has_label)
    return df.loc[code_match | label_match | both_blank].copy()


def _resolve_code_from_subset(
    df: pd.DataFrame,
    selected_label: str | None,
    *,
    explicit_code: str | None,
    default_code: str,
) -> str:
    if not df.empty and "Currency Code" in df.columns:
        row_codes = [
            str(v).strip().upper()
            for v in df["Currency Code"].dropna().astype(str)
            if str(v).strip()
        ]
        if row_codes:
            return str(pd.Series(row_codes).value_counts().idxmax())
    if selected_label and len(selected_label.strip()) == 3:
        return selected_label.strip().upper()
    if explicit_code:
        return explicit_code
    return default_code


def _price_row_dedup_key(row: MonthlyPriceRowDTO) -> tuple[Any, ...]:
    return (
        row.country_iso3.upper(),
        int(row.commodity_id),
        int(row.market_id),
        row.price_type_id,
        row.price_type_name or "",
        row.commodity_unit_id,
        row.commodity_unit_name or "",
        row.currency_id,
        row.currency_code or "",
        row.price_date.isoformat(),
    )


def merge_monthly_rows_cache_first(
    cached: Sequence[MonthlyPriceRowDTO],
    backfilled: Sequence[MonthlyPriceRowDTO],
) -> list[MonthlyPriceRowDTO]:
    merged: list[MonthlyPriceRowDTO] = []
    seen: set[tuple[Any, ...]] = set()
    for row in [*cached, *backfilled]:
        key = _price_row_dedup_key(row)
        if key in seen:
            continue
        seen.add(key)
        merged.append(row)
    return merged


def _unit_key(unit: Any) -> str:
    text = re.sub(r"\s+", " ", str(unit or "").strip().lower())
    if text in _KG_UNITS:
        return "kg"
    if text in _LITRE_UNITS:
        return "l"
    if text in _HEAD_UNITS:
        return "head"
    if text in _PIECE_UNITS:
        return "piece"
    if text in {"day", "days"}:
        return "day"
    return text


def fuel_transport_kind(name: Any) -> str | None:
    text = str(name or "").strip().lower()
    if not text.startswith("fuel ("):
        return None
    if "diesel" in text:
        return "diesel"
    if "petrol" in text or "gasoline" in text or "super petrol" in text or "benzine" in text:
        return "petrol_gasoline"
    return None


def animal_product_group(name: Any, unit: Any = None) -> str | None:
    text = str(name or "").strip().lower()
    ukey = _unit_key(unit)
    if not text:
        return None
    if text.startswith("livestock (") and ukey in {"head", ""}:
        return "live_animal"
    if text.startswith("meat (") and ukey in {"kg", ""}:
        return "meat"
    if text.startswith("poultry") and ukey in {"kg", ""}:
        return "meat"
    if (text == "milk" or text.startswith("milk (")) and ukey in {"l", "kg", ""}:
        return "milk"
    if re.match(r"^eggs?(\s*\(|$)", text) and ukey in {"piece", ""}:
        return "eggs"
    return None


def labour_wage_kind(name: Any, unit: Any = None) -> str | None:
    text = str(name or "").strip().lower()
    ukey = _unit_key(unit)
    if not text.startswith("wage (") or ukey not in {"day", ""}:
        return None
    # MB-4.5: exclude outdated statutory / minimum / monthly / garment salary series.
    if any(
        bad in text
        for bad in ("minimum", "statutory", "monthly", "salary", "garment", "formal sector")
    ):
        return None
    if "non-qualified" in text or "non qualified" in text or "casual" in text or "unskilled" in text:
        return "casual_unskilled"
    if "qualified" in text or "skilled" in text:
        return "skilled_qualified"
    return "other_wage"


def _catalog_commodity_entries(catalog: CountryCatalogDTO) -> list[dict[str, Any]]:
    priced_ids = set(catalog.priced_commodity_ids)
    price_units = catalog.price_row_units
    entries: list[dict[str, Any]] = []
    for item in sorted(
        catalog.commodities,
        key=lambda c: (c.commodity_name.lower(), c.commodity_id),
    ):
        if item.commodity_id not in priced_ids:
            continue
        name = item.commodity_name.strip()
        if not name:
            continue
        fallback = price_units.get(item.commodity_id)
        unit_id = item.commodity_unit_id or (fallback.unit_id if fallback else None)
        unit_name = (
            item.commodity_unit_name or (fallback.unit_name if fallback else None) or ""
        )
        entries.append(
            {
                "id": int(item.commodity_id),
                "name": name,
                "category": item.category_name or infer_commodity_category(name),
                "unit_id": unit_id,
                "unit": unit_name,
                "priced": True,
            }
        )
    return entries


def assess_fx_usability(
    *,
    official_series: pd.Series | None,
    unofficial_series: pd.Series | None,
    national_price_frame: pd.DataFrame | None,
) -> dict[str, Any]:
    """Deterministic DataBridges FX usability heuristic (official vs unofficial)."""
    usability: dict[str, Any] = {
        "official_usable": None,
        "selected_series": None,
        "omitted_reason": None,
        "near_static": False,
        "price_scale_inconsistent": False,
        "official_range_ratio": None,
        "official_range_pct": None,
        "official_unique_rounded_values": None,
        "food_basket_usd": None,
        "commodity_median_usd": None,
        "commodity_usd_sample_size": 0,
    }
    official_present = official_series is not None and not official_series.dropna().empty
    unofficial_present = (
        unofficial_series is not None and not unofficial_series.dropna().empty
    )
    if not official_present:
        usability["official_usable"] = False if unofficial_present else None
        usability["selected_series"] = "unofficial" if unofficial_present else None
        return usability

    values = pd.to_numeric(official_series, errors="coerce").dropna()
    med = float(values.median())
    rng = float(values.max() - values.min())
    range_ratio = None if med == 0 else abs(rng / med)
    unique_rounded = int(values.round(6).nunique())
    near_static = unique_rounded <= 1 or (
        range_ratio is not None and range_ratio <= _FX_NEAR_STATIC_MAX_RANGE_RATIO
    )
    usability.update(
        {
            "near_static": bool(near_static),
            "official_range_ratio": (
                None if range_ratio is None else round(float(range_ratio), 8)
            ),
            "official_range_pct": (
                None if range_ratio is None else round(float(range_ratio * 100.0), 4)
            ),
            "official_unique_rounded_values": unique_rounded,
        }
    )

    rate = float(values.iloc[-1])
    if (
        national_price_frame is not None
        and not national_price_frame.empty
        and rate > 0
        and not pd.isna(rate)
    ):
        frame = national_price_frame.copy()
        frame.index = pd.to_datetime(frame.index, errors="coerce")
        frame = frame[frame.index.notna()].sort_index()
        if not frame.empty:
            current = frame.iloc[-1]
            fb_val = pd.to_numeric(
                pd.Series([current.get("FoodBasket")]), errors="coerce"
            ).iloc[0]
            if pd.notna(fb_val) and float(fb_val) > 0:
                usability["food_basket_usd"] = round(float(fb_val) / rate, 4)

            comm_usd: list[float] = []
            for col in frame.columns:
                if col in {"FoodBasket", "ExchangeRate", "ExchangeRateUnofficial"}:
                    continue
                val = pd.to_numeric(pd.Series([current.get(col)]), errors="coerce").iloc[0]
                if pd.notna(val) and float(val) > 0:
                    comm_usd.append(float(val) / rate)
            usability["commodity_usd_sample_size"] = len(comm_usd)
            if comm_usd:
                usability["commodity_median_usd"] = round(
                    float(pd.Series(comm_usd).median()), 4
                )

            basket_flag = (
                usability["food_basket_usd"] is not None
                and float(usability["food_basket_usd"]) > _FX_FOOD_BASKET_USD_MAX
            )
            comm_flag = (
                usability["commodity_usd_sample_size"] >= _FX_MIN_COMMODITY_USD_SAMPLE
                and usability["commodity_median_usd"] is not None
                and float(usability["commodity_median_usd"]) > _FX_COMMODITY_MEDIAN_USD_MAX
            )
            usability["price_scale_inconsistent"] = bool(basket_flag or comm_flag)

    official_usable = not (
        bool(usability["near_static"]) and bool(usability["price_scale_inconsistent"])
    )
    usability["official_usable"] = official_usable
    # MB-4.2 (WFP Exchange Rate Monitoring Guidance 2019): prioritize active
    # parallel / unofficial market rates over official pegs whenever both exist.
    if unofficial_present:
        usability["selected_series"] = "unofficial"
        if not official_usable:
            usability["omitted_reason"] = (
                "near-static official rate inconsistent with local price scale"
            )
    elif official_usable:
        usability["selected_series"] = "official"
    else:
        usability["selected_series"] = None
        usability["omitted_reason"] = (
            "near-static official-only rate inconsistent with local price scale and no usable unofficial FX"
        )
    return usability


def monthly_fx_series_from_databridges(
    fx: ExchangeRateFetchDTO,
    *,
    currency_code: str,
    full_date_index: pd.DatetimeIndex,
    official: bool,
) -> tuple[pd.Series | None, list[str]]:
    code = currency_code.strip().upper()
    matching = [
        row
        for row in fx.rows
        if (not row.currency_code or row.currency_code.strip().upper() == code)
        and bool(row.is_official) is official
    ]
    if not matching:
        return None, [m.strftime("%Y-%m") for m in full_date_index]
    df = pd.DataFrame(
        [{"Date": pd.Timestamp(r.date), "Value": float(r.value)} for r in matching]
    )
    df = df[np.isfinite(df["Value"]) & (df["Value"] > 0.0)]
    if df.empty:
        return None, [m.strftime("%Y-%m") for m in full_date_index]
    df["Month"] = df["Date"].dt.to_period("M").dt.to_timestamp()
    monthly = df.groupby("Month")["Value"].mean().reindex(full_date_index)
    missing = [
        m.strftime("%Y-%m") for m in full_date_index if pd.isna(monthly.loc[m])
    ]
    # MB-4.2: relax completeness from strict 13/13 to target month + M-1
    # (YoY computed opportunistically when M-12 is present).
    target_month = pd.Timestamp(full_date_index[-1])
    prev_month = target_month - pd.DateOffset(months=1)
    if pd.isna(monthly.get(target_month, np.nan)) or pd.isna(monthly.get(prev_month, np.nan)):
        return None, missing
    return monthly.astype(float).round(6), missing


def monthly_fx_series_from_fallback(
    fallback_fx: HistoricalFxFetchDTO,
    *,
    full_date_index: pd.DatetimeIndex,
    report_end: date,
) -> tuple[pd.Series | None, date | None]:
    """Aggregate TradingEconomics closes into monthly means requiring target + M-1."""
    if not fallback_fx.available or not fallback_fx.rows:
        return None, None
    valid_rows = [
        {"Date": pd.Timestamp(r.date), "Close": float(r.close)}
        for r in fallback_fx.rows
        if r.date <= report_end and np.isfinite(float(r.close)) and float(r.close) > 0.0
    ]
    if not valid_rows:
        return None, None
    df_te = pd.DataFrame(valid_rows).sort_values("Date")
    latest_obs_date = pd.Timestamp(df_te["Date"].iloc[-1]).date()
    df_te["Month"] = df_te["Date"].dt.to_period("M").dt.to_timestamp()
    monthly = df_te.groupby("Month")["Close"].mean().reindex(full_date_index)
    target_month = pd.Timestamp(full_date_index[-1])
    prev_month = target_month - pd.DateOffset(months=1)
    if pd.isna(monthly.get(target_month, np.nan)) or pd.isna(monthly.get(prev_month, np.nan)):
        return None, latest_obs_date
    return monthly.astype(float).round(6), latest_obs_date


def _has_consecutive_monthly_pair(
    df: pd.DataFrame,
    *,
    group_col: str,
    full_date_index: pd.DatetimeIndex,
    target_ts: pd.Timestamp,
) -> bool:
    """MB-4.1: require consecutive monthly observations ending in target month or M-1."""
    if df.empty:
        return False
    min_allowed_latest = target_ts - pd.DateOffset(months=1)
    working = df.copy()
    working["Month"] = working["Price Date"].dt.to_period("M").dt.to_timestamp()
    monthly = working.groupby(["Month", group_col], dropna=True)["Price"].mean().reset_index()
    for grp_val in monthly[group_col].dropna().unique():
        series = (
            monthly[monthly[group_col] == grp_val]
            .set_index("Month")["Price"]
            .reindex(full_date_index)
        )
        valid = series[series.index <= target_ts].dropna()
        if valid.empty:
            continue
        latest = pd.Timestamp(valid.index[-1])
        if latest < min_allowed_latest:
            continue
        prev = latest - pd.DateOffset(months=1)
        if pd.notna(series.get(prev, np.nan)):
            return True
    return False


def validate_scope(
    deps: MarketBulletinRuntime,
    command: ValidateScopeCommand,
    *,
    budget_deadline: float | None = None,
    environ: Mapping[str, str] | None = None,
    current_month: date | None = None,
) -> ScopeValidationPreview:
    """Validate Market Bulletin scope, enforce Price Data Hard Gate, and persist frozen snapshot."""
    env = os.environ if environ is None else environ
    fingerprint = command_hash(command, action="validate-scope", target_id=None)
    validation_id = validated_scope_uuid(command.request_id)

    # Fast pre-check: if this request_id already committed, replay or raise 409 idempotency_conflict
    # via the repository command ledger without touching external market-data ports.
    existing = deps.repository.read("validated_scopes", validation_id)
    if existing is not None:
        outcome, replayed = deps.repository.command(
            "validate-scope:v1",
            command.request_id,
            fingerprint,
            record(command),
            lambda _tx: existing["preview"],
            artifact_scope=ArtifactScope(include_new=False),
        )
        preview = ScopeValidationPreview.model_validate(outcome)
        return preview.model_copy(update={"replayed": replayed})

    cap = current_month or current_month_start_utc()
    normalized_period, target_month_date = parse_and_validate_time_period(
        command.time_period,
        request_id=command.request_id,
        current_month=cap,
    )
    canonical_country, iso3, _cache_status, catalog = load_validated_country_catalog(
        deps,
        command.country,
        country_error_status=422,
    )
    language_info = resolve_report_language(canonical_country, command.language)
    resolved_language: ReportLanguage = language_info["language"]  # type: ignore[assignment]
    locale = language_info["locale"]
    language_source = language_info["language_source"]

    try:
        norm_include_secondary, norm_secondary_id = normalize_secondary_request(
            command,
            enabled=market_monitor_second_basket_enabled(env),
        )
    except SecondBasketFeatureDisabled as exc:
        raise ContractError(
            exc.status_code,
            ApiError(
                code=exc.code,
                message=str(exc),
                request_id=command.request_id,
            ),
        ) from exc

    primary_basket, secondary_basket, secondary_included = resolve_locked_baskets(
        deps,
        canonical_country,
        iso3,
        primary_basket_version_id=command.effective_primary_basket_version_id,
        include_secondary_basket=norm_include_secondary,
        secondary_basket_version_id=norm_secondary_id,
        require_primary=True,
    )
    assert primary_basket is not None

    available_regions = list(catalog.admin1_names) or sorted(
        {str(m.admin1_name) for m in catalog.markets if m.admin1_name}
    )
    try:
        normalized_regions = canonicalize_run_regions(
            command.admin1_list, available_regions
        )
        primary_spec = BasketCalculationSpec.from_snapshot(
            primary_basket.model_dump(mode="json")
        )
        primary_spec_regions = resolve_spec_regions(
            primary_spec,
            run_regions=normalized_regions,
            available_regions=available_regions,
        )
        basket_specs = [primary_spec]
        secondary_spec: BasketCalculationSpec | None = None
        secondary_spec_regions: list[str] = []
        if secondary_included and secondary_basket is not None:
            secondary_spec = BasketCalculationSpec.from_snapshot(
                secondary_basket.model_dump(mode="json")
            )
            secondary_spec_regions = resolve_spec_regions(
                secondary_spec,
                run_regions=normalized_regions,
                available_regions=available_regions,
            )
            basket_specs.append(secondary_spec)
    except BasketScopeValidationError as exc:
        raise ContractError(
            422,
            ApiError(
                code="invalid_region_scope",
                message=str(exc),
                request_id=command.request_id,
            ),
        ) from exc

    catalog_commodities = _catalog_commodity_entries(catalog)
    catalog_by_id = {int(c["id"]): c for c in catalog_commodities}
    catalog_by_name = {str(c["name"]).casefold(): c for c in catalog_commodities}

    basket_commodity_ids: list[int] = []
    name_by_id: dict[int, str] = {
        int(c["id"]): str(c["name"]) for c in catalog_commodities
    }
    for spec in basket_specs:
        for item in spec.items:
            name_by_id.setdefault(item.commodity_id, item.commodity_name)
            if item.commodity_id not in basket_commodity_ids:
                basket_commodity_ids.append(item.commodity_id)
    locked_id_set = set(basket_commodity_ids)

    issues: list[Issue] = []
    warning_texts: list[str] = []

    additional_ids: list[int] = []
    for raw_cid in command.additional_commodity_ids:
        cid = int(raw_cid)
        if cid in locked_id_set or cid in additional_ids:
            continue
        if cid not in catalog_by_id:
            msg = f"Requested additional commodity ID {cid} is not priced in PriceCache for {canonical_country}."
            issues.append(Issue(code="unavailable_additional_commodity", message=msg, field="additional_commodity_ids"))
            warning_texts.append(msg)
            continue
        additional_ids.append(cid)

    for raw_name in command.commodity_list:
        cleaned_name = str(raw_name or "").strip()
        if not cleaned_name:
            continue
        matched = catalog_by_name.get(cleaned_name.casefold())
        if matched is None and cleaned_name.isdigit():
            matched = catalog_by_id.get(int(cleaned_name))
        if matched is None:
            msg = f"Requested commodity {cleaned_name!r} is not priced in PriceCache for {canonical_country}."
            issues.append(Issue(code="unavailable_additional_commodity", message=msg, field="commodity_list"))
            warning_texts.append(msg)
            continue
        cid = int(matched["id"])
        if cid not in locked_id_set and cid not in additional_ids:
            additional_ids.append(cid)

    resolved_commodity_ids = [*basket_commodity_ids, *additional_ids]
    resolved_commodity_names = [
        name_by_id[cid] for cid in resolved_commodity_ids if cid in name_by_id
    ]

    target_ts = pd.Timestamp(target_month_date)
    report_start_ts = target_ts - pd.DateOffset(months=REPORT_LOOKBACK_MONTHS - 1)
    report_end_ts = target_ts + pd.DateOffset(months=1) - pd.DateOffset(days=1)
    history_start_ts = target_ts - pd.DateOffset(months=CHART_HISTORY_MONTHS - 1)
    full_date_index = pd.date_range(start=report_start_ts, end=target_ts, freq="MS")
    window_months = [m.strftime("%Y-%m") for m in full_date_index]

    cache_version_id = (
        catalog.availability_cache_version_id or catalog.cache_version_id
    )
    cached_report_rows = [
        MonthlyPriceRowDTO.model_validate(r)
        for r in deps.price_data.query_monthly_prices(
            iso3,
            start_date=report_start_ts.date(),
            end_date=report_end_ts.date(),
            commodity_ids=resolved_commodity_ids,
        )
    ]
    unit_conversions, unit_names_by_id = extract_catalog_unit_maps(catalog)
    scope_limitations: list[str] = []
    df = price_rows_to_report_frame(
        cached_report_rows,
        canonical_country=canonical_country,
        iso3=iso3,
        name_by_id=name_by_id,
        price_type_mode="retail_only",
    )
    df, resolved_currency_code, resolved_currency_name, excluded_currencies = (
        select_single_report_currency(
            df,
            requested_code=command.currency_code,
            canonical_country=canonical_country,
            catalog_currency_code=catalog.currency_code,
            catalog_currency_name=catalog.currency_name,
        )
    )
    all_excluded_currencies: list[str] = list(excluded_currencies)
    if excluded_currencies:
        msg = t(
            resolved_language,
            "limitation.multiple_currencies_excluded",
            country=canonical_country,
            currency=resolved_currency_code,
            excluded=", ".join(excluded_currencies),
        )
        issues.append(Issue(code="multiple_currencies_excluded", message=msg, field="currency_code"))
        warning_texts.append(msg)
        scope_limitations.append(msg)

    requirements, commodity_specs = _build_price_requirements(
        resolved_commodity_ids=resolved_commodity_ids,
        basket_commodity_ids=locked_id_set,
        name_by_id=name_by_id,
        window_months=window_months,
        reference_month=normalized_period,
    )
    statuses = _detect_price_gaps(
        df,
        commodity_specs=commodity_specs,
        window_months=window_months,
        reference_month=normalized_period,
    )
    gap_report = ReportPriceGapReport(
        country=canonical_country,
        iso3=iso3,
        time_period=normalized_period,
        reference_month=normalized_period,
        window_start=window_months[0],
        window_end=window_months[-1],
        requirements=requirements,
        commodity_statuses=statuses,
        warnings=list(warning_texts),
    )

    gapped_ids = [
        st.commodity_id
        for st in statuses
        if st.missing_reference_month or st.missing_soft_months
    ]
    gapped_ids = list(
        dict.fromkeys(
            [
                *gapped_ids,
                *missing_required_commodity_ids(
                    df,
                    basket_specs,
                    months=list(full_date_index),
                    run_regions=normalized_regions,
                    available_regions=available_regions,
                    unit_conversions=unit_conversions,
                    unit_names_by_id=unit_names_by_id,
                ),
            ]
        )
    )

    merged_report_rows = list(cached_report_rows)
    backfill_outcomes: dict[int, dict[str, Any]] = {}
    backfill_budget_exhausted = False
    if gapped_ids:
        backfill = TargetedBackfillDTO.model_validate(
            deps.price_data.fetch_targeted_backfill(
                iso3,
                commodity_ids=gapped_ids,
                start_date=report_start_ts.date(),
                end_date=report_end_ts.date(),
                cache_version_id=cache_version_id,
                budget_deadline=budget_deadline,
            )
        )
        backfill_budget_exhausted = backfill.budget_exhausted
        backfill_outcomes = {
            int(cid): outcome.model_dump(mode="json")
            for cid, outcome in backfill.commodity_outcomes.items()
        }
        if backfill.excluded_non_real_rows:
            warning_texts.append(
                f"Targeted DataBridges backfill excluded {backfill.excluded_non_real_rows} non-real monthly price row(s)."
            )
        if backfill.excluded_future_rows:
            warning_texts.append(
                f"Targeted DataBridges backfill excluded {backfill.excluded_future_rows} future-dated monthly price row(s)."
            )
        if backfill.deduplicated_rows:
            warning_texts.append(
                f"Targeted DataBridges backfill deduplicated {backfill.deduplicated_rows} duplicate monthly price row(s)."
            )
        merged_report_rows = merge_monthly_rows_cache_first(
            cached_report_rows, backfill.rows
        )
        df = price_rows_to_report_frame(
            merged_report_rows,
            canonical_country=canonical_country,
            iso3=iso3,
            name_by_id=name_by_id,
            price_type_mode="retail_only",
        )
        df, resolved_currency_code, resolved_currency_name, post_excluded = (
            select_single_report_currency(
                df,
                requested_code=command.currency_code,
                canonical_country=canonical_country,
                catalog_currency_code=catalog.currency_code,
                catalog_currency_name=catalog.currency_name,
            )
        )
        for cur in post_excluded:
            if cur not in all_excluded_currencies:
                all_excluded_currencies.append(cur)
        if post_excluded:
            msg = t(
                resolved_language,
                "limitation.multiple_currencies_excluded",
                country=canonical_country,
                currency=resolved_currency_code,
                excluded=", ".join(sorted(all_excluded_currencies)),
            )
            issues.append(Issue(code="multiple_currencies_excluded", message=msg, field="currency_code"))
            warning_texts.append(msg)
            scope_limitations.append(msg)
        excluded_currencies = sorted(all_excluded_currencies)
        statuses = _detect_price_gaps(
            df,
            commodity_specs=commodity_specs,
            window_months=window_months,
            reference_month=normalized_period,
            backfill_info=backfill_outcomes,
        )
        gap_report.commodity_statuses = statuses
        gap_report.backfill_attempted = True
        gap_report.backfill_rows_fetched = sum(
            int(info.get("fetched_rows") or 0) for info in backfill_outcomes.values()
        )

    _classify_gap_sources(gap_report, df, backfill_info=backfill_outcomes)
    basket_calc = calculate_basket_series(
        df,
        basket_specs,
        full_date_index=full_date_index,
        run_regions=normalized_regions,
        available_regions=available_regions,
        unit_conversions=unit_conversions,
        unit_names_by_id=unit_names_by_id,
    )
    coverage_gaps = target_coverage_gaps(
        basket_specs, basket_calc, target_date=target_ts
    )
    gap_report.basket_coverage_gaps = coverage_gaps
    hard_missing = gap_report.hard_missing_statuses()
    if coverage_gaps or hard_missing:
        has_source_error = (
            backfill_budget_exhausted
            or any(info.get("error") for info in backfill_outcomes.values())
            or any(st.source_status == "source_error" for st in gap_report.commodity_statuses)
        )
        if has_source_error:
            gate_exc: BasketReferenceMonthMissing | ReportPriceBackfillUnavailable = (
                ReportPriceBackfillUnavailable(gap_report)
            )
            err = ContractError(
                503,
                ApiError(
                    code="price_backfill_unavailable",
                    message=str(gate_exc),
                    request_id=command.request_id,
                    details={"price_gap_report": gap_report.to_dict()},
                ),
                details=gate_exc.to_dict(),
            )
            raise err from gate_exc
        gate_exc = BasketReferenceMonthMissing(gap_report)
        err = ContractError(
            409,
            ApiError(
                code="basket_reference_month_missing",
                message=str(gate_exc),
                request_id=command.request_id,
                details={"price_gap_report": gap_report.to_dict()},
            ),
            details=gate_exc.to_dict(),
        )
        raise err from gate_exc

    warning_texts.extend(basket_calc.warnings)
    for soft_msg in gap_report.warning_messages():
        if soft_msg not in warning_texts:
            warning_texts.append(soft_msg)
            issues.append(Issue(code="trailing_window_price_gap", message=soft_msg))

    # Build national frame with FoodBasket alias for FX usability price-scale diagnostics
    preferred_units: dict[int, tuple[int | None, str]] = {}
    for spec in basket_specs:
        for item in spec.items:
            if item.unit_id is not None or item.unit_name:
                preferred_units.setdefault(item.commodity_id, (item.unit_id, item.unit_name))
    unit_clean_df = normalize_frame_commodity_units(
        df,
        preferred_unit_by_id=preferred_units,
        unit_conversions=unit_conversions,
        unit_names_by_id=unit_names_by_id,
    )
    national_pivot = (
        unit_clean_df.assign(Month=unit_clean_df["Price Date"].dt.to_period("M").dt.to_timestamp())
        .pivot_table(index="Month", columns="Commodity", values="Price", aggfunc="mean")
        .reindex(full_date_index)
        .round(2)
        if not unit_clean_df.empty
        else pd.DataFrame(index=full_date_index)
    )
    national_pivot, _ = apply_primary_food_basket_aliases(
        national_pivot,
        pd.DataFrame(columns=["Date", "Region", "FoodBasket"]),
        basket_calc,
    )

    # Fetch 73-month chart/5-year historical rows for resolved report commodities
    raw_history_rows = [
        MonthlyPriceRowDTO.model_validate(r)
        for r in deps.price_data.query_monthly_prices(
            iso3,
            start_date=history_start_ts.date(),
            end_date=report_end_ts.date(),
            commodity_ids=resolved_commodity_ids,
        )
    ]
    merged_history_rows = merge_monthly_rows_cache_first(
        merged_report_rows, raw_history_rows
    )

    # Evaluate requested optional modules (`eligible` vs `not_applicable` vs `disabled`)
    requested_set = set(command.enabled_modules)
    requested_modules = tuple(
        mod for mod in CANONICAL_MODULE_ORDER if mod in requested_set
    )
    (
        module_evaluations,
        module_report_rows,
        module_history_rows,
        databridges_fx,
        fallback_fx,
        limitations,
    ) = _evaluate_optional_modules(
        deps,
        canonical_country=canonical_country,
        iso3=iso3,
        language=resolved_language,
        currency_code=resolved_currency_code,
        currency_name=resolved_currency_name,
        catalog_commodities=catalog_commodities,
        requested_set=requested_set,
        full_date_index=full_date_index,
        target_ts=target_ts,
        report_start=report_start_ts.date(),
        report_end=report_end_ts.date(),
        history_start=history_start_ts.date(),
        national_price_frame=national_pivot,
        budget_deadline=budget_deadline,
        environ=env,
    )
    eligible_modules: tuple[OptionalModuleId, ...] = tuple(
        ev.module_id for ev in module_evaluations if ev.status == "eligible"
    )
    for lim in limitations:
        issues.append(
            Issue(code="optional_module_not_applicable", message=lim, severity="info")
        )

    scope_spec = CanonicalScopeSpec(
        country=canonical_country,
        iso3=iso3,
        time_period=normalized_period,
        language=resolved_language,
        locale=locale,
        language_source=language_source,
        currency_code=resolved_currency_code,
        currency_name=resolved_currency_name,
        cache_version_id=cache_version_id,
        primary_basket_version_id=primary_basket.basket_version_id,
        secondary_basket_included=bool(
            secondary_included and secondary_basket is not None
        ),
        secondary_basket_version_id=(
            secondary_basket.basket_version_id
            if secondary_included and secondary_basket is not None
            else None
        ),
        admin1_regions=tuple(normalized_regions),
        available_regions=tuple(available_regions),
        basket_commodity_ids=tuple(basket_commodity_ids),
        additional_commodity_ids=tuple(additional_ids),
        resolved_commodity_ids=tuple(resolved_commodity_ids),
        resolved_commodity_names=tuple(resolved_commodity_names),
        requested_modules=requested_modules,
        eligible_modules=eligible_modules,
    )
    scope_bytes = canonical_json_bytes(scope_spec.model_dump(mode="json"))
    scope_sha256 = hashlib.sha256(scope_bytes).hexdigest()

    primary_applicable = (
        normalized_regions
        if primary_spec.scope_type == "national"
        else primary_spec_regions
    )
    primary_preview = LockedBasketPreview(
        role="primary",
        basket_version_id=primary_basket.basket_version_id,
        version_number=primary_basket.version_number,
        basket_name=primary_basket.basket_name,
        short_description=primary_basket.short_description,
        scope_type=primary_basket.scope_type,
        configured_regions=primary_basket.regions,
        applicable_regions=tuple(primary_applicable),
        component_commodity_ids=tuple(i.commodity_id for i in primary_spec.items),
        component_names=tuple(i.commodity_name for i in primary_spec.items),
    )
    secondary_preview: LockedBasketPreview | None = None
    if secondary_included and secondary_basket is not None and secondary_spec is not None:
        sec_applicable = (
            normalized_regions
            if secondary_spec.scope_type == "national"
            else secondary_spec_regions
        )
        secondary_preview = LockedBasketPreview(
            role="secondary",
            basket_version_id=secondary_basket.basket_version_id,
            version_number=secondary_basket.version_number,
            basket_name=secondary_basket.basket_name,
            short_description=secondary_basket.short_description,
            scope_type=secondary_basket.scope_type,
            configured_regions=secondary_basket.regions,
            applicable_regions=tuple(sec_applicable),
            component_commodity_ids=tuple(i.commodity_id for i in secondary_spec.items),
            component_names=tuple(i.commodity_name for i in secondary_spec.items),
        )

    deduped_warnings = tuple(_dedupe_preserve_order(warning_texts))
    deduped_limitations = tuple(_dedupe_preserve_order([*scope_limitations, *limitations]))
    deduped_issues = _dedupe_issues(issues)

    preview = ScopeValidationPreview(
        validation_id=validation_id,
        valid=True,
        replayed=False,
        scope_sha256=scope_sha256,
        country=canonical_country,
        iso3=iso3,
        time_period=normalized_period,
        requested_language=command.language,
        resolved_language=resolved_language,
        locale=locale,
        language_source=language_source,
        currency_code=resolved_currency_code,
        currency_name=resolved_currency_name,
        cache_version_id=cache_version_id,
        primary_basket=primary_preview,
        secondary_basket_included=bool(secondary_preview is not None),
        secondary_basket=secondary_preview,
        admin1_regions=tuple(normalized_regions),
        basket_commodity_ids=tuple(basket_commodity_ids),
        additional_commodity_ids=tuple(additional_ids),
        resolved_commodity_names=tuple(resolved_commodity_names),
        requested_modules=requested_modules,
        eligible_modules=eligible_modules,
        module_evaluations=tuple(module_evaluations),
        price_gap_summary=PriceGapSummary(
            reference_month=normalized_period,
            window_start=window_months[0],
            window_end=window_months[-1],
            backfill_attempted=gap_report.backfill_attempted,
            backfill_rows_fetched=gap_report.backfill_rows_fetched,
            soft_gap_commodities=tuple(
                st.commodity_name for st in gap_report.soft_gap_statuses()
            ),
        ),
        warnings=deduped_issues,
        limitations=deduped_limitations,
    )

    dataset = FrozenMarketDataset(
        scope=scope_spec,
        scope_sha256=scope_sha256,
        primary_basket=primary_basket,
        secondary_basket=secondary_basket if secondary_preview is not None else None,
        commodity_catalog=tuple(catalog_commodities),
        unit_conversions=unit_conversions,
        unit_names_by_id=unit_names_by_id,
        report_window_start=report_start_ts.date(),
        report_window_end=report_end_ts.date(),
        history_window_start=history_start_ts.date(),
        history_window_end=report_end_ts.date(),
        report_price_rows=tuple(merged_report_rows),
        history_price_rows=tuple(merged_history_rows),
        module_report_price_rows=tuple(module_report_rows),
        module_history_price_rows=tuple(module_history_rows),
        databridges_fx=databridges_fx,
        fallback_fx=fallback_fx,
        module_evaluations=tuple(module_evaluations),
        excluded_currencies=tuple(excluded_currencies),
        price_gap_report=gap_report.to_dict(),
        warnings=deduped_warnings,
        limitations=deduped_limitations,
    )
    dataset_bytes = canonical_json_bytes(dataset.model_dump(mode="json"))

    scope_ref = deps.artifacts.put_immutable(scope_bytes, "application/json")
    dataset_ref = deps.artifacts.put_immutable(dataset_bytes, "application/json")

    def _accept(tx: Any) -> dict[str, Any]:
        stored = ValidatedScopeRecord(
            validation_id=validation_id,
            scope_sha256=scope_sha256,
            preview=preview,
            scope_artifact=scope_ref,
            dataset_artifact=dataset_ref,
            created_at=_now_utc(),
        )
        tx.put(
            "validated_scopes",
            validation_id,
            record(stored),
            immutable=True,
        )
        return record(preview)

    outcome, replayed = deps.repository.command(
        "validate-scope:v1",
        command.request_id,
        fingerprint,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(),
    )
    result = ScopeValidationPreview.model_validate(outcome)
    return result.model_copy(update={"replayed": replayed})


def _evaluate_optional_modules(
    deps: MarketBulletinRuntime,
    *,
    canonical_country: str,
    iso3: str,
    language: ReportLanguage,
    currency_code: str,
    currency_name: str | None = None,
    catalog_commodities: Sequence[Mapping[str, Any]],
    requested_set: set[OptionalModuleId],
    full_date_index: pd.DatetimeIndex,
    target_ts: pd.Timestamp,
    report_start: date,
    report_end: date,
    history_start: date,
    national_price_frame: pd.DataFrame,
    budget_deadline: float | None,
    environ: Mapping[str, str],
) -> tuple[
    list[ModuleEligibilityPreview],
    list[MonthlyPriceRowDTO],
    list[MonthlyPriceRowDTO],
    ExchangeRateFetchDTO | None,
    HistoricalFxFetchDTO | None,
    list[str],
]:
    evaluations: list[ModuleEligibilityPreview] = []
    limitations: list[str] = []
    databridges_fx: ExchangeRateFetchDTO | None = None
    fallback_fx: HistoricalFxFetchDTO | None = None

    # 1. Exchange Rate module
    if "exchange_rate" not in requested_set:
        evaluations.append(
            ModuleEligibilityPreview(
                module_id="exchange_rate",
                requested=False,
                status="disabled",
            )
        )
    elif not _module_env_enabled(environ, "MARKET_MONITOR_FX_ENABLED"):
        lim = t(
            language,
            "limitation.module_disabled",
            module_title=t(language, "module.exchange_rate"),
        )
        limitations.append(lim)
        evaluations.append(
            ModuleEligibilityPreview(
                module_id="exchange_rate",
                requested=True,
                status="not_applicable",
                reason_code="feature_disabled",
                limitation=lim,
            )
        )
    elif not currency_code or currency_code.upper() == "USD":
        lim = t(language, "warning.skip_exchange_usd")
        limitations.append(lim)
        evaluations.append(
            ModuleEligibilityPreview(
                module_id="exchange_rate",
                requested=True,
                status="not_applicable",
                reason_code="currency_is_usd",
                limitation=lim,
            )
        )
    else:
        databridges_fx = ExchangeRateFetchDTO.model_validate(
            deps.price_data.fetch_exchange_rates(
                iso3,
                currency_code=currency_code,
                start_date=report_start,
                end_date=report_end,
                budget_deadline=budget_deadline,
            )
        )
        selected_fx_source: str | None = None
        if not databridges_fx.permission_denied and databridges_fx.rows:
            off_series, _ = monthly_fx_series_from_databridges(
                databridges_fx,
                currency_code=currency_code,
                full_date_index=full_date_index,
                official=True,
            )
            unoff_series, _ = monthly_fx_series_from_databridges(
                databridges_fx,
                currency_code=currency_code,
                full_date_index=full_date_index,
                official=False,
            )
            usability = assess_fx_usability(
                official_series=off_series,
                unofficial_series=unoff_series,
                national_price_frame=national_price_frame,
            )
            if usability.get("selected_series") in {"official", "unofficial"}:
                selected_fx_source = f"DataBridges ({usability['selected_series']})"

        if selected_fx_source is None and deps.fx_fallback is not None:
            te_start = (pd.Timestamp(report_end) - pd.Timedelta(days=400)).date()
            fallback_fx = HistoricalFxFetchDTO.model_validate(
                deps.fx_fallback.fetch_historical_fx(
                    currency_code,
                    te_start,
                    report_end,
                    budget_deadline=budget_deadline,
                )
            )
            te_monthly, _ = monthly_fx_series_from_fallback(
                fallback_fx,
                full_date_index=full_date_index,
                report_end=report_end,
            )
            if te_monthly is not None:
                te_usability = assess_fx_usability(
                    official_series=te_monthly,
                    unofficial_series=None,
                    national_price_frame=national_price_frame,
                )
                if te_usability.get("selected_series") == "official":
                    selected_fx_source = "TradingEconomics fallback"

        if selected_fx_source is not None:
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id="exchange_rate",
                    requested=True,
                    status="eligible",
                    source=selected_fx_source,
                )
            )
        else:
            err_detail = (
                (fallback_fx.error if fallback_fx and fallback_fx.error else None)
                or (databridges_fx.error if databridges_fx and databridges_fx.error else None)
                or f"no usable exchange-rate series available for {currency_code}"
            )
            lim = t(language, "warning.skip_exchange_source", error=err_detail)
            limitations.append(lim)
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id="exchange_rate",
                    requested=True,
                    status="not_applicable",
                    reason_code="no_usable_fx_series",
                    limitation=lim,
                )
            )

    # 2. Price-cached optional modules (`fuel_energy`, `livestock_animal_products`, `labour_market`)
    fuel_candidates = {
        int(c["id"]): fuel_transport_kind(c["name"])
        for c in catalog_commodities
        if fuel_transport_kind(c["name"]) is not None
    }
    animal_candidates = {
        int(c["id"]): animal_product_group(c["name"], c.get("unit"))
        for c in catalog_commodities
        if animal_product_group(c["name"], c.get("unit")) is not None
    }
    labour_candidates = {
        int(c["id"]): labour_wage_kind(c["name"], c.get("unit"))
        for c in catalog_commodities
        if labour_wage_kind(c["name"], c.get("unit")) is not None
    }

    candidate_ids_to_query: set[int] = set()
    if "fuel_energy" in requested_set and _module_env_enabled(environ, "MARKET_MONITOR_FUEL_ENABLED"):
        candidate_ids_to_query.update(fuel_candidates.keys())
    if "livestock_animal_products" in requested_set and _module_env_enabled(environ, "MARKET_MONITOR_LIVESTOCK_ENABLED"):
        candidate_ids_to_query.update(animal_candidates.keys())
    if "labour_market" in requested_set and _module_env_enabled(environ, "MARKET_MONITOR_LABOUR_ENABLED"):
        candidate_ids_to_query.update(labour_candidates.keys())

    name_by_id = {int(c["id"]): str(c["name"]) for c in catalog_commodities}
    module_report_rows: list[MonthlyPriceRowDTO] = []
    module_history_rows: list[MonthlyPriceRowDTO] = []
    if candidate_ids_to_query:
        sorted_mod_ids = sorted(candidate_ids_to_query)
        module_report_rows = [
            MonthlyPriceRowDTO.model_validate(r)
            for r in deps.price_data.query_monthly_prices(
                iso3,
                start_date=report_start,
                end_date=report_end,
                commodity_ids=sorted_mod_ids,
            )
        ]
        module_history_rows = [
            MonthlyPriceRowDTO.model_validate(r)
            for r in deps.price_data.query_monthly_prices(
                iso3,
                start_date=history_start,
                end_date=report_end,
                commodity_ids=sorted_mod_ids,
            )
        ]

    mod_df_retail = filter_frame_to_report_currency(
        price_rows_to_report_frame(
            module_report_rows,
            canonical_country=canonical_country,
            iso3=iso3,
            name_by_id=name_by_id,
            price_type_mode="retail_only",
        ),
        currency_code=currency_code,
        currency_name=currency_name,
    )
    mod_df_labour = filter_frame_to_report_currency(
        price_rows_to_report_frame(
            module_report_rows,
            canonical_country=canonical_country,
            iso3=iso3,
            name_by_id=name_by_id,
            price_type_mode="retail_or_blank",
        ),
        currency_code=currency_code,
        currency_name=currency_name,
    )

    for module_id, env_key, candidates_map, warning_key in (
        ("fuel_energy", "MARKET_MONITOR_FUEL_ENABLED", fuel_candidates, "warning.skip_fuel_missing"),
        (
            "livestock_animal_products",
            "MARKET_MONITOR_LIVESTOCK_ENABLED",
            animal_candidates,
            "warning.skip_livestock_missing",
        ),
        (
            "labour_market",
            "MARKET_MONITOR_LABOUR_ENABLED",
            labour_candidates,
            "warning.skip_labour_missing",
        ),
    ):
        typed_mod: OptionalModuleId = module_id  # type: ignore[assignment]
        mod_df = mod_df_labour if typed_mod == "labour_market" else mod_df_retail
        if typed_mod not in requested_set:
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id=typed_mod,
                    requested=False,
                    status="disabled",
                )
            )
            continue
        if not _module_env_enabled(environ, env_key):
            lim = t(
                language,
                "limitation.module_disabled",
                module_title=t(language, f"module.{typed_mod}"),
            )
            limitations.append(lim)
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id=typed_mod,
                    requested=True,
                    status="not_applicable",
                    reason_code="feature_disabled",
                    limitation=lim,
                )
            )
            continue
        if not candidates_map or mod_df.empty:
            lim = t(language, warning_key)
            limitations.append(lim)
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id=typed_mod,
                    requested=True,
                    status="not_applicable",
                    reason_code="no_candidate_series",
                    limitation=lim,
                )
            )
            continue

        subset = mod_df[mod_df["Commodity ID"].isin(candidates_map.keys())].copy()
        if typed_mod == "livestock_animal_products":
            subset["GroupKey"] = subset["Commodity ID"].astype(int)
        else:
            subset["GroupKey"] = subset["Commodity ID"].map(
                lambda cid, cmap=candidates_map: cmap.get(int(cid))
            )
        eligible = _has_consecutive_monthly_pair(
            subset,
            group_col="GroupKey",
            full_date_index=full_date_index,
            target_ts=target_ts,
        )
        if eligible:
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id=typed_mod,
                    requested=True,
                    status="eligible",
                    source="PriceCache",
                )
            )
        else:
            lim = t(language, warning_key)
            limitations.append(lim)
            evaluations.append(
                ModuleEligibilityPreview(
                    module_id=typed_mod,
                    requested=True,
                    status="not_applicable",
                    reason_code="insufficient_monthly_observations",
                    limitation=lim,
                )
            )

    order_index = {mod: idx for idx, mod in enumerate(CANONICAL_MODULE_ORDER)}
    evaluations.sort(key=lambda ev: order_index[ev.module_id])
    return (
        evaluations,
        module_report_rows,
        module_history_rows,
        databridges_fx,
        fallback_fx,
        limitations,
    )


def _build_price_requirements(
    *,
    resolved_commodity_ids: Sequence[int],
    basket_commodity_ids: set[int],
    name_by_id: Mapping[int, str],
    window_months: Sequence[str],
    reference_month: str,
) -> tuple[list[PriceRequirement], list[dict[str, Any]]]:
    specs: list[dict[str, Any]] = []
    for cid in resolved_commodity_ids:
        name = name_by_id.get(int(cid)) or f"commodity_id={cid}"
        specs.append(
            {
                "commodity_id": int(cid),
                "commodity_name": name,
                "is_basket": int(cid) in basket_commodity_ids,
            }
        )
    requirements: list[PriceRequirement] = []
    for item in specs:
        for month in window_months:
            is_hard = bool(item["is_basket"] and month == reference_month)
            requirements.append(
                PriceRequirement(
                    commodity_id=int(item["commodity_id"]),
                    commodity_name=str(item["commodity_name"]),
                    month=month,
                    hard=is_hard,
                    is_basket=bool(item["is_basket"]),
                    reason="reference_month_food_basket" if is_hard else "trailing_window",
                )
            )
    return requirements, specs


def _detect_price_gaps(
    df: pd.DataFrame,
    *,
    commodity_specs: Sequence[Mapping[str, Any]],
    window_months: Sequence[str],
    reference_month: str,
    backfill_info: Mapping[int, Mapping[str, Any]] | None = None,
) -> list[CommodityGapStatus]:
    info_map = backfill_info or {}
    months_by_id: dict[int, set[str]] = {}
    if not df.empty:
        working = df.copy()
        working["MonthLabel"] = working["Price Date"].dt.to_period("M").astype(str)
        working = working[pd.to_numeric(working["Price"], errors="coerce").notna()]
        for cid, group in working.groupby("Commodity ID"):
            months_by_id[int(cid)] = set(group["MonthLabel"].dropna().astype(str))

    statuses: list[CommodityGapStatus] = []
    for item in commodity_specs:
        cid = int(item["commodity_id"])
        present = months_by_id.get(cid, set())
        is_basket = bool(item["is_basket"])
        missing_ref = is_basket and reference_month not in present
        soft_months = [
            m for m in window_months if m not in present and not (is_basket and m == reference_month)
        ]
        info = info_map.get(cid) or {}
        latest = max(present) if present else None
        statuses.append(
            CommodityGapStatus(
                commodity_id=cid,
                commodity_name=str(item["commodity_name"]),
                is_basket=is_basket,
                missing_reference_month=missing_ref,
                missing_soft_months=soft_months,
                source_status="source_error" if info.get("error") else "cache_checked",
                latest_source_month=latest,
                backfill_attempted=bool(info.get("attempted")),
                fetched_rows=int(info.get("fetched_rows") or 0),
                error=str(info["error"]) if info.get("error") else None,
            )
        )
    return statuses


def _classify_gap_sources(
    gap_report: ReportPriceGapReport,
    df: pd.DataFrame,
    *,
    backfill_info: Mapping[int, Mapping[str, Any]],
) -> None:
    latest_by_id: dict[int, str] = {}
    if not df.empty:
        working = df.copy()
        working["MonthLabel"] = working["Price Date"].dt.to_period("M").astype(str)
        for cid, group in working.groupby("Commodity ID"):
            latest_by_id[int(cid)] = max(group["MonthLabel"].dropna().astype(str))

    for st in gap_report.commodity_statuses:
        if st.source_status == "source_error":
            continue
        st.latest_source_month = latest_by_id.get(st.commodity_id) or st.latest_source_month
        if not (st.missing_reference_month or st.missing_soft_months):
            st.source_status = "complete"
            continue
        info = backfill_info.get(st.commodity_id) or {}
        if info.get("attempted"):
            if int(info.get("fetched_rows") or 0) <= 0 and st.latest_source_month is None:
                st.source_status = "no_source_data"
            else:
                st.source_status = (
                    "source_lacks_reference"
                    if st.missing_reference_month
                    else "source_has_data"
                )
        elif st.latest_source_month is None:
            st.source_status = "no_source_data"
        else:
            st.source_status = (
                "source_lacks_reference"
                if st.missing_reference_month
                else "source_has_data"
            )


def _dedupe_issues(issues: Sequence[Issue]) -> tuple[Issue, ...]:
    seen: set[tuple[str, str, str | None]] = set()
    out: list[Issue] = []
    for item in issues:
        key = (item.code, item.message, item.field)
        if key in seen:
            continue
        seen.add(key)
        out.append(item)
    return tuple(out)
