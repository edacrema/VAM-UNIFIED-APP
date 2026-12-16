"""Phase 1 tests: Price Cache & Market Bulletin data hygiene (MB-1.1, MB-1.2, MB-1.3)."""

from __future__ import annotations

import math

import pandas as pd
import pytest

from app.services.market_monitor.basket_calculation import (
    BasketCalculationSpec,
    calculate_basket_series,
    normalize_frame_commodity_units,
)
from app.services.market_monitor.catalog_service import price_rows_to_report_frame
from app.services.market_monitor.scope_validation import (
    filter_frame_to_report_currency,
    select_single_report_currency,
)
from app.services.price_cache.databridges_adapter import (
    DataBridgesNormalizationError,
    normalize_exchange_rate_row,
    normalize_monthly_price_row,
)
from app.services.price_cache.row_hygiene import (
    filter_positive_monthly_price_rows,
    is_retail_price_type,
    is_valid_positive_price,
)
from app.services.price_cache.validation import validate_country_snapshot


def test_price_cache_validation_rejects_non_positive_and_non_finite_prices() -> None:
    base_row = {
        "country_iso3": "SDN",
        "commodity_id": 1,
        "market_id": 10,
        "price_date": "2026-01-01",
    }
    for bad_price in (0, 0.0, -5.0, float("nan"), float("inf"), float("-inf")):
        result = validate_country_snapshot(
            country_iso3="SDN",
            prices=[{**base_row, "price": bad_price}],
            commodities=[{"commodity_id": 1, "commodity_name": "Maize"}],
            markets=[{"market_id": 10, "market_name": "Khartoum"}],
        )
        assert not result.valid, f"Expected price={bad_price!r} to fail validation"
        assert any("non-positive or non-finite" in err for err in result.errors)


def test_databridges_adapter_rejects_zero_negative_and_non_finite_values() -> None:
    for bad in (0, -1, float("nan"), float("inf")):
        with pytest.raises(DataBridgesNormalizationError):
            normalize_monthly_price_row(
                {
                    "countryIso3": "SDN",
                    "commodityId": 1,
                    "marketId": 10,
                    "commodityPriceDate": "2026-01-15",
                    "commodityPrice": bad,
                }
            )
        with pytest.raises(DataBridgesNormalizationError):
            normalize_exchange_rate_row(
                {
                    "countryISO3": "SDN",
                    "date": "2026-01-15",
                    "value": bad,
                }
            )


def test_row_hygiene_positive_price_and_retail_helpers() -> None:
    assert is_valid_positive_price(12.5)
    assert not is_valid_positive_price(0.0)
    assert not is_valid_positive_price(-3.0)
    assert not is_valid_positive_price(math.nan)
    assert not is_valid_positive_price(math.inf)

    res = filter_positive_monthly_price_rows([{"price": 10}, {"price": 0}, {"price": -2}])
    assert len(res.rows) == 1
    assert res.excluded_rows == 2

    assert is_retail_price_type("Retail")
    assert not is_retail_price_type("Wholesale")
    assert not is_retail_price_type("Farm Gate")
    assert not is_retail_price_type("", allow_blank=False)
    assert is_retail_price_type("", allow_blank=True)


def test_report_frame_enforces_retail_only_by_default_and_drops_non_positive_prices() -> None:
    rows = [
        {
            "cache_version_id": "v1",
            "country_iso3": "SDN",
            "commodity_id": 1,
            "commodity_name": "Maize",
            "market_id": 1,
            "market_name": "M1",
            "admin1_name": "R1",
            "price_date": "2026-01-01",
            "price": 100.0,
            "currency_code": "SDG",
            "currency_name": "Sudanese Pound",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Retail",
            "price_flag": "actual",
        },
        {
            "cache_version_id": "v1",
            "country_iso3": "SDN",
            "commodity_id": 1,
            "commodity_name": "Maize",
            "market_id": 2,
            "market_name": "M2",
            "admin1_name": "R1",
            "price_date": "2026-01-01",
            "price": 60.0,
            "currency_code": "SDG",
            "currency_name": "Sudanese Pound",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Wholesale",
            "price_flag": "actual",
        },
        {
            "cache_version_id": "v1",
            "country_iso3": "SDN",
            "commodity_id": 1,
            "commodity_name": "Maize",
            "market_id": 3,
            "market_name": "M3",
            "admin1_name": "R1",
            "price_date": "2026-01-01",
            "price": 0.0,
            "currency_code": "SDG",
            "currency_name": "Sudanese Pound",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Retail",
            "price_flag": "actual",
        },
        {
            "cache_version_id": "v1",
            "country_iso3": "SDN",
            "commodity_id": 2,
            "commodity_name": "Wage (non-qualified labour)",
            "market_id": 1,
            "market_name": "M1",
            "admin1_name": "R1",
            "price_date": "2026-01-01",
            "price": 5000.0,
            "currency_code": "SDG",
            "currency_name": "Sudanese Pound",
            "commodity_unit_id": 4,
            "commodity_unit_name": "Day",
            "price_type_name": "",
            "price_flag": "actual",
        },
    ]
    retail_df = price_rows_to_report_frame(
        rows, canonical_country="Sudan", iso3="SDN", price_type_mode="retail_only"
    )
    assert len(retail_df) == 1
    assert retail_df.iloc[0]["Price"] == 100.0
    assert retail_df.iloc[0]["Price Type"] == "Retail"

    labour_df = price_rows_to_report_frame(
        rows, canonical_country="Sudan", iso3="SDN", price_type_mode="retail_or_blank"
    )
    assert sorted(labour_df["Commodity ID"].tolist()) == [1, 2]
    assert "Wholesale" not in labour_df["Price Type"].tolist()


def test_basket_conversion_to_kg_l_scales_compatible_units_and_fails_closed_on_incompatible() -> None:
    spec = BasketCalculationSpec.from_snapshot(
        {
            "basket_role": "primary",
            "basket_version_id": "p1",
            "basket_name": "MEB",
            "scope_type": "national",
            "regions": [],
            "items": [
                {
                    "commodity_id": 1,
                    "commodity_name": "Maize",
                    "databridges_unit_id": 10,
                    "databridges_unit": "KG",
                    "weight_quantity": 2.0,
                }
            ],
        }
    )
    months = pd.DatetimeIndex([pd.Timestamp("2026-01-01")])

    # 50 KG bag priced at 5000 -> converts cleanly to 100/kg -> 2 kg = 200.0
    convertible_frame = pd.DataFrame(
        [
            {
                "Commodity ID": 1,
                "Commodity": "Maize",
                "Price Date": pd.Timestamp("2026-01-01"),
                "Price": 5000.0,
                "Admin 1": "R1",
                "Unit ID": 50,
                "Unit": "50 KG",
                "Price Type": "Retail",
            }
        ]
    )
    conv_res = calculate_basket_series(
        convertible_frame,
        [spec],
        full_date_index=months,
        run_regions=["R1"],
        available_regions=["R1"],
        unit_conversions={10: 1.0, 50: 50.0},
        unit_names_by_id={10: "KG", 50: "50 KG"},
    )
    row = conv_res.national.iloc[0]
    assert bool(row["Complete"])
    assert row["Cost"] == 200.0

    # Incompatible unmapped "sack" with no conversion_to_kg_l -> fails closed
    incompatible_frame = pd.DataFrame(
        [
            {
                "Commodity ID": 1,
                "Commodity": "Maize",
                "Price Date": pd.Timestamp("2026-01-01"),
                "Price": 5000.0,
                "Admin 1": "R1",
                "Unit ID": 999,
                "Unit": "sack",
                "Price Type": "Retail",
            }
        ]
    )
    fail_res = calculate_basket_series(
        incompatible_frame,
        [spec],
        full_date_index=months,
        run_regions=["R1"],
        available_regions=["R1"],
        unit_conversions={10: 1.0},
    )
    fail_row = fail_res.national.iloc[0]
    assert not bool(fail_row["Complete"])
    assert pd.isna(fail_row["Cost"])


def test_normalize_frame_commodity_units_prevents_mixed_unit_averaging() -> None:
    df = pd.DataFrame(
        [
            {"Commodity ID": 1, "Commodity": "Maize", "Price Date": pd.Timestamp("2026-01-01"), "Price": 100.0, "Unit ID": 10, "Unit": "KG"},
            {"Commodity ID": 1, "Commodity": "Maize", "Price Date": pd.Timestamp("2026-01-01"), "Price": 5000.0, "Unit ID": 50, "Unit": "50 KG"},
            {"Commodity ID": 1, "Commodity": "Maize", "Price Date": pd.Timestamp("2026-01-01"), "Price": 9999.0, "Unit ID": 99, "Unit": "Piece"},
        ]
    )
    cleaned = normalize_frame_commodity_units(
        df,
        preferred_unit_by_id={1: (10, "KG")},
        unit_conversions={10: 1.0, 50: 50.0},
        unit_names_by_id={10: "KG", 50: "50 KG", 99: "Piece"},
    )
    assert len(cleaned) == 2
    assert cleaned["Price"].tolist() == [100.0, 100.0]


def test_single_currency_groups_by_currency_code_and_filters_history_strictly() -> None:
    same_code_df = pd.DataFrame(
        [
            {"Currency": "USD", "Currency Code": "USD", "Price": 10.0},
            {"Currency": "US Dollar", "Currency Code": "USD", "Price": 12.0},
        ]
    )
    filtered, code, _name, excluded = select_single_report_currency(
        same_code_df,
        requested_code="USD",
        canonical_country="Sudan",
        catalog_currency_code="USD",
        catalog_currency_name="US Dollar",
    )
    assert len(filtered) == 2
    assert code == "USD"
    assert excluded == []

    # History frame with only a single secondary currency must be completely excluded
    wrong_hist = pd.DataFrame(
        [{"Currency": "US Dollar", "Currency Code": "USD", "Price": 2.5}]
    )
    kept_hist = filter_frame_to_report_currency(
        wrong_hist, currency_code="SDG", currency_name="Sudanese Pound"
    )
    assert kept_hist.empty
