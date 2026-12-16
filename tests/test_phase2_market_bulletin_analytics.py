"""Phase 2 regression tests for Market Bulletin deterministic analytics, FX, modules, and facts.

Covers: MB-1.4, MB-2.1, MB-2.2, MB-2.4 (+ live error MB-003), MB-3.1, MB-3.2, MB-3.3, MB-3.4,
MB-4.1, MB-4.2, MB-4.3, MB-4.4, MB-4.5, MB-5.2, MB-6.2.
"""

from __future__ import annotations

from datetime import date
from uuid import uuid4

import pandas as pd
import pytest

from app.services.market_monitor import features
from app.services.market_monitor.analysis import (
    _compute_five_year_stats,
    _currency_terminology_flags,
    _fx_trend_label,
    _metric_direction,
    _reciprocal_pct_change,
    build_market_bulletin_analysis,
)
from app.services.market_monitor.analytical_schemas import MBAnalysisConfig
from app.services.market_monitor.evidence import project_unit_evidence
from app.services.market_monitor.facts import (
    _format_component_label,
    build_basket_definitions_table,
    build_figure_jobs,
)
from app.services.market_monitor.ports import (
    BasketItemDTO,
    BasketVersionDTO,
    ExchangeRateFetchDTO,
    ExchangeRateRowDTO,
    HistoricalFxFetchDTO,
    HistoricalFxRowDTO,
    MonthlyPriceRowDTO,
)
from app.services.market_monitor.schemas import (
    CanonicalScopeSpec,
    FrozenMarketDataset,
    ModuleEligibilityPreview,
    ReportableMonthsRequest,
    ReviewUnit,
)
from app.services.market_monitor.scope_validation import (
    assess_fx_usability,
    fuel_transport_kind,
    labour_wage_kind,
    monthly_fx_series_from_databridges,
    monthly_fx_series_from_fallback,
)


def _price_row(
    *,
    commodity_id: int,
    commodity_name: str,
    price_date: date,
    price: float,
    market_id: int = 1,
    market_name: str = "Central Market",
    admin1_name: str = "Khartoum",
    unit_id: int = 1,
    unit_name: str = "KG",
    currency_code: str = "SDG",
    currency_name: str = "Sudanese Pound",
    price_type_name: str = "Retail",
) -> MonthlyPriceRowDTO:
    return MonthlyPriceRowDTO(
        cache_version_id="cache-v1",
        country_iso3="SDN",
        market_id=market_id,
        market_name=market_name,
        admin1_name=admin1_name,
        commodity_id=commodity_id,
        commodity_name=commodity_name,
        commodity_unit_id=unit_id,
        commodity_unit_name=unit_name,
        currency_id=1,
        currency_code=currency_code,
        currency_name=currency_name,
        price_type_name=price_type_name,
        price_date=price_date,
        price=price,
    )


def _basket_dto(
    *,
    role: str = "primary",
    basket_name: str = "Standard Food Basket",
    short_description: str | None = "Primary MEB reference basket configured by the Country Office.",
    scope_type: str = "national",
    regions: tuple[str, ...] = (),
    items: tuple[tuple[int, str, int, str, float], ...] = ((101, "Sorghum", 1, "KG", 10.0),),
) -> BasketVersionDTO:
    vid = str(uuid4())
    return BasketVersionDTO(
        basket_version_id=vid,
        country_iso3="SDN",
        version_number=1,
        basket_role=role,  # type: ignore[arg-type]
        basket_name=basket_name,
        short_description=short_description,
        scope_type=scope_type,  # type: ignore[arg-type]
        status="active",
        created_at="2026-01-01T00:00:00Z",
        created_by_user_id="tester",
        regions=regions,
        items=tuple(
            BasketItemDTO(
                basket_item_id=str(uuid4()),
                basket_version_id=vid,
                commodity_id=cid,
                commodity_name_snapshot=cname,
                commodity_name=cname,
                databridges_unit_id=uid,
                databridges_unit=uname,
                unit=uname,
                weight_quantity=qty,
                sort_order=idx,
            )
            for idx, (cid, cname, uid, uname, qty) in enumerate(items)
        ),
    )


def _base_dataset(
    *,
    report_rows: tuple[MonthlyPriceRowDTO, ...],
    history_rows: tuple[MonthlyPriceRowDTO, ...] = (),
    module_rows: tuple[MonthlyPriceRowDTO, ...] = (),
    fx_rows: tuple[ExchangeRateRowDTO, ...] = (),
    fallback_fx: HistoricalFxFetchDTO | None = None,
    primary_basket: BasketVersionDTO | None = None,
    secondary_basket: BasketVersionDTO | None = None,
    enabled_modules: tuple[str, ...] = (),
    eligible_modules: tuple[str, ...] = (),
    commodity_catalog: tuple[dict, ...] = (),
    unit_conversions: dict[int, float] | None = None,
    unit_names_by_id: dict[int, str] | None = None,
) -> FrozenMarketDataset:
    if primary_basket is None:
        primary_basket = _basket_dto()
    comm_ids = tuple(sorted({r.commodity_id for r in report_rows}))
    comm_names = tuple(sorted({r.commodity_name for r in report_rows if r.commodity_name}))
    if not commodity_catalog:
        seen_cat: dict[int, str] = {}
        for r in (*report_rows, *module_rows):
            if r.commodity_name:
                seen_cat.setdefault(r.commodity_id, r.commodity_name)
        commodity_catalog = tuple(
            {"id": cid, "name": cname} for cid, cname in sorted(seen_cat.items())
        )
    basket_cids = {it.commodity_id for it in primary_basket.items}
    if secondary_basket is not None:
        basket_cids.update(it.commodity_id for it in secondary_basket.items)
    additional_cids = tuple(cid for cid in comm_ids if cid not in basket_cids)
    scope = CanonicalScopeSpec(
        country="Sudan",
        iso3="SDN",
        time_period="2026-03",
        language="en",
        locale="en_US",
        language_source="explicit",
        currency_code="SDG",
        currency_name="Sudanese Pound",
        cache_version_id="cache-v1",
        primary_basket_version_id=primary_basket.basket_version_id,
        secondary_basket_included=secondary_basket is not None,
        secondary_basket_version_id=(
            secondary_basket.basket_version_id if secondary_basket is not None else None
        ),
        admin1_regions=("Khartoum", "Kassala"),
        available_regions=("Khartoum", "Kassala"),
        basket_commodity_ids=tuple(sorted(basket_cids)),
        additional_commodity_ids=additional_cids,
        resolved_commodity_ids=comm_ids,
        resolved_commodity_names=comm_names,
        requested_modules=enabled_modules,  # type: ignore[arg-type]
        eligible_modules=eligible_modules,  # type: ignore[arg-type]
    )
    mod_evals = tuple(
        ModuleEligibilityPreview(
            module_id=m,  # type: ignore[arg-type]
            requested=True,
            status="eligible" if m in eligible_modules else "not_applicable",
            source="databridges" if m in eligible_modules else None,
        )
        for m in enabled_modules
    )
    return FrozenMarketDataset(
        scope=scope,
        scope_sha256="a" * 64,
        primary_basket=primary_basket,
        secondary_basket=secondary_basket,
        commodity_catalog=commodity_catalog,
        unit_conversions=unit_conversions or {1: 1.0},
        unit_names_by_id=unit_names_by_id or {1: "KG"},
        report_window_start=date(2025, 3, 1),
        report_window_end=date(2026, 3, 31),
        history_window_start=date(2020, 3, 1),
        history_window_end=date(2026, 3, 31),
        report_price_rows=report_rows,
        history_price_rows=history_rows,
        module_report_price_rows=module_rows,
        databridges_fx=ExchangeRateFetchDTO(rows=fx_rows) if fx_rows else None,
        fallback_fx=fallback_fx,
        module_evaluations=mod_evals,
    )


def test_secondary_basket_defaults_enabled_but_flag_off_empty_body_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MARKET_MONITOR_SECOND_BASKET_ENABLED", raising=False)
    assert features.market_monitor_second_basket_enabled() is True

    req_default = ReportableMonthsRequest()
    assert req_default.include_secondary_basket is True
    assert "include_secondary_basket" not in req_default.model_fields_set

    # When flag is disabled, an omitted field resolves cleanly to (False, None)
    monkeypatch.setenv("MARKET_MONITOR_SECOND_BASKET_ENABLED", "false")
    assert features.market_monitor_second_basket_enabled() is False
    assert features.normalize_secondary_request(req_default) == (False, None)

    # Explicit include_secondary_basket=True still fails closed when disabled
    req_explicit = ReportableMonthsRequest(include_secondary_basket=True)
    with pytest.raises(features.SecondBasketFeatureDisabled):
        features.normalize_secondary_request(req_explicit)


def test_component_label_strips_leading_one_and_sanitizes_default_description() -> None:
    assert _format_component_label(15, "1 piece", "Eggs", "en") == "15 pieces Eggs"
    assert _format_component_label(1, "1 piece", "Eggs", "en") == "1 piece Eggs"
    assert _format_component_label(10, "1 kg", "Rice", "en") == "10 kg Rice"
    assert _format_component_label(2, "500 g", "Salt", "en") == "2 500 g Salt"

    rows = (
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 2, 1), price=100.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 3, 1), price=100.0),
    )
    profile = build_market_bulletin_analysis(_base_dataset(report_rows=rows))
    assert not (profile.basket_context.primary.short_description or "")
    assert "(rule=" not in profile.analytical_facts["fact.overall.trajectory"].rendered_text
    tbl = build_basket_definitions_table(profile)
    assert tbl.rows[0].short_description == ""


def test_shared_direction_aligns_on_one_percent_stable_band() -> None:
    cfg = MBAnalysisConfig()
    assert _metric_direction(0.3, band_pct=cfg.stable_mom_band_pct) == "stable"
    assert _metric_direction(-0.9, band_pct=cfg.stable_mom_band_pct) == "stable"
    assert _metric_direction(1.0, band_pct=cfg.stable_mom_band_pct) == "stable"
    assert _metric_direction(1.1, band_pct=cfg.stable_mom_band_pct) == "increased"
    assert _metric_direction(-1.1, band_pct=cfg.stable_mom_band_pct) == "decreased"

    rows = (
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 2, 1), price=1000.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 3, 1), price=1003.0),
        _price_row(commodity_id=102, commodity_name="Millet", price_date=date(2026, 2, 1), price=1000.0),
        _price_row(commodity_id=102, commodity_name="Millet", price_date=date(2026, 3, 1), price=1004.0),
    )
    secondary = _basket_dto(
        role="secondary",
        basket_name="Millet Basket",
        short_description="",
        scope_type="national",
        items=((102, "Millet", 1, "KG", 10.0),),
    )
    profile = build_market_bulletin_analysis(
        _base_dataset(report_rows=rows, secondary_basket=secondary)
    )
    cereals = next(c for c in profile.categories if c.category == "Cereals")
    assert cereals.stable_count == 2
    assert cereals.increasing_count == 0
    assert profile.basket_context.comparison_policy.mom.shared_direction == "stable"


def test_anomaly_warnings_and_panel_coverage_drop_projected_into_evidence() -> None:
    rows: list[MonthlyPriceRowDTO] = []
    for y, m in [
        (2025, 3), (2025, 4), (2025, 5), (2025, 6), (2025, 7), (2025, 8),
        (2025, 9), (2025, 10), (2025, 11), (2025, 12), (2026, 1), (2026, 2),
    ]:
        for mkt_id in range(1, 11):
            rows.append(
                _price_row(
                    commodity_id=101,
                    commodity_name="Sorghum",
                    price_date=date(y, m, 1),
                    price=100.0,
                    market_id=mkt_id,
                    market_name=f"Mkt {mkt_id}",
                )
            )
    for mkt_id in range(1, 6):
        rows.append(
            _price_row(
                commodity_id=101,
                commodity_name="Sorghum",
                price_date=date(2026, 3, 1),
                price=102.0,
                market_id=mkt_id,
                market_name=f"Mkt {mkt_id}",
            )
        )
    rows.extend(
        [
            _price_row(commodity_id=102, commodity_name="Beans", price_date=date(2026, 2, 1), price=200.0),
            _price_row(commodity_id=102, commodity_name="Beans", price_date=date(2026, 3, 1), price=500.0),
            _price_row(commodity_id=103, commodity_name="Salt", price_date=date(2026, 2, 1), price=200.0),
            _price_row(commodity_id=103, commodity_name="Salt", price_date=date(2026, 3, 1), price=80.0),
        ]
    )
    profile = build_market_bulletin_analysis(_base_dataset(report_rows=tuple(rows)))

    assert profile.panel_coverage is not None
    assert profile.panel_coverage.target_month_markets == 5
    assert profile.panel_coverage.prev_month_markets == 10
    assert profile.panel_coverage.coverage_drop_warning is True
    assert profile.panel_coverage.mom_drop_pct == 50.0
    assert "fact.panel.coverage" in profile.analytical_facts

    anomaly_map = {w.commodity_name: w for w in profile.anomaly_warnings}
    assert "Beans" in anomaly_map
    assert anomaly_map["Beans"].reason in {"extreme_mom_move", "both"}
    assert "Salt" in anomaly_map
    assert anomaly_map["Salt"].reason in {"extreme_mom_move", "both"}

    unit = ReviewUnit(
        session_id=uuid4(),
        unit_id=uuid4(),
        revision=1,
        section_id="commodity_analysis",
        kind="commodity_analysis",
        title="Commodity Analysis",
        drafting_position=0,
        document_position=2,
        evidence_version_id=uuid4(),
        status="pending",
    )
    ev = project_unit_evidence(profile, unit)
    assert ev["panel_coverage"]["coverage_drop_warning"] is True
    assert len(ev["anomaly_warnings"]) >= 2


def test_five_year_relaxed_3_of_5_secondary_regional_and_chart_prose_parity_mb003() -> None:
    target = pd.Timestamp("2026-03-01")
    s2 = pd.Series({pd.Timestamp("2025-03-01"): 100.0, pd.Timestamp("2024-03-01"): 110.0})
    assert _compute_five_year_stats(s2, target_ts=target, current_value=120.0, min_obs=3).available is False

    s3 = pd.Series(
        {
            pd.Timestamp("2025-03-01"): 100.0,
            pd.Timestamp("2024-03-01"): 110.0,
            pd.Timestamp("2023-03-01"): 120.0,
        }
    )
    st3 = _compute_five_year_stats(s3, target_ts=target, current_value=132.0, min_obs=3)
    assert st3.available is True
    assert st3.sample_count == 3
    assert st3.disclosure_required is True
    assert st3.disclosure_fraction == "3/5"
    assert st3.five_year_mean == 110.0

    # End-to-end MB-003 regression: 2020-03 has wildly different price (10.0) from 2021..2025.
    # Per-month 5-year anchor for 2026-03 MUST use 2021-03..2025-03 (mean 1200.0), matching prose!
    hist_rows: list[MonthlyPriceRowDTO] = []
    report_rows: list[MonthlyPriceRowDTO] = []
    yearly_sorghum = {2020: 10.0, 2021: 100.0, 2022: 110.0, 2023: 120.0, 2024: 130.0, 2025: 140.0, 2026: 150.0}
    yearly_beans = {2023: 200.0, 2024: 220.0, 2025: 240.0, 2026: 260.0}

    for year in range(2020, 2027):
        for month in range(1, 13):
            dt = date(year, month, 1)
            if dt > date(2026, 3, 1):
                continue
            r_s = _price_row(
                commodity_id=101,
                commodity_name="Sorghum",
                price_date=dt,
                price=yearly_sorghum[year],
                admin1_name="Khartoum",
            )
            hist_rows.append(r_s)
            if dt >= date(2025, 3, 1):
                report_rows.append(r_s)
            if year in yearly_beans:
                r_b = _price_row(
                    commodity_id=102,
                    commodity_name="Beans",
                    price_date=dt,
                    price=yearly_beans[year],
                    admin1_name="Khartoum",
                )
                hist_rows.append(r_b)
                if dt >= date(2025, 3, 1):
                    report_rows.append(r_b)

    secondary = _basket_dto(
        role="secondary",
        basket_name="Khartoum Pulse Basket",
        short_description="",
        scope_type="selected_regions",
        regions=("Khartoum",),
        items=((102, "Beans", 1, "KG", 5.0),),
    )
    dataset = _base_dataset(
        report_rows=tuple(report_rows),
        history_rows=tuple(hist_rows),
        secondary_basket=secondary,
    )
    profile = build_market_bulletin_analysis(dataset)

    p5 = profile.basket_context.primary.five_year_comparison
    assert p5.available is True
    assert p5.sample_count == 5
    assert p5.disclosure_required is False
    assert p5.five_year_mean == 1200.0

    s5 = profile.basket_context.secondary.five_year_comparison
    assert s5.available is True
    assert s5.sample_count == 3
    assert s5.disclosure_required is True
    assert s5.disclosure_fraction == "3/5"
    assert s5.five_year_mean == 1100.0
    assert "fact.basket.secondary.five_year_vs_mean" in profile.analytical_facts
    assert "3/5" in profile.analytical_facts["fact.basket.secondary.five_year_vs_mean"].rendered_text

    jobs, _ = build_figure_jobs(profile, dataset)
    by_id = {j.figure_id: j for j in jobs}
    p_band = by_id["food_basket_trend_primary"].data["five_year_band"]
    assert p_band["2026-03"]["mean"] == p5.five_year_mean == 1200.0
    s_band = by_id["food_basket_trend_secondary"].data["five_year_band"]
    assert s_band["2026-03"]["mean"] == s5.five_year_mean == 1100.0


def test_terminology_hyperinflation_basket_only_deflation_and_alps_ban() -> None:
    rows_hyper = (
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 2, 1), price=100.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 3, 1), price=160.0),
    )
    prof_h = build_market_bulletin_analysis(_base_dataset(report_rows=rows_hyper))
    assert prof_h.commodities[0].terminology.hyperinflation is False
    assert prof_h.terminology_authorizations["basket_hyperinflation_allowed"] is True
    assert prof_h.terminology_authorizations["any_hyperinflation_allowed"] is True
    assert prof_h.terminology_authorizations["hyperinflation_baskets"] == ["Standard Food Basket"]
    assert prof_h.terminology_authorizations["alps_terminology_allowed"] is False

    rows_defl = (
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2025, 3, 1), price=100.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 2, 1), price=96.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 3, 1), price=90.0),
    )
    prof_d = build_market_bulletin_analysis(_base_dataset(report_rows=rows_defl))
    assert prof_d.terminology_authorizations["basket_deflation_allowed"] is True
    assert prof_d.terminology_authorizations["deflation_baskets"] == ["Standard Food Basket"]


def test_fx_split_flags_immaterial_reciprocal_parallel_priority_and_te_guard() -> None:
    flags = _currency_terminology_flags(-0.5, 35.0)
    assert flags.mom_classification == "stable"
    assert flags.yoy_classification == "severe_depreciation"
    assert flags.severe_depreciation is True
    assert flags.stable_currency is False
    assert flags.immaterial_fx_movement is False

    imm = _currency_terminology_flags(0.8, 2.0)
    assert imm.immaterial_fx_movement is True
    assert imm.stable_currency is True

    assert _fx_trend_label(None, 22.0) == "sharp_depreciation"
    assert _reciprocal_pct_change(84.0, 100.0) == 19.05

    fx_rows = (
        ExchangeRateRowDTO(country_iso3="SDN", currency_code="SDG", is_official=True, date=date(2026, 2, 1), value=500.0),
        ExchangeRateRowDTO(country_iso3="SDN", currency_code="SDG", is_official=True, date=date(2026, 3, 1), value=505.0),
        ExchangeRateRowDTO(country_iso3="SDN", currency_code="SDG", is_official=False, date=date(2026, 2, 1), value=800.0),
        ExchangeRateRowDTO(country_iso3="SDN", currency_code="SDG", is_official=False, date=date(2026, 3, 1), value=880.0),
    )
    fx_fetch = ExchangeRateFetchDTO(rows=fx_rows)
    full_idx = pd.date_range(start="2025-03-01", end="2026-03-01", freq="MS")
    off_s, _ = monthly_fx_series_from_databridges(
        fx_fetch, currency_code="SDG", full_date_index=full_idx, official=True
    )
    unoff_s, _ = monthly_fx_series_from_databridges(
        fx_fetch, currency_code="SDG", full_date_index=full_idx, official=False
    )
    assert off_s is not None and unoff_s is not None
    assert (
        assess_fx_usability(
            official_series=off_s,
            unofficial_series=unoff_s,
            national_price_frame=None,
        )["selected_series"]
        == "unofficial"
    )

    base_rows = (
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 2, 1), price=100.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 3, 1), price=105.0),
    )
    prof_fx = build_market_bulletin_analysis(
        _base_dataset(
            report_rows=base_rows,
            fx_rows=fx_rows,
            enabled_modules=("exchange_rate",),
            eligible_modules=("exchange_rate",),
        )
    )
    fx_mod = prof_fx.modules["exchange_rate"]
    assert fx_mod.status == "eligible"
    assert fx_mod.payload["rate_type"] == "unofficial"
    assert fx_mod.payload["parallel_spread_pct"] == round(((880.0 / 505.0) - 1.0) * 100.0, 2)
    assert fx_mod.payload["reciprocal_mom_pct"] == round(((800.0 / 880.0) - 1.0) * 100.0, 2)
    assert "2026-03" in fx_mod.payload["monthly_series"]["official"]
    assert "2026-03" in fx_mod.payload["monthly_series"]["unofficial"]
    assert "fact.module.exchange_rate.parallel_spread" in prof_fx.analytical_facts
    fx_mom_fact = prof_fx.analytical_facts["fact.module.exchange_rate.mom"].rendered_text
    assert "↑" not in fx_mom_fact and "↓" not in fx_mom_fact
    assert "depreciation" in fx_mom_fact.lower()
    fx_kpi = next(k for k in prof_fx.formatted_kpis if k.key == "module:exchange_rate")
    assert "↑" not in fx_kpi.mom_display and "↓" not in fx_kpi.mom_display

    stale_te = HistoricalFxFetchDTO(
        available=True,
        configured=True,
        symbol="USDSDG",
        rows=(
            HistoricalFxRowDTO(date=date(2025, 11, 15), close=600.0),
            HistoricalFxRowDTO(date=date(2025, 12, 15), close=600.0),
        ),
    )
    te_series, _ = monthly_fx_series_from_fallback(
        stale_te, full_date_index=full_idx, report_end=date(2026, 3, 31)
    )
    assert te_series is None
    prof_te_bad = build_market_bulletin_analysis(
        _base_dataset(
            report_rows=base_rows,
            fallback_fx=stale_te,
            enabled_modules=("exchange_rate",),
            eligible_modules=("exchange_rate",),
        )
    )
    assert prof_te_bad.modules["exchange_rate"].status == "not_applicable"


def test_optional_module_lag_cap_fuel_unit_labour_tot_no_driver_hint_and_top3_movers() -> None:
    assert fuel_transport_kind("Parallel market rate") is None
    assert fuel_transport_kind("Fuel (parallel)") is None
    assert fuel_transport_kind("Fuel (petrol-gasoline, parallel)") == "petrol_gasoline"
    assert labour_wage_kind("Wage (minimum statutory)") is None
    assert labour_wage_kind("Garment worker monthly salary") is None
    assert labour_wage_kind("Wage (non-qualified labour, non-agricultural)") == "casual_unskilled"

    base_rows = (
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 1, 1), price=100.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 2, 1), price=100.0),
        _price_row(commodity_id=101, commodity_name="Sorghum", price_date=date(2026, 3, 1), price=100.5),
        _price_row(commodity_id=102, commodity_name="Beans", price_date=date(2026, 2, 1), price=200.0),
        _price_row(commodity_id=102, commodity_name="Beans", price_date=date(2026, 3, 1), price=260.0),
        _price_row(commodity_id=103, commodity_name="Sugar", price_date=date(2026, 2, 1), price=100.0),
        _price_row(commodity_id=103, commodity_name="Sugar", price_date=date(2026, 3, 1), price=85.0),
        _price_row(commodity_id=104, commodity_name="Oil", price_date=date(2026, 2, 1), price=100.0),
        _price_row(commodity_id=104, commodity_name="Oil", price_date=date(2026, 3, 1), price=110.0),
    )
    module_rows = (
        _price_row(commodity_id=201, commodity_name="Fuel (diesel)", price_date=date(2026, 1, 1), price=400.0, unit_id=9, unit_name="Gallon"),
        _price_row(commodity_id=201, commodity_name="Fuel (diesel)", price_date=date(2026, 2, 1), price=440.0, unit_id=9, unit_name="Gallon"),
        _price_row(commodity_id=202, commodity_name="Livestock (Goat)", price_date=date(2025, 12, 1), price=5000.0, unit_id=10, unit_name="Head"),
        _price_row(commodity_id=202, commodity_name="Livestock (Goat)", price_date=date(2026, 1, 1), price=5500.0, unit_id=10, unit_name="Head"),
        _price_row(commodity_id=203, commodity_name="Wage (non-qualified labour)", price_date=date(2026, 2, 1), price=1000.0, unit_id=11, unit_name="Day", price_type_name=""),
        _price_row(commodity_id=203, commodity_name="Wage (non-qualified labour)", price_date=date(2026, 3, 1), price=1200.0, unit_id=11, unit_name="Day", price_type_name=""),
    )
    ds = _base_dataset(
        report_rows=base_rows,
        module_rows=module_rows,
        enabled_modules=("fuel_energy", "livestock_animal_products", "labour_market"),
        eligible_modules=("fuel_energy", "livestock_animal_products", "labour_market"),
        unit_conversions={1: 1.0},
        unit_names_by_id={1: "KG", 9: "Gallon", 10: "Head", 11: "Day"},
    )
    profile = build_market_bulletin_analysis(ds)

    fuel = profile.modules["fuel_energy"]
    assert fuel.status == "eligible"
    assert fuel.payload["is_lagged_one_month"] is True
    assert fuel.payload["reference_month"] == "2026-02"
    assert fuel.payload["series"][0]["unit"] == "Gallon"
    assert fuel.payload["series"][0]["axis_unit"] == "SDG/Gallon"
    assert "driver_hint" not in fuel.payload
    assert any("2026-02" in lim.message for lim in profile.limitations)

    jobs, _ = build_figure_jobs(profile, ds)
    fuel_job = next(j for j in jobs if j.figure_id == "fuel_prices")
    assert "Gallon" in fuel_job.y_axis_label and "Litre" not in fuel_job.y_axis_label

    assert profile.modules["livestock_animal_products"].status == "not_applicable"

    labour = profile.modules["labour_market"]
    assert labour.status == "eligible"
    assert "driver_hint" not in labour.payload
    assert labour.payload["welfare_polarity"] == "higher_wage_and_higher_tot_favorable_for_wage_earning_households"
    pp = labour.payload["purchasing_power"]
    assert pp["staple_commodity_id"] == 101
    assert pp["wage_mom_change_pct"] == 20.0
    assert pp["staple_mom_change_pct"] == 0.5
    assert pp["tot_driver_decomposition"] == "wage_driven"
    assert "fact.module.labour_market.tot_decomposition" in profile.analytical_facts

    assert [m.commodity_name for m in profile.top_commodity_movers] == ["Beans", "Sugar", "Oil"]
    assert "fact.commodity.top_3_movers" in profile.analytical_facts

    hl_unit = ReviewUnit(
        session_id=uuid4(),
        unit_id=uuid4(),
        revision=1,
        section_id="highlights",
        kind="highlights",
        title="Highlights",
        drafting_position=4,
        document_position=0,
        evidence_version_id=uuid4(),
        status="pending",
    )
    hl_ev = project_unit_evidence(profile, hl_unit)
    assert [m["commodity_name"] for m in hl_ev["top_commodity_movers"]] == ["Beans", "Sugar", "Oil"]
