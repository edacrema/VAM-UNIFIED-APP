"""Deterministic structured facts, KPIs, basket table, figure jobs, and unit planning.

Replaces the legacy `trend_analyst` LLM step in Preparation so zero uneditable
LLM claims are ever frozen into evidence. Performs zero I/O and zero LLM calls.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import re
from typing import Any
from uuid import UUID

import pandas as pd

from app.services.market_monitor.basket_calculation import (
    BasketCalculationSpec,
    apply_primary_food_basket_aliases,
    calculate_basket_series,
    normalize_frame_commodity_units,
)
from app.services.market_monitor.analytical_schemas import (
    COMMODITY_CATEGORY_ORDER,
    BasketDefinitionsTable,
    BasketDefinitionsTableRow,
    BasketRoleProfile,
    FigureJobSpec,
    FormattedKpiItem,
    MarketBulletinAnalysisProfile,
    MarketBulletinFact,
    MBAnalysisConfig,
)
from app.services.market_monitor.catalog_service import price_rows_to_report_frame
from app.services.market_monitor.contracts import validate_unit_plan
from app.services.market_monitor.identity import (
    canonical_sha256,
    normalized_slug,
    unit_uuid,
)
from app.services.market_monitor.schemas import (
    CANONICAL_MODULE_ORDER,
    FrozenMarketDataset,
    PlannedUnitDescriptor,
    PreparedFigure,
    ReportLanguage,
)
from app.services.market_monitor.scope_validation import (
    CHART_HISTORY_MONTHS,
    filter_frame_to_report_currency,
    select_single_report_currency,
)
from app.services.market_monitor.i18n import (
    format_currency_value,
    format_decimal_value,
    format_month_label,
    format_percent_value,
    localize_axis_label,
    t,
)


def compute_deterministic_facts(
    profile: MarketBulletinAnalysisProfile,
) -> dict[str, MarketBulletinFact]:
    """Derive deterministic, audit-grade quantitative facts from an analysis profile."""
    lang: ReportLanguage = profile.scope.language
    currency = profile.scope.currency_code
    facts: dict[str, MarketBulletinFact] = {}

    facts["fact.overall.trajectory"] = MarketBulletinFact(
        fact_id="fact.overall.trajectory",
        section_scope="global",
        subject="overall_market",
        statistic="overall_trajectory",
        value=profile.overall_trajectory,
        unit="category",
        rendered_text=(
            f"Overall market trajectory for {profile.scope.country} ({profile.scope.time_period}): "
            f"{profile.overall_trajectory}."
        ),
    )

    if profile.panel_coverage is not None and profile.panel_coverage.target_month_markets > 0:
        pc = profile.panel_coverage
        pc_parts: list[str] = []
        if pc.prev_month_markets > 0:
            mom_part = (
                f" ({pc.mom_drop_pct:.1f}% drop vs prior month)"
                if pc.mom_drop_pct is not None and pc.mom_drop_pct > 0
                else (
                    f" ({abs(pc.mom_drop_pct):.1f}% increase vs prior month)"
                    if pc.mom_drop_pct is not None and pc.mom_drop_pct < 0
                    else ""
                )
            )
            pc_parts.append(f"prior month: {pc.prev_month_markets}{mom_part}")
        if pc.yoy_month_markets > 0:
            yoy_part = (
                f" ({pc.yoy_drop_pct:.1f}% drop vs year ago)"
                if pc.yoy_drop_pct is not None and pc.yoy_drop_pct > 0
                else (
                    f" ({abs(pc.yoy_drop_pct):.1f}% increase vs year ago)"
                    if pc.yoy_drop_pct is not None and pc.yoy_drop_pct < 0
                    else ""
                )
            )
            pc_parts.append(f"year ago: {pc.yoy_month_markets}{yoy_part}")
        pc_extra = f" ({'; '.join(pc_parts)})" if pc_parts else ""
        facts["fact.panel.coverage"] = MarketBulletinFact(
            fact_id="fact.panel.coverage",
            section_scope="global",
            subject="monitored_markets",
            statistic="target_month_market_count",
            value=float(pc.target_month_markets),
            unit="markets",
            rendered_text=(
                f"Monitored markets reporting in {profile.scope.time_period}: "
                f"{pc.target_month_markets}{pc_extra}."
            ),
        )

    policy = profile.basket_context.comparison_policy
    facts["fact.policy.basket_anti_comparison"] = MarketBulletinFact(
        fact_id="fact.policy.basket_anti_comparison",
        section_scope="global",
        subject="basket_comparison_policy",
        statistic="direct_absolute_cost_comparison_allowed",
        value=False,
        unit="boolean",
        rendered_text=policy.absolute_cost_rule,
    )

    role_profiles: list[BasketRoleProfile] = [profile.basket_context.primary]
    if (
        profile.basket_context.secondary_included
        and profile.basket_context.secondary is not None
    ):
        role_profiles.append(profile.basket_context.secondary)

    for role_prof in role_profiles:
        role = role_prof.role
        snap = role_prof.statistics
        facts[f"fact.basket.{role}.cost"] = MarketBulletinFact(
            fact_id=f"fact.basket.{role}.cost",
            section_scope="market_overview",
            subject=role_prof.basket_name,
            statistic="current_cost",
            value=snap.current_cost,
            unit=currency,
            member_ids=(role_prof.basket_version_id,),
            rendered_text=(
                f"{role_prof.basket_name} ({role_prof.role_label}, {role_prof.scope_label}): "
                f"{snap.current_cost_display}"
            ),
        )
        facts[f"fact.basket.{role}.trajectory"] = MarketBulletinFact(
            fact_id=f"fact.basket.{role}.trajectory",
            section_scope="market_overview",
            subject=role_prof.basket_name,
            statistic="basket_trajectory",
            value=role_prof.trajectory,
            unit="category",
            member_ids=(role_prof.basket_version_id,),
            rendered_text=f"{role_prof.basket_name} trajectory: {role_prof.trajectory}",
        )
        if snap.mom_complete and snap.mom_change_pct is not None:
            mom_arrow = format_percent_value(
                snap.mom_change_pct, lang, include_arrow=True
            )
            facts[f"fact.basket.{role}.mom"] = MarketBulletinFact(
                fact_id=f"fact.basket.{role}.mom",
                section_scope="market_overview",
                subject=role_prof.basket_name,
                statistic="mom_change_pct",
                value=snap.mom_change_pct,
                unit="pct",
                member_ids=(role_prof.basket_version_id,),
                rendered_text=f"{role_prof.basket_name} MoM: {mom_arrow}",
            )
        if snap.yoy_complete and snap.yoy_change_pct is not None:
            yoy_arrow = format_percent_value(
                snap.yoy_change_pct, lang, include_arrow=True
            )
            facts[f"fact.basket.{role}.yoy"] = MarketBulletinFact(
                fact_id=f"fact.basket.{role}.yoy",
                section_scope="market_overview",
                subject=role_prof.basket_name,
                statistic="yoy_change_pct",
                value=snap.yoy_change_pct,
                unit="pct",
                member_ids=(role_prof.basket_version_id,),
                rendered_text=f"{role_prof.basket_name} YoY: {yoy_arrow}",
            )

        with_share = [
            comp
            for comp in role_prof.components
            if comp.share_pct is not None and comp.share_pct > 0
        ]
        if with_share:
            sorted_shares = sorted(
                with_share,
                key=lambda c: (-float(c.share_pct or 0.0), c.sort_order, c.commodity_id),
            )
            top_share = float(sorted_shares[0].share_pct or 0.0)
            tied_top = tuple(
                c.commodity_name
                for c in sorted_shares
                if abs(float(c.share_pct or 0.0) - top_share) <= 1e-6
            )
            share_disp = format_percent_value(top_share, lang, include_arrow=False)
            facts[f"fact.basket.{role}.top_cost_share"] = MarketBulletinFact(
                fact_id=f"fact.basket.{role}.top_cost_share",
                section_scope="market_overview",
                subject=role_prof.basket_name,
                statistic="target_month_cost_share_pct",
                value=top_share,
                unit="pct",
                member_ids=tied_top,
                rendered_text=(
                    f"Target-month cost composition share in {role_prof.basket_name} "
                    f"(not causal driver of MoM/YoY change): {', '.join(tied_top)} ({share_disp})."
                ),
            )

        if (
            role_prof.five_year_comparison.available
            and role_prof.five_year_comparison.vs_five_year_mean_pct is not None
        ):
            vs_mean = role_prof.five_year_comparison.vs_five_year_mean_pct
            disclosure_suffix = (
                f" (based on {role_prof.five_year_comparison.disclosure_fraction} prior years)"
                if role_prof.five_year_comparison.disclosure_required
                and role_prof.five_year_comparison.disclosure_fraction
                else ""
            )
            facts[f"fact.basket.{role}.five_year_vs_mean"] = MarketBulletinFact(
                fact_id=f"fact.basket.{role}.five_year_vs_mean",
                section_scope="market_overview",
                subject=role_prof.basket_name,
                statistic="vs_five_year_mean_pct",
                value=vs_mean,
                unit="pct",
                member_ids=(role_prof.basket_version_id,),
                rendered_text=(
                    f"{role_prof.basket_name} vs 5-year same-month average: "
                    f"{format_percent_value(vs_mean, lang, include_arrow=True)}"
                    f"{disclosure_suffix}"
                ),
            )

        rankings = role_prof.regional_rankings
        if rankings is not None:
            max_disp = format_currency_value(rankings.maximum_cost, currency, lang)
            min_disp = format_currency_value(rankings.minimum_cost, currency, lang)
            facts[f"fact.region.{role}.maximum"] = MarketBulletinFact(
                fact_id=f"fact.region.{role}.maximum",
                section_scope="regional_highlights",
                subject=role_prof.basket_name,
                statistic="regional_maximum_cost",
                value=rankings.maximum_cost,
                unit=currency,
                member_ids=rankings.maximum_regions,
                rendered_text=(
                    f"Highest regional {role_prof.basket_name} cost: "
                    f"{', '.join(rankings.maximum_regions)} ({max_disp})."
                ),
            )
            facts[f"fact.region.{role}.minimum"] = MarketBulletinFact(
                fact_id=f"fact.region.{role}.minimum",
                section_scope="regional_highlights",
                subject=role_prof.basket_name,
                statistic="regional_minimum_cost",
                value=rankings.minimum_cost,
                unit=currency,
                member_ids=rankings.minimum_regions,
                rendered_text=(
                    f"Lowest regional {role_prof.basket_name} cost: "
                    f"{', '.join(rankings.minimum_regions)} ({min_disp})."
                ),
            )
            spread_val = (
                rankings.spread_pct
                if rankings.spread_pct is not None
                else rankings.spread_abs
            )
            spread_unit = "pct" if rankings.spread_pct is not None else currency
            spread_disp = (
                format_percent_value(rankings.spread_pct, lang, include_arrow=False)
                if rankings.spread_pct is not None
                else format_currency_value(rankings.spread_abs, currency, lang)
            )
            facts[f"fact.region.{role}.spread"] = MarketBulletinFact(
                fact_id=f"fact.region.{role}.spread",
                section_scope="regional_highlights",
                subject=role_prof.basket_name,
                statistic="regional_cost_spread",
                value=spread_val,
                unit=spread_unit,
                member_ids=tuple(
                    dict.fromkeys((*rankings.maximum_regions, *rankings.minimum_regions))
                ),
                rendered_text=(
                    f"Regional {role_prof.basket_name} spread across "
                    f"{rankings.represented_region_count} region(s): {spread_disp}."
                ),
            )

    mom_candidates = [
        c for c in profile.commodities if c.mom_change_pct is not None
    ]
    if mom_candidates:
        top_mom_abs = max(abs(float(c.mom_change_pct or 0.0)) for c in mom_candidates)
        tied_mom = sorted(
            (
                c
                for c in mom_candidates
                if abs(abs(float(c.mom_change_pct or 0.0)) - top_mom_abs) <= 1e-6
            ),
            key=lambda c: c.commodity_name.lower(),
        )
        lead = tied_mom[0]
        facts["fact.commodity.top_mom_mover"] = MarketBulletinFact(
            fact_id="fact.commodity.top_mom_mover",
            section_scope="commodity_analysis",
            subject=lead.commodity_name,
            statistic="largest_abs_mom_change_pct",
            value=lead.mom_change_pct,
            unit="pct",
            member_ids=tuple(c.commodity_name for c in tied_mom),
            rendered_text=(
                f"Largest absolute MoM commodity move: {', '.join(c.commodity_name for c in tied_mom)} "
                f"({format_percent_value(lead.mom_change_pct, lang, include_arrow=True)})."
            ),
        )

    yoy_candidates = [
        c for c in profile.commodities if c.yoy_change_pct is not None
    ]
    if yoy_candidates:
        top_yoy_abs = max(abs(float(c.yoy_change_pct or 0.0)) for c in yoy_candidates)
        tied_yoy = sorted(
            (
                c
                for c in yoy_candidates
                if abs(abs(float(c.yoy_change_pct or 0.0)) - top_yoy_abs) <= 1e-6
            ),
            key=lambda c: c.commodity_name.lower(),
        )
        lead_yoy = tied_yoy[0]
        facts["fact.commodity.top_yoy_mover"] = MarketBulletinFact(
            fact_id="fact.commodity.top_yoy_mover",
            section_scope="commodity_analysis",
            subject=lead_yoy.commodity_name,
            statistic="largest_abs_yoy_change_pct",
            value=lead_yoy.yoy_change_pct,
            unit="pct",
            member_ids=tuple(c.commodity_name for c in tied_yoy),
            rendered_text=(
                f"Largest absolute YoY commodity move: {', '.join(c.commodity_name for c in tied_yoy)} "
                f"({format_percent_value(lead_yoy.yoy_change_pct, lang, include_arrow=True)})."
            ),
        )

    if profile.top_commodity_movers:
        mover_parts = [
            (
                f"{m.commodity_name} (MoM {format_percent_value(m.mom_change_pct, lang, include_arrow=True)}"
                + (
                    f", YoY {format_percent_value(m.yoy_change_pct, lang, include_arrow=True)}"
                    if m.yoy_change_pct is not None
                    else ""
                )
                + ")"
            )
            for m in profile.top_commodity_movers
        ]
        facts["fact.commodity.top_3_movers"] = MarketBulletinFact(
            fact_id="fact.commodity.top_3_movers",
            section_scope="commodity_analysis",
            subject="top_commodity_movers",
            statistic="top_3_abs_mom_movers",
            value=profile.top_commodity_movers[0].mom_change_pct,
            unit="pct",
            member_ids=tuple(m.commodity_name for m in profile.top_commodity_movers),
            rendered_text=(
                "Top commodity price movers (ranked by |MoM|): "
                + "; ".join(mover_parts)
                + "."
            ),
        )

    for comm in profile.commodities:
        if (
            comm.five_year.available
            and comm.five_year.vs_five_year_mean_pct is not None
            and abs(comm.five_year.vs_five_year_mean_pct) >= 15.0
        ):
            slug = normalized_slug(comm.commodity_name)
            fid = f"fact.commodity.{slug}_{comm.commodity_id}.five_year"
            disclosure_suffix = (
                f" (based on {comm.five_year.disclosure_fraction} prior years)"
                if comm.five_year.disclosure_required
                and comm.five_year.disclosure_fraction
                else ""
            )
            facts[fid] = MarketBulletinFact(
                fact_id=fid,
                section_scope="commodity_analysis",
                subject=comm.commodity_name,
                statistic="vs_five_year_mean_pct",
                value=comm.five_year.vs_five_year_mean_pct,
                unit="pct",
                member_ids=(comm.commodity_name,),
                rendered_text=(
                    f"{comm.commodity_name} vs 5-year same-month average: "
                    f"{format_percent_value(comm.five_year.vs_five_year_mean_pct, lang, include_arrow=True)}"
                    f"{disclosure_suffix}"
                ),
            )

    for module_id in CANONICAL_MODULE_ORDER:
        mod = profile.modules.get(module_id)
        if mod is None or mod.status != "eligible":
            continue
        payload = mod.payload
        if module_id == "exchange_rate":
            rate = payload.get("current_rate")
            if rate is not None:
                rate_disp = format_decimal_value(rate, lang, decimals=2)
                facts["fact.module.exchange_rate.current_rate"] = MarketBulletinFact(
                    fact_id="fact.module.exchange_rate.current_rate",
                    section_scope="exchange_rate",
                    subject=f"{currency}/USD",
                    statistic="current_rate",
                    value=float(rate),
                    unit=f"{currency} per 1 USD",
                    rendered_text=f"Exchange rate ({payload.get('rate_type') or 'official'}): {rate_disp} {currency}/USD",
                )
            mom_fx = payload.get("monthly_change_pct")
            recip_mom = payload.get("reciprocal_mom_pct")
            if mom_fx is not None:
                mom_disp = format_percent_value(mom_fx, lang, include_arrow=False)
                recip_clause = ""
                if recip_mom is not None:
                    recip_val = float(recip_mom)
                    recip_disp = format_percent_value(recip_val, lang, include_arrow=False)
                    if recip_val > 0:
                        recip_clause = f" ({currency} appreciation vs USD: {recip_disp})"
                    elif recip_val < 0:
                        recip_clause = f" ({currency} depreciation vs USD: {recip_disp})"
                    else:
                        recip_clause = f" ({currency} value change vs USD: {recip_disp})"
                facts["fact.module.exchange_rate.mom"] = MarketBulletinFact(
                    fact_id="fact.module.exchange_rate.mom",
                    section_scope="exchange_rate",
                    subject=f"{currency}/USD",
                    statistic="monthly_change_pct",
                    value=float(mom_fx),
                    unit="pct",
                    rendered_text=f"{currency}/USD MoM: {mom_disp}{recip_clause}",
                )
            yoy_fx = payload.get("yearly_change_pct")
            recip_yoy = payload.get("reciprocal_yoy_pct")
            if yoy_fx is not None:
                yoy_disp = format_percent_value(yoy_fx, lang, include_arrow=False)
                recip_clause_yoy = ""
                if recip_yoy is not None:
                    recip_val = float(recip_yoy)
                    recip_disp = format_percent_value(recip_val, lang, include_arrow=False)
                    if recip_val > 0:
                        recip_clause_yoy = f" ({currency} appreciation vs USD: {recip_disp})"
                    elif recip_val < 0:
                        recip_clause_yoy = f" ({currency} depreciation vs USD: {recip_disp})"
                    else:
                        recip_clause_yoy = f" ({currency} value change vs USD: {recip_disp})"
                facts["fact.module.exchange_rate.yoy"] = MarketBulletinFact(
                    fact_id="fact.module.exchange_rate.yoy",
                    section_scope="exchange_rate",
                    subject=f"{currency}/USD",
                    statistic="yearly_change_pct",
                    value=float(yoy_fx),
                    unit="pct",
                    rendered_text=f"{currency}/USD YoY: {yoy_disp}{recip_clause_yoy}",
                )
            spread_pct = payload.get("parallel_spread_pct")
            if spread_pct is not None:
                facts["fact.module.exchange_rate.parallel_spread"] = MarketBulletinFact(
                    fact_id="fact.module.exchange_rate.parallel_spread",
                    section_scope="exchange_rate",
                    subject=f"{currency}/USD parallel spread",
                    statistic="parallel_spread_pct",
                    value=float(spread_pct),
                    unit="pct",
                    rendered_text=(
                        f"Parallel-to-official {currency}/USD spread: "
                        f"{format_percent_value(spread_pct, lang, include_arrow=False)}"
                    ),
                )
        elif module_id in {"fuel_energy", "livestock_animal_products"}:
            series = payload.get("series") or []
            if series and isinstance(series[0], Mapping):
                lead_s = series[0]
                price = lead_s.get("current_price")
                label = str(lead_s.get("label") or module_id)
                unit_lbl = str(lead_s.get("axis_unit") or currency)
                if price is not None:
                    fid = f"fact.module.{module_id}.primary_price"
                    facts[fid] = MarketBulletinFact(
                        fact_id=fid,
                        section_scope=module_id,
                        subject=label,
                        statistic="current_price",
                        value=float(price),
                        unit=unit_lbl,
                        rendered_text=(
                            f"{label}: {format_currency_value(price, currency, lang)} "
                            f"({unit_lbl})"
                        ),
                    )
        elif module_id == "labour_market":
            series = payload.get("series") or []
            if series and isinstance(series[0], Mapping):
                lead_w = series[0]
                wage = lead_w.get("current_wage")
                label = str(lead_w.get("label") or "Daily wage")
                if wage is not None:
                    facts["fact.module.labour_market.primary_wage"] = MarketBulletinFact(
                        fact_id="fact.module.labour_market.primary_wage",
                        section_scope="labour_market",
                        subject=label,
                        statistic="current_wage",
                        value=float(wage),
                        unit=f"{currency}/day",
                        rendered_text=(
                            f"{label}: {format_currency_value(wage, currency, lang)}/day"
                        ),
                    )
            pp = payload.get("purchasing_power")
            if isinstance(pp, Mapping) and pp.get("current_kg") is not None:
                staple = str(pp.get("staple_name") or "staple")
                kg_val = float(pp["current_kg"])
                facts["fact.module.labour_market.purchasing_power"] = MarketBulletinFact(
                    fact_id="fact.module.labour_market.purchasing_power",
                    section_scope="labour_market",
                    subject=f"{staple} purchasing power",
                    statistic="kg_per_daily_wage",
                    value=kg_val,
                    unit=f"kg {staple}/day",
                    rendered_text=(
                        f"Daily wage purchasing power: "
                        f"{format_decimal_value(kg_val, lang, decimals=1)} kg of {staple}"
                    ),
                )
                decomp = pp.get("tot_driver_decomposition")
                if decomp:
                    parts: list[str] = []
                    if pp.get("wage_mom_change_pct") is not None:
                        parts.append(
                            f"wage MoM {format_percent_value(pp['wage_mom_change_pct'], lang, include_arrow=False)}"
                        )
                    if pp.get("staple_mom_change_pct") is not None:
                        parts.append(
                            f"{staple} price MoM {format_percent_value(pp['staple_mom_change_pct'], lang, include_arrow=False)}"
                        )
                    if pp.get("wage_yoy_change_pct") is not None:
                        parts.append(
                            f"wage YoY {format_percent_value(pp['wage_yoy_change_pct'], lang, include_arrow=False)}"
                        )
                    if pp.get("staple_yoy_change_pct") is not None:
                        parts.append(
                            f"{staple} price YoY {format_percent_value(pp['staple_yoy_change_pct'], lang, include_arrow=False)}"
                        )
                    facts["fact.module.labour_market.tot_decomposition"] = MarketBulletinFact(
                        fact_id="fact.module.labour_market.tot_decomposition",
                        section_scope="labour_market",
                        subject=f"{staple} wage-to-staple terms of trade",
                        statistic="tot_driver_decomposition",
                        value=str(decomp),
                        unit="category",
                        rendered_text=(
                            f"Daily wage-to-{staple} terms of trade driver ({decomp}): "
                            + (", ".join(parts) if parts else "no comparable MoM/YoY pair")
                            + "."
                        ),
                    )

    return dict(sorted(facts.items()))


def build_formatted_kpis(
    profile: MarketBulletinAnalysisProfile,
) -> tuple[FormattedKpiItem, ...]:
    """Build localized currency and arrow-prefixed percentage KPI records."""
    lang: ReportLanguage = profile.scope.language
    currency = profile.scope.currency_code
    items: list[FormattedKpiItem] = []

    primary = profile.basket_context.primary
    items.append(
        FormattedKpiItem(
            key="basket:primary",
            label=f"{primary.basket_name} ({primary.role_label})",
            role="primary_basket",
            current_display=primary.statistics.current_cost_display,
            mom_display=format_percent_value(
                primary.statistics.mom_change_pct
                if primary.statistics.mom_complete
                else None,
                lang,
                include_arrow=True,
            ),
            yoy_display=format_percent_value(
                primary.statistics.yoy_change_pct
                if primary.statistics.yoy_complete
                else None,
                lang,
                include_arrow=True,
            ),
            current_raw=primary.statistics.current_cost,
            mom_raw=(
                primary.statistics.mom_change_pct
                if primary.statistics.mom_complete
                else None
            ),
            yoy_raw=(
                primary.statistics.yoy_change_pct
                if primary.statistics.yoy_complete
                else None
            ),
        )
    )

    secondary = profile.basket_context.secondary
    if profile.basket_context.secondary_included and secondary is not None:
        items.append(
            FormattedKpiItem(
                key="basket:secondary",
                label=f"{secondary.basket_name} ({secondary.role_label})",
                role="secondary_basket",
                current_display=secondary.statistics.current_cost_display,
                mom_display=format_percent_value(
                    secondary.statistics.mom_change_pct
                    if secondary.statistics.mom_complete
                    else None,
                    lang,
                    include_arrow=True,
                ),
                yoy_display=format_percent_value(
                    secondary.statistics.yoy_change_pct
                    if secondary.statistics.yoy_complete
                    else None,
                    lang,
                    include_arrow=True,
                ),
                current_raw=secondary.statistics.current_cost,
                mom_raw=(
                    secondary.statistics.mom_change_pct
                    if secondary.statistics.mom_complete
                    else None
                ),
                yoy_raw=(
                    secondary.statistics.yoy_change_pct
                    if secondary.statistics.yoy_complete
                    else None
                ),
            )
        )

    for comm in profile.commodities:
        lbl = f"{comm.commodity_name} ({comm.unit})" if comm.unit else comm.commodity_name
        items.append(
            FormattedKpiItem(
                key=f"commodity:{comm.commodity_id}",
                label=lbl,
                role="commodity",
                current_display=(
                    format_currency_value(comm.current_price, currency, lang)
                    if comm.current_price is not None
                    else "N/A"
                ),
                mom_display=format_percent_value(
                    comm.mom_change_pct, lang, include_arrow=True
                ),
                yoy_display=format_percent_value(
                    comm.yoy_change_pct, lang, include_arrow=True
                ),
                current_raw=comm.current_price,
                mom_raw=comm.mom_change_pct,
                yoy_raw=comm.yoy_change_pct,
            )
        )

    for module_id in CANONICAL_MODULE_ORDER:
        mod = profile.modules.get(module_id)
        if mod is None or mod.status != "eligible":
            continue
        payload = mod.payload
        if module_id == "exchange_rate":
            rate = payload.get("current_rate")
            mom_fx = payload.get("monthly_change_pct")
            yoy_fx = payload.get("yearly_change_pct")
            items.append(
                FormattedKpiItem(
                    key="module:exchange_rate",
                    label=f"{mod.section_title} ({currency}/USD)",
                    role="module",
                    current_display=(
                        f"{format_decimal_value(rate, lang, decimals=2)} {currency}/USD"
                        if rate is not None
                        else "N/A"
                    ),
                    mom_display=format_percent_value(mom_fx, lang, include_arrow=False),
                    yoy_display=format_percent_value(yoy_fx, lang, include_arrow=False),
                    current_raw=float(rate) if rate is not None else None,
                    mom_raw=float(mom_fx) if mom_fx is not None else None,
                    yoy_raw=float(yoy_fx) if yoy_fx is not None else None,
                )
            )
        elif module_id == "fuel_energy":
            for entry in payload.get("series") or []:
                if not isinstance(entry, Mapping):
                    continue
                price = entry.get("current_price")
                mom_v = entry.get("mom_change_pct")
                yoy_v = entry.get("yoy_change_pct")
                items.append(
                    FormattedKpiItem(
                        key=f"module:fuel_energy:{entry.get('kind')}",
                        label=f"{entry.get('label')} ({entry.get('axis_unit')})",
                        role="module",
                        current_display=(
                            format_currency_value(price, currency, lang)
                            if price is not None
                            else "N/A"
                        ),
                        mom_display=format_percent_value(mom_v, lang, include_arrow=True),
                        yoy_display=format_percent_value(yoy_v, lang, include_arrow=True),
                        current_raw=float(price) if price is not None else None,
                        mom_raw=float(mom_v) if mom_v is not None else None,
                        yoy_raw=float(yoy_v) if yoy_v is not None else None,
                    )
                )
        elif module_id == "livestock_animal_products":
            for entry in payload.get("series") or []:
                if not isinstance(entry, Mapping):
                    continue
                price = entry.get("current_price")
                mom_v = entry.get("mom_change_pct")
                yoy_v = entry.get("yoy_change_pct")
                items.append(
                    FormattedKpiItem(
                        key=f"module:livestock:{entry.get('commodity_id')}",
                        label=f"{entry.get('label')} ({entry.get('axis_unit')})",
                        role="module",
                        current_display=(
                            format_currency_value(price, currency, lang)
                            if price is not None
                            else "N/A"
                        ),
                        mom_display=format_percent_value(mom_v, lang, include_arrow=True),
                        yoy_display=format_percent_value(yoy_v, lang, include_arrow=True),
                        current_raw=float(price) if price is not None else None,
                        mom_raw=float(mom_v) if mom_v is not None else None,
                        yoy_raw=float(yoy_v) if yoy_v is not None else None,
                    )
                )
        elif module_id == "labour_market":
            for entry in payload.get("series") or []:
                if not isinstance(entry, Mapping):
                    continue
                wage = entry.get("current_wage")
                mom_v = entry.get("mom_change_pct")
                yoy_v = entry.get("yoy_change_pct")
                items.append(
                    FormattedKpiItem(
                        key=f"module:labour:{entry.get('kind')}",
                        label=f"{entry.get('label')} ({entry.get('axis_unit')})",
                        role="module",
                        current_display=(
                            format_currency_value(wage, currency, lang)
                            if wage is not None
                            else "N/A"
                        ),
                        mom_display=format_percent_value(mom_v, lang, include_arrow=True),
                        yoy_display=format_percent_value(yoy_v, lang, include_arrow=True),
                        current_raw=float(wage) if wage is not None else None,
                        mom_raw=float(mom_v) if mom_v is not None else None,
                        yoy_raw=float(yoy_v) if yoy_v is not None else None,
                    )
                )
            pp = payload.get("purchasing_power")
            if isinstance(pp, Mapping) and pp.get("current_kg") is not None:
                kg = float(pp["current_kg"])
                mom_pp = pp.get("mom_change_pct")
                yoy_pp = pp.get("yoy_change_pct")
                staple = str(pp.get("staple_name") or "staple")
                items.append(
                    FormattedKpiItem(
                        key="module:labour:purchasing_power",
                        label=str(pp.get("label") or f"{staple} purchasing power"),
                        role="module",
                        current_display=f"{format_decimal_value(kg, lang, decimals=1)} kg",
                        mom_display=format_percent_value(mom_pp, lang, include_arrow=True),
                        yoy_display=format_percent_value(yoy_pp, lang, include_arrow=True),
                        current_raw=kg,
                        mom_raw=float(mom_pp) if mom_pp is not None else None,
                        yoy_raw=float(yoy_pp) if yoy_pp is not None else None,
                    )
                )

    return tuple(items)


def compute_analytical_constraints_sha256(
    profile: MarketBulletinAnalysisProfile | Mapping[str, Any],
) -> str:
    """Compute canonical SHA-256 over the authoritative quantitative constraints."""
    raw = (
        profile.model_dump(mode="json")
        if isinstance(profile, MarketBulletinAnalysisProfile)
        else dict(profile)
    )
    constraint_envelope = {
        "analysis_version": raw.get("analysis_version"),
        "workflow_revision": raw.get("workflow_revision"),
        "scope_sha256": raw.get("scope_sha256"),
        "scope": raw.get("scope"),
        "overall_trajectory": raw.get("overall_trajectory"),
        "trajectory_rationale": raw.get("trajectory_rationale"),
        "basket_context": raw.get("basket_context"),
        "commodities": raw.get("commodities"),
        "categories": raw.get("categories"),
        "modules": raw.get("modules"),
        "terminology_thresholds": raw.get("terminology_thresholds"),
        "terminology_authorizations": raw.get("terminology_authorizations"),
        "analytical_facts": raw.get("analytical_facts"),
        "formatted_kpis": raw.get("formatted_kpis"),
    }
    return canonical_sha256(constraint_envelope)


def compute_unit_constraints_sha256(unit_constraints: Mapping[str, Any]) -> str:
    """Compute canonical SHA-256 over a single review unit's quantitative constraints."""
    return canonical_sha256(dict(unit_constraints))


def enrich_analysis_profile(
    profile: MarketBulletinAnalysisProfile,
) -> MarketBulletinAnalysisProfile:
    """Attach deterministic facts, formatted KPIs, and `analytical_constraints_sha256`."""
    facts = compute_deterministic_facts(profile)
    kpis = build_formatted_kpis(profile)
    enriched = profile.model_copy(
        update={
            "analytical_facts": facts,
            "formatted_kpis": kpis,
        }
    )
    digest = compute_analytical_constraints_sha256(enriched)
    return enriched.model_copy(update={"analytical_constraints_sha256": digest})


_EN_COUNT_UNIT_PLURALS: dict[str, str] = {
    "piece": "pieces",
    "egg": "eggs",
    "bottle": "bottles",
    "loaf": "loaves",
    "packet": "packets",
    "bunch": "bunches",
    "can": "cans",
    "bar": "bars",
    "tablet": "tablets",
}


def _clean_component_unit(unit: str, quantity: float, language: ReportLanguage) -> str:
    cleaned = re.sub(r"^1\s+(?=[A-Za-zÀ-ÿ])", "", (unit or "").strip())
    if language == "en" and abs(float(quantity) - 1.0) > 1e-6:
        plural = _EN_COUNT_UNIT_PLURALS.get(cleaned.casefold())
        if plural is not None:
            cleaned = plural
    return cleaned


def _format_component_label(
    quantity: float, unit: str, commodity_name: str, language: ReportLanguage
) -> str:
    if language == "en":
        qty_str = f"{float(quantity):g}"
    else:
        qty_str = (
            format_decimal_value(quantity, language, decimals=2)
            .rstrip("0")
            .rstrip(",.")
        )
    cleaned_unit = _clean_component_unit(unit, quantity, language)
    parts = [qty_str, cleaned_unit, commodity_name.strip()]
    return " ".join(p for p in parts if p)


def build_basket_definitions_table(
    profile: MarketBulletinAnalysisProfile,
) -> BasketDefinitionsTable:
    """Build the localized (`en`/`fr`/`es`) `basket_definitions_table` contract."""
    lang: ReportLanguage = profile.scope.language
    columns = ("basket", "description", "scope", "composition")
    headers = {col: t(lang, f"basket.table.header.{col}") for col in columns}
    display_headers = tuple(headers[col] for col in columns)

    role_profiles: list[BasketRoleProfile] = [profile.basket_context.primary]
    if (
        profile.basket_context.secondary_included
        and profile.basket_context.secondary is not None
    ):
        role_profiles.append(profile.basket_context.secondary)

    rows: list[BasketDefinitionsTableRow] = []
    display_rows: list[tuple[str, ...]] = []

    for role_prof in role_profiles:
        ordered_comps = sorted(
            role_prof.components, key=lambda c: (c.sort_order, c.commodity_id)
        )
        regions = (
            role_prof.configured_regions
            if role_prof.configured_regions
            else role_prof.applicable_regions
        )
        if role_prof.scope_type == "national":
            scope_label = t(lang, "basket.scope.national")
        elif regions:
            scope_label = t(
                lang,
                "basket.scope.selected_regions_named",
                regions=", ".join(regions),
            )
        else:
            scope_label = t(lang, "basket.scope.selected_regions")

        comp_dicts = tuple(
            {
                "commodity_id": comp.commodity_id,
                "commodity_name": comp.commodity_name,
                "unit_id": comp.unit_id,
                "unit": comp.unit,
                "quantity": comp.quantity,
                "note": comp.note,
                "sort_order": comp.sort_order,
            }
            for comp in ordered_comps
        )
        composition = "; ".join(
            _format_component_label(comp.quantity, comp.unit, comp.commodity_name, lang)
            for comp in ordered_comps
        )
        desc = (role_prof.short_description or "").strip()
        display = {
            "basket": f"{role_prof.basket_name} ({role_prof.role_label})",
            "description": desc,
            "scope": scope_label,
            "composition": composition,
        }
        rows.append(
            BasketDefinitionsTableRow(
                basket_role=role_prof.role,
                role_label=role_prof.role_label,
                basket_name=role_prof.basket_name,
                short_description=desc,
                scope_type=role_prof.scope_type,
                scope_label=scope_label,
                regions=regions,
                components=comp_dicts,
                basket_version_id=role_prof.basket_version_id,
                version_number=role_prof.version_number,
                display=display,
            )
        )
        display_rows.append(tuple(display[col] for col in columns))

    return BasketDefinitionsTable(
        language=lang,
        columns=columns,
        headers=headers,
        display_headers=display_headers,
        rows=tuple(rows),
        display_rows=tuple(display_rows),
    )


def _currency_axis_label(kind: str, currency_code: str, language: ReportLanguage) -> str:
    label = t(language, f"chart.axis.{kind}")
    return t(language, "chart.axis.currency", label=label, currency=currency_code)


def _chunk(items: Sequence[Any], size: int) -> list[list[Any]]:
    step = max(int(size), 1)
    return [list(items[i : i + step]) for i in range(0, len(items), step)]


def _history_frame_from_dataset(
    dataset: FrozenMarketDataset | None,
    profile: MarketBulletinAnalysisProfile,
) -> pd.DataFrame:
    if dataset is None or not dataset.history_price_rows:
        return pd.DataFrame()
    scope = profile.scope
    target_ts = pd.Timestamp(f"{scope.time_period}-01").to_period("M").to_timestamp()
    history_start = target_ts - pd.DateOffset(months=CHART_HISTORY_MONTHS - 1)
    history_index = pd.date_range(start=history_start, end=target_ts, freq="MS")

    name_by_id = {
        int(c["id"]): str(c["name"])
        for c in dataset.commodity_catalog
        if c.get("id") is not None and c.get("name")
    }
    for comp in profile.basket_context.primary.components:
        name_by_id.setdefault(comp.commodity_id, comp.commodity_name)
    if profile.basket_context.secondary is not None:
        for comp in profile.basket_context.secondary.components:
            name_by_id.setdefault(comp.commodity_id, comp.commodity_name)

    df_hist = filter_frame_to_report_currency(
        price_rows_to_report_frame(
            dataset.history_price_rows,
            canonical_country=scope.country,
            iso3=scope.iso3,
            name_by_id=name_by_id,
            price_type_mode="retail_only",
        ),
        currency_code=scope.currency_code,
        currency_name=scope.currency_name,
    )
    if df_hist.empty:
        return pd.DataFrame()

    preferred_units: dict[int, tuple[int | None, str]] = {}
    for comp in profile.basket_context.primary.components:
        if comp.unit_id is not None or comp.unit:
            preferred_units.setdefault(comp.commodity_id, (comp.unit_id, comp.unit))
    if profile.basket_context.secondary is not None:
        for comp in profile.basket_context.secondary.components:
            if comp.unit_id is not None or comp.unit:
                preferred_units.setdefault(comp.commodity_id, (comp.unit_id, comp.unit))

    working = normalize_frame_commodity_units(
        df_hist,
        preferred_unit_by_id=preferred_units,
        unit_conversions=dataset.unit_conversions,
        unit_names_by_id=dataset.unit_names_by_id,
    )
    if working.empty:
        return pd.DataFrame()
    working["Month"] = working["Price Date"].dt.to_period("M").dt.to_timestamp()
    pivot = (
        working.pivot_table(
            index="Month", columns="Commodity", values="Price", aggfunc="mean"
        )
        .reindex(history_index)
        .round(2)
    )
    pivot.index.name = "Date"

    hist_specs = [
        BasketCalculationSpec.from_snapshot(
            dataset.primary_basket.model_dump(mode="json")
        )
    ]
    if (
        profile.basket_context.secondary_included
        and dataset.secondary_basket is not None
    ):
        hist_specs.append(
            BasketCalculationSpec.from_snapshot(
                dataset.secondary_basket.model_dump(mode="json")
            )
        )

    hist_calc = calculate_basket_series(
        df_hist,
        hist_specs,
        full_date_index=history_index,
        run_regions=list(scope.admin1_regions),
        available_regions=list(scope.available_regions or scope.admin1_regions),
        unit_conversions=dataset.unit_conversions,
        unit_names_by_id=dataset.unit_names_by_id,
    )
    if profile.basket_context.primary.scope_type == "national":
        pivot, _ = apply_primary_food_basket_aliases(
            pivot,
            pd.DataFrame(columns=["Date", "Region", "FoodBasket"]),
            hist_calc,
        )

    role_profiles_hist: list[BasketRoleProfile] = [profile.basket_context.primary]
    if (
        profile.basket_context.secondary_included
        and profile.basket_context.secondary is not None
    ):
        role_profiles_hist.append(profile.basket_context.secondary)

    for role_prof in role_profiles_hist:
        col_key = f"__Basket_{role_prof.role}"
        if role_prof.scope_type == "national":
            nat_df = hist_calc.national
            if not nat_df.empty:
                sub = nat_df[
                    (nat_df["BasketRole"] == role_prof.role) & (nat_df["Complete"])
                ].copy()
                if not sub.empty:
                    sub["Date"] = pd.to_datetime(sub["Date"])
                    ser = (
                        sub.set_index("Date")["Cost"]
                        .astype(float)
                        .reindex(history_index)
                    )
                    pivot[col_key] = ser.round(2)
                    if role_prof.role == "primary" and "FoodBasket" not in pivot.columns:
                        pivot["FoodBasket"] = ser.round(2)
        else:
            reg_df = hist_calc.regional
            if not reg_df.empty:
                sub = reg_df[
                    (reg_df["BasketRole"] == role_prof.role) & (reg_df["Complete"])
                ].copy()
                if not sub.empty:
                    sub["Date"] = pd.to_datetime(sub["Date"])
                    ser = (
                        sub.groupby("Date")["Cost"]
                        .mean()
                        .astype(float)
                        .reindex(history_index)
                    )
                    pivot[col_key] = ser.round(2)
    return pivot


def _history_overlay_map(
    history_df: pd.DataFrame,
    column_name: str,
    months: Sequence[str],
    *,
    min_obs: int,
) -> dict[str, dict[str, float]]:
    if history_df.empty or column_name not in history_df.columns or not months:
        return {}
    series = pd.to_numeric(history_df[column_name], errors="coerce").dropna()
    if series.empty:
        return {}

    band: dict[str, dict[str, float]] = {}
    for month_str in months:
        ts = pd.Timestamp(f"{month_str}-01")
        window_start = ts - pd.DateOffset(years=5)
        same_month = series[
            (series.index < ts)
            & (series.index >= window_start)
            & (series.index.month == ts.month)
        ].dropna()
        if len(same_month) < min_obs:
            continue
        band[month_str] = {
            "mean": round(float(same_month.mean()), 2),
            "min": round(float(same_month.min()), 2),
            "max": round(float(same_month.max()), 2),
        }
    return band if len(band) >= 3 else {}


def build_figure_jobs(
    profile: MarketBulletinAnalysisProfile,
    dataset: FrozenMarketDataset | None = None,
    *,
    session_id: UUID | None = None,
    config: MBAnalysisConfig | None = None,
) -> tuple[list[FigureJobSpec], list[PreparedFigure]]:
    """Build self-contained chart specs (`figure_jobs.json`) and initial `PreparedFigure` records."""
    cfg = config or MBAnalysisConfig()
    scope = profile.scope
    lang: ReportLanguage = scope.language
    currency = scope.currency_code
    country = scope.country
    period = scope.time_period
    period_label = format_month_label(period, lang)
    history_df = _history_frame_from_dataset(dataset, profile)

    jobs: list[FigureJobSpec] = []

    def _unit_ids_for(section_ids: Sequence[str]) -> tuple[UUID, ...]:
        if session_id is None:
            return ()
        eligible_mods = set(scope.eligible_modules)
        valid_sections = {
            "commodity_analysis",
            "regional_highlights",
            "market_overview",
            "highlights",
            *eligible_mods,
        }
        return tuple(
            unit_uuid(session_id, sec)
            for sec in section_ids
            if sec in valid_sections
        )

    # 1. Food Basket Trend (primary + optional secondary)
    role_profiles: list[BasketRoleProfile] = [profile.basket_context.primary]
    if (
        profile.basket_context.secondary_included
        and profile.basket_context.secondary is not None
    ):
        role_profiles.append(profile.basket_context.secondary)

    for role_prof in role_profiles:
        fig_id = f"food_basket_trend_{role_prof.role}"
        sec_ids = ("market_overview", "highlights")
        y_axis = _currency_axis_label("cost", currency, lang)
        title = t(
            lang,
            "chart.title.basket_trend_role",
            basket=role_prof.basket_name,
            scope=role_prof.scope_label,
            country=country,
        )
        caption = t(
            lang,
            "figure.basket_trend_role",
            basket=role_prof.basket_name,
            scope=role_prof.scope_label,
        )

        if role_prof.scope_type == "national":
            nat_rows = [
                row
                for row in profile.basket_series_national
                if row.get("BasketRole") == role_prof.role
            ]
            series_map = {
                str(row["Date"])[:7]: (
                    round(float(row["Cost"]), 2)
                    if row.get("Complete") and row.get("Cost") is not None
                    else None
                )
                for row in sorted(nat_rows, key=lambda r: str(r.get("Date") or ""))
                if row.get("Date")
            }
            lines = (
                [{"label": role_prof.basket_name, "points": series_map}]
                if any(v is not None for v in series_map.values())
                else []
            )
            basket_col = (
                f"__Basket_{role_prof.role}"
                if f"__Basket_{role_prof.role}" in history_df.columns
                else ("FoodBasket" if role_prof.role == "primary" else "")
            )
            overlay = (
                _history_overlay_map(
                    history_df,
                    basket_col,
                    list(series_map.keys()),
                    min_obs=cfg.five_year_min_observations,
                )
                if basket_col and lines
                else {}
            )
        else:
            reg_rows = [
                row
                for row in profile.basket_series_regional
                if row.get("BasketRole") == role_prof.role
            ]
            lines = []
            for reg in role_prof.applicable_regions:
                r_points = {
                    str(row["Date"])[:7]: (
                        round(float(row["Cost"]), 2)
                        if row.get("Complete") and row.get("Cost") is not None
                        else None
                    )
                    for row in sorted(reg_rows, key=lambda r: str(r.get("Date") or ""))
                    if row.get("Region") == reg and row.get("Date")
                }
                if any(v is not None for v in r_points.values()):
                    lines.append({"label": f"{role_prof.basket_name} - {reg}", "points": r_points})
            basket_col = f"__Basket_{role_prof.role}"
            overlay = (
                _history_overlay_map(
                    history_df,
                    basket_col,
                    list(lines[0]["points"].keys()),
                    min_obs=cfg.five_year_min_observations,
                )
                if len(lines) == 1 and basket_col in history_df.columns
                else {}
            )

        if lines:
            jobs.append(
                FigureJobSpec(
                    figure_id=fig_id,
                    kind="food_basket_trend",
                    status="ready_to_render",
                    section_ids=sec_ids,
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=title,
                    caption=caption,
                    y_axis_label=y_axis,
                    data={
                        "basket_role": role_prof.role,
                        "basket_version_id": role_prof.basket_version_id,
                        "basket_name": role_prof.basket_name,
                        "scope_type": role_prof.scope_type,
                        "scope_label": role_prof.scope_label,
                        "lines": lines,
                        "five_year_band": overlay,
                    },
                )
            )
        else:
            jobs.append(
                FigureJobSpec(
                    figure_id=fig_id,
                    kind="food_basket_trend",
                    status="not_applicable",
                    section_ids=sec_ids,
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=title,
                    caption=caption,
                    y_axis_label=y_axis,
                    reason=t(
                        lang,
                        "figure.reason.no_basket_observations",
                        basket=role_prof.basket_name,
                    ),
                )
            )

    # 2. Grouped Commodity Price Trends
    grouped_comms: dict[str, list[Any]] = {}
    for comm in profile.commodities:
        if any(v is not None for v in comm.monthly_series.values()):
            grouped_comms.setdefault(comm.category, []).append(comm)

    ordered_cats = [
        *[c for c in COMMODITY_CATEGORY_ORDER if c in grouped_comms],
        *sorted(c for c in grouped_comms if c not in COMMODITY_CATEGORY_ORDER),
    ]
    for cat in ordered_cats:
        cat_items = sorted(
            grouped_comms[cat],
            key=lambda c: (-c.importance_score, c.commodity_name.lower()),
        )
        pages = _chunk(cat_items, cfg.commodity_chart_max_lines)
        cat_slug = normalized_slug(cat)
        try:
            loc_cat = t(lang, f"commodity_category.{cat_slug}")
        except KeyError:
            loc_cat = cat

        for page_idx, page_items in enumerate(pages, start=1):
            suffix = (
                loc_cat
                if len(pages) <= 1
                else t(
                    lang,
                    "chart.page_suffix",
                    category=loc_cat,
                    page_idx=page_idx,
                    page_count=len(pages),
                )
            )
            title = t(
                lang,
                "chart.title.commodity",
                country=country,
                title_suffix=suffix,
            )
            fig_id = f"commodity_trends_{cat_slug}_p{page_idx}"
            overlay = {}
            if len(page_items) == 1:
                only = page_items[0]
                overlay = _history_overlay_map(
                    history_df,
                    only.commodity_name,
                    list(only.monthly_series.keys()),
                    min_obs=cfg.five_year_min_observations,
                )
            jobs.append(
                FigureJobSpec(
                    figure_id=fig_id,
                    kind="commodity_trends",
                    status="ready_to_render",
                    section_ids=("commodity_analysis",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=title,
                    caption=title,
                    y_axis_label=_currency_axis_label("price", currency, lang),
                    data={
                        "category": cat,
                        "localized_category": loc_cat,
                        "page_index": page_idx,
                        "page_count": len(pages),
                        "lines": [
                            {
                                "commodity_id": item.commodity_id,
                                "label": item.commodity_name,
                                "unit": item.unit,
                                "points": dict(item.monthly_series),
                            }
                            for item in page_items
                        ],
                        "five_year_band": overlay,
                    },
                )
            )

    # 3. Regional Comparison Bar Charts
    for role_prof in role_profiles:
        fig_id = f"regional_comparison_{role_prof.role}"
        title = t(
            lang,
            "chart.title.basket_regional_role",
            basket=role_prof.basket_name,
            scope=role_prof.scope_label,
            period=period_label,
        )
        caption = t(
            lang,
            "figure.basket_regional_role",
            basket=role_prof.basket_name,
            scope=role_prof.scope_label,
            period=period_label,
        )
        y_axis = _currency_axis_label("cost", currency, lang)
        rankings = role_prof.regional_rankings
        if rankings is not None and rankings.represented_region_count >= 1:
            bars = [
                {
                    "region": entry.region,
                    "cost": entry.cost,
                    "cost_display": entry.cost_display,
                    "rank_highest_first": entry.rank_highest_first,
                    "rank_lowest_first": entry.rank_lowest_first,
                }
                for entry in rankings.ordered_regions_highest_first
            ]
            jobs.append(
                FigureJobSpec(
                    figure_id=fig_id,
                    kind="regional_comparison",
                    status="ready_to_render",
                    section_ids=("regional_highlights",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=title,
                    caption=caption,
                    x_axis_label=y_axis,
                    y_axis_label=y_axis,
                    data={
                        "basket_role": role_prof.role,
                        "basket_version_id": role_prof.basket_version_id,
                        "basket_name": role_prof.basket_name,
                        "scope_type": role_prof.scope_type,
                        "scope_label": role_prof.scope_label,
                        "bars": bars,
                    },
                )
            )
        else:
            jobs.append(
                FigureJobSpec(
                    figure_id=fig_id,
                    kind="regional_comparison",
                    status="not_applicable",
                    section_ids=("regional_highlights",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=title,
                    caption=caption,
                    x_axis_label=y_axis,
                    y_axis_label=y_axis,
                    reason=t(
                        lang,
                        "figure.reason.no_regional_coverage",
                        basket=role_prof.basket_name,
                        period=period,
                    ),
                )
            )

    # 4. Exchange Rate & Optional Module Charts
    fx_mod = profile.modules.get("exchange_rate")
    if fx_mod is not None and fx_mod.requested:
        fx_title = t(lang, "chart.title.exchange_rate", country=country)
        fx_axis = t(lang, "chart.axis.fx", currency=currency)
        monthly_fx = fx_mod.payload.get("monthly_series") or {}
        off_pts = dict(monthly_fx.get("official") or {})
        unoff_pts = dict(monthly_fx.get("unofficial") or {})
        fx_lines: list[dict[str, Any]] = []
        if any(v is not None for v in off_pts.values()):
            fx_lines.append(
                {"series_key": "official", "label": t(lang, "chart.label.official"), "points": off_pts}
            )
        if any(v is not None for v in unoff_pts.values()):
            fx_lines.append(
                {"series_key": "unofficial", "label": t(lang, "chart.label.unofficial"), "points": unoff_pts}
            )
        if fx_mod.status == "eligible" and fx_lines:
            jobs.append(
                FigureJobSpec(
                    figure_id="exchange_rate_trend",
                    kind="exchange_rate_trend",
                    status="ready_to_render",
                    section_ids=("exchange_rate",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=fx_title,
                    caption=fx_title,
                    y_axis_label=fx_axis,
                    data={
                        "source": fx_mod.source,
                        "rate_type": fx_mod.payload.get("rate_type"),
                        "lines": fx_lines,
                    },
                )
            )
        else:
            jobs.append(
                FigureJobSpec(
                    figure_id="exchange_rate_trend",
                    kind="exchange_rate_trend",
                    status="not_applicable",
                    section_ids=("exchange_rate",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=fx_title,
                    caption=fx_title,
                    y_axis_label=fx_axis,
                    reason=fx_mod.limitation or t(lang, "figure.reason.no_fx_series"),
                )
            )

    fuel_mod = profile.modules.get("fuel_energy")
    if fuel_mod is not None and fuel_mod.requested:
        fuel_title = t(lang, "chart.title.fuel", country=country)
        fuel_cap = t(lang, "figure.fuel_prices")
        fuel_series = fuel_mod.payload.get("series") or []
        lead_fuel_axis = (
            str(fuel_series[0].get("axis_unit") or "").strip()
            if fuel_series and isinstance(fuel_series[0], Mapping)
            else ""
        )
        fuel_axis = (
            localize_axis_label(lead_fuel_axis, lang)
            if lead_fuel_axis
            else t(lang, "chart.axis.fuel", currency=currency)
        )
        if fuel_mod.status == "eligible" and fuel_series:
            jobs.append(
                FigureJobSpec(
                    figure_id="fuel_prices",
                    kind="fuel_prices",
                    status="ready_to_render",
                    section_ids=("fuel_energy",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=fuel_title,
                    caption=fuel_cap,
                    y_axis_label=fuel_axis,
                    data={
                        "lines": [
                            {
                                "kind": s["kind"],
                                "label": s["label"],
                                "points": dict(s["monthly_series"]),
                            }
                            for s in fuel_mod.payload["series"]
                        ]
                    },
                )
            )
        else:
            jobs.append(
                FigureJobSpec(
                    figure_id="fuel_prices",
                    kind="fuel_prices",
                    status="not_applicable",
                    section_ids=("fuel_energy",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=fuel_title,
                    caption=fuel_cap,
                    y_axis_label=fuel_axis,
                    reason=fuel_mod.limitation or t(lang, "figure.reason.no_fuel_series"),
                )
            )

    live_mod = profile.modules.get("livestock_animal_products")
    if live_mod is not None and live_mod.requested:
        live_title = t(lang, "chart.title.livestock", country=country)
        live_cap = t(lang, "figure.livestock_animal_products")
        chart_cfg = live_mod.payload.get("chart") or {}
        live_axis = localize_axis_label(
            chart_cfg.get("axis_label") or f"{currency}/unit", lang
        )
        if live_mod.status == "eligible" and live_mod.payload.get("series"):
            jobs.append(
                FigureJobSpec(
                    figure_id="livestock_animal_products",
                    kind="livestock_animal_products",
                    status="ready_to_render",
                    section_ids=("livestock_animal_products",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=live_title,
                    caption=live_cap,
                    y_axis_label=live_axis,
                    data={
                        "mode": chart_cfg.get("mode", "absolute"),
                        "chart": chart_cfg,
                        "series": list(live_mod.payload["series"]),
                    },
                )
            )
        else:
            jobs.append(
                FigureJobSpec(
                    figure_id="livestock_animal_products",
                    kind="livestock_animal_products",
                    status="not_applicable",
                    section_ids=("livestock_animal_products",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=live_title,
                    caption=live_cap,
                    y_axis_label=live_axis,
                    reason=live_mod.limitation or t(lang, "figure.reason.no_livestock_series"),
                )
            )

    lab_mod = profile.modules.get("labour_market")
    if lab_mod is not None and lab_mod.requested:
        lab_title = t(lang, "chart.title.labour", country=country)
        lab_cap = t(lang, "figure.labour_market")
        lab_chart = lab_mod.payload.get("chart") or {}
        lab_axis = localize_axis_label(
            lab_chart.get("axis_label") or f"{currency}/day", lang
        )
        if lab_mod.status == "eligible" and lab_mod.payload.get("series"):
            jobs.append(
                FigureJobSpec(
                    figure_id="labour_market",
                    kind="labour_market",
                    status="ready_to_render",
                    section_ids=("labour_market",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=lab_title,
                    caption=lab_cap,
                    y_axis_label=lab_axis,
                    data={
                        "mode": lab_chart.get("mode", "nominal_wage"),
                        "chart": lab_chart,
                        "series": list(lab_mod.payload["series"]),
                        "purchasing_power": lab_mod.payload.get("purchasing_power"),
                    },
                )
            )
        else:
            jobs.append(
                FigureJobSpec(
                    figure_id="labour_market",
                    kind="labour_market",
                    status="not_applicable",
                    section_ids=("labour_market",),
                    language=lang,
                    country=country,
                    time_period=period,
                    currency_code=currency,
                    title=lab_title,
                    caption=lab_cap,
                    y_axis_label=lab_axis,
                    reason=lab_mod.limitation or t(lang, "figure.reason.no_labour_series"),
                )
            )

    prepared = [
        PreparedFigure(
            figure_id=job.figure_id,
            status="pending" if job.status == "ready_to_render" else "not_applicable",
            section_ids=job.section_ids,
            unit_ids=_unit_ids_for(job.section_ids),
            units=job.y_axis_label,
            coverage={
                "kind": job.kind,
                "time_period": job.time_period,
                "line_count": len(job.data.get("lines") or job.data.get("bars") or job.data.get("series") or []),
            },
            reason=job.reason,
        )
        for job in jobs
    ]
    return jobs, prepared


def plan_review_units(
    profile: MarketBulletinAnalysisProfile,
    *,
    session_id: UUID | None = None,
    figure_jobs: Sequence[FigureJobSpec] | None = None,
) -> tuple[PlannedUnitDescriptor, ...]:
    """Plan the bottom-up Market Bulletin HITL drafting queue and final document order."""
    lang: ReportLanguage = profile.scope.language
    jobs = list(figure_jobs) if figure_jobs is not None else build_figure_jobs(profile)[0]

    def _figs_for(section_id: str) -> tuple[str, ...]:
        return tuple(
            job.figure_id
            for job in jobs
            if job.status == "ready_to_render" and section_id in job.section_ids
        )

    eligible_modules = [
        mod_id
        for mod_id in CANONICAL_MODULE_ORDER
        if profile.modules.get(mod_id) is not None
        and profile.modules[mod_id].status == "eligible"
    ]

    units: list[PlannedUnitDescriptor] = [
        PlannedUnitDescriptor(
            section_id="commodity_analysis",
            unit_id=unit_uuid(session_id, "commodity_analysis") if session_id else None,
            kind="commodity_analysis",
            title=t(lang, "section.COMMODITY_ANALYSIS"),
            drafting_position=0,
            document_position=2,
            figure_ids=_figs_for("commodity_analysis"),
            upstream_section_ids=(),
            scope_instructions=(
                "Analyze commodity-level price movements grouped by category using locked MoM, YoY, and 5-year facts.",
            ),
        ),
        PlannedUnitDescriptor(
            section_id="regional_highlights",
            unit_id=unit_uuid(session_id, "regional_highlights") if session_id else None,
            kind="regional_highlights",
            title=t(lang, "section.REGIONAL_HIGHLIGHTS"),
            drafting_position=1,
            document_position=3,
            figure_ids=_figs_for("regional_highlights"),
            upstream_section_ids=(),
            scope_instructions=(
                "Summarize sub-national Admin1 basket cost variations and regional rankings without violating basket comparison rules.",
            ),
        ),
    ]

    for offset, mod_id in enumerate(eligible_modules):
        units.append(
            PlannedUnitDescriptor(
                section_id=mod_id,
                unit_id=unit_uuid(session_id, mod_id) if session_id else None,
                kind=mod_id,
                title=t(lang, f"module.{mod_id}"),
                module_id=mod_id,
                drafting_position=2 + offset,
                document_position=4 + offset,
                figure_ids=_figs_for(mod_id),
                upstream_section_ids=(),
                scope_instructions=(
                    profile.modules[mod_id].basket_relevance.rule,
                ),
            )
        )

    upstream_for_overview = (
        "commodity_analysis",
        "regional_highlights",
        *eligible_modules,
    )
    overview_pos = 2 + len(eligible_modules)
    units.append(
        PlannedUnitDescriptor(
            section_id="market_overview",
            unit_id=unit_uuid(session_id, "market_overview") if session_id else None,
            kind="market_overview",
            title=t(lang, "section.MARKET_OVERVIEW"),
            drafting_position=overview_pos,
            document_position=1,
            figure_ids=_figs_for("market_overview"),
            upstream_section_ids=upstream_for_overview,
            scope_instructions=(
                profile.basket_context.comparison_policy.absolute_cost_rule,
            ),
        )
    )
    units.append(
        PlannedUnitDescriptor(
            section_id="highlights",
            unit_id=unit_uuid(session_id, "highlights") if session_id else None,
            kind="highlights",
            title=t(lang, "section.HIGHLIGHTS"),
            drafting_position=overview_pos + 1,
            document_position=0,
            figure_ids=_figs_for("highlights"),
            upstream_section_ids=(*upstream_for_overview, "market_overview"),
            scope_instructions=(
                "Synthesize confirmed analytical sections into executive bullet points without introducing unsupported claims.",
            ),
        )
    )

    planned = tuple(units)
    validate_unit_plan(planned)
    return planned
