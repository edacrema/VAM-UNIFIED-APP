"""Unit-scoped projections of frozen `MarketBulletinAnalysisProfile` quantitative constraints."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from copy import deepcopy
from typing import Any

from app.services.market_monitor.analytical_schemas import (
    MarketBulletinAnalysisProfile,
)
from app.services.market_monitor.facts import compute_unit_constraints_sha256
from app.services.market_monitor.schemas import CANONICAL_MODULE_ORDER, ReviewUnit
from app.services.market_monitor.i18n import format_month_label
from app.shared.persistence.ports import StorageConflict

UNIT_PROJECTION_VERSION = "mb-unit-evidence-v1"


def _sanitized_module_dict(module_profile: Any) -> dict[str, Any]:
    """Serialize a module profile while stripping any legacy speculative `driver_hint`."""
    dumped = module_profile.model_dump(mode="json")
    payload = dumped.get("payload")
    if isinstance(payload, dict) and "driver_hint" in payload:
        payload = {k: v for k, v in payload.items() if k != "driver_hint"}
        dumped["payload"] = payload
    return dumped


def _facts_for_scopes(
    profile: MarketBulletinAnalysisProfile,
    scopes: AbstractSet[str] | None = None,
) -> dict[str, dict[str, Any]]:
    return {
        fact_id: fact.model_dump(mode="json")
        for fact_id, fact in sorted(profile.analytical_facts.items())
        if scopes is None or fact.section_scope in scopes
    }


def _anchor_year_months(time_period: str) -> set[str]:
    parts = time_period.split("-")
    if len(parts) != 2:
        return {time_period}
    try:
        year, month = int(parts[0]), int(parts[1])
    except ValueError:
        return {time_period}
    prev_year, prev_month = (year - 1, 12) if month == 1 else (year, month - 1)
    return {
        f"{year:04d}-{month:02d}",
        f"{prev_year:04d}-{prev_month:02d}",
        f"{year - 1:04d}-{month:02d}",
    }


def _project_regional_basket_series(
    rows: Sequence[Mapping[str, Any]],
    time_period: str,
) -> list[dict[str, Any]]:
    """Project compact regional basket series rows without 13-month x N-province metadata bloat."""
    anchors = _anchor_year_months(time_period) if len(rows) > 60 else None
    projected: list[dict[str, Any]] = []
    for row in rows:
        date_str = str(row.get("Date") or "")
        if anchors is not None and date_str[:7] not in anchors:
            continue
        entry: dict[str, Any] = {
            "BasketRole": row.get("BasketRole"),
            "BasketName": row.get("BasketName"),
            "Region": row.get("Region"),
            "Date": date_str,
            "Cost": row.get("Cost"),
            "Complete": row.get("Complete"),
        }
        missing = row.get("MissingComponentNames")
        if missing:
            entry["MissingComponentNames"] = list(missing)
        projected.append(entry)
    return projected


def project_unit_evidence(
    profile: MarketBulletinAnalysisProfile,
    unit: ReviewUnit,
) -> dict[str, Any]:
    """Project focused, authoritative quantitative JSON for a single `ReviewUnit`."""
    scope = profile.scope
    common: dict[str, Any] = {
        "projection_version": UNIT_PROJECTION_VERSION,
        "analysis_version": profile.analysis_version,
        "unit_kind": unit.kind,
        "section_id": unit.section_id,
        "country": scope.country,
        "iso3": scope.iso3,
        "time_period": scope.time_period,
        "report_month_localized": format_month_label(scope.time_period, scope.language),
        "language": scope.language,
        "locale": scope.locale,
        "currency_code": scope.currency_code,
        "currency_name": scope.currency_name,
        "terminology_thresholds": deepcopy(profile.terminology_thresholds),
        "terminology_authorizations": deepcopy(profile.terminology_authorizations),
    }

    if unit.kind == "commodity_analysis":
        secondary = (
            profile.basket_context.secondary
            if profile.basket_context.secondary_included
            else None
        )
        common.update(
            {
                "categories": [cat.model_dump(mode="json") for cat in profile.categories],
                "commodities": [
                    comm.model_dump(mode="json") for comm in profile.commodities
                ],
                "basket_components": {
                    "primary_basket_name": profile.basket_context.primary.basket_name,
                    "primary": [
                        comp.model_dump(mode="json")
                        for comp in profile.basket_context.primary.components
                    ],
                    "secondary_included": profile.basket_context.secondary_included,
                    "secondary_basket_name": (
                        secondary.basket_name if secondary is not None else None
                    ),
                    "secondary": (
                        [comp.model_dump(mode="json") for comp in secondary.components]
                        if secondary is not None
                        else []
                    ),
                },
                "comparison_policy": profile.basket_context.comparison_policy.model_dump(
                    mode="json"
                ),
                "panel_coverage": (
                    profile.panel_coverage.model_dump(mode="json")
                    if profile.panel_coverage is not None
                    else None
                ),
                "anomaly_warnings": [
                    w.model_dump(mode="json") for w in profile.anomaly_warnings
                ],
                "analytical_facts": _facts_for_scopes(profile, {"commodity_analysis"}),
            }
        )
        return deepcopy(common)

    if unit.kind == "regional_highlights":
        common.update(
            {
                "admin1_regions": list(scope.admin1_regions),
                "basket_context": profile.basket_context.model_dump(mode="json"),
                "basket_series_regional": _project_regional_basket_series(
                    profile.basket_series_regional, scope.time_period
                ),
                "analytical_facts": _facts_for_scopes(profile, {"regional_highlights"}),
            }
        )
        return deepcopy(common)

    if unit.kind in CANONICAL_MODULE_ORDER:
        module_profile = profile.modules.get(unit.kind)
        if module_profile is None or module_profile.status != "eligible":
            raise StorageConflict("module_not_eligible")
        common.update(
            {
                "overall_trajectory": profile.overall_trajectory,
                "trajectory_rationale": deepcopy(profile.trajectory_rationale),
                "module": _sanitized_module_dict(module_profile),
                "basket_relevance": module_profile.basket_relevance.model_dump(
                    mode="json"
                ),
                "currency_terminology": (
                    module_profile.currency_terminology.model_dump(mode="json")
                    if module_profile.currency_terminology is not None
                    else None
                ),
                "analytical_facts": _facts_for_scopes(profile, {unit.kind}),
            }
        )
        return deepcopy(common)

    if unit.kind == "market_overview":
        common.update(
            {
                "overall_trajectory": profile.overall_trajectory,
                "trajectory_rationale": deepcopy(profile.trajectory_rationale),
                "basket_context": profile.basket_context.model_dump(mode="json"),
                "basket_series_national": deepcopy(list(profile.basket_series_national)),
                "categories": [cat.model_dump(mode="json") for cat in profile.categories],
                "commodity_summaries": [
                    {
                        "commodity_id": comm.commodity_id,
                        "commodity_name": comm.commodity_name,
                        "category": comm.category,
                        "unit": comm.unit,
                        "currency_code": comm.currency_code,
                        "is_primary_basket_component": comm.is_primary_basket_component,
                        "is_secondary_basket_component": comm.is_secondary_basket_component,
                        "current_price": comm.current_price,
                        "previous_month_price": comm.previous_month_price,
                        "year_ago_price": comm.year_ago_price,
                        "mom_change_pct": comm.mom_change_pct,
                        "yoy_change_pct": comm.yoy_change_pct,
                        "five_year": comm.five_year.model_dump(mode="json"),
                        "terminology": comm.terminology.model_dump(mode="json"),
                    }
                    for comm in profile.commodities
                ],
                "active_modules": {
                    mod_id: _sanitized_module_dict(profile.modules[mod_id])
                    for mod_id in CANONICAL_MODULE_ORDER
                    if mod_id in profile.modules
                    and profile.modules[mod_id].status == "eligible"
                },
                "panel_coverage": (
                    profile.panel_coverage.model_dump(mode="json")
                    if profile.panel_coverage is not None
                    else None
                ),
                "anomaly_warnings": [
                    w.model_dump(mode="json") for w in profile.anomaly_warnings
                ],
                "top_commodity_movers": [
                    m.model_dump(mode="json") for m in profile.top_commodity_movers
                ],
                "analytical_facts": _facts_for_scopes(profile, None),
            }
        )
        return deepcopy(common)

    if unit.kind == "highlights":
        fx_mod = profile.modules.get("exchange_rate")
        common.update(
            {
                "overall_trajectory": profile.overall_trajectory,
                "trajectory_rationale": deepcopy(profile.trajectory_rationale),
                "formatted_kpis": [
                    kpi.model_dump(mode="json") for kpi in profile.formatted_kpis
                ],
                "basket_context": profile.basket_context.model_dump(mode="json"),
                "exchange_rate_summary": (
                    _sanitized_module_dict(fx_mod)
                    if fx_mod is not None and fx_mod.status == "eligible"
                    else None
                ),
                "panel_coverage": (
                    profile.panel_coverage.model_dump(mode="json")
                    if profile.panel_coverage is not None
                    else None
                ),
                "anomaly_warnings": [
                    w.model_dump(mode="json") for w in profile.anomaly_warnings
                ],
                "top_commodity_movers": [
                    m.model_dump(mode="json") for m in profile.top_commodity_movers
                ],
                "analytical_facts": _facts_for_scopes(profile, None),
                "warnings": list(profile.warnings),
            }
        )
        return deepcopy(common)

    raise ValueError(f"Unsupported Market Bulletin unit kind: {unit.kind!r}")


def unit_constraints_digest(quantitative_evidence: Mapping[str, Any]) -> str:
    """Compute deterministic canonical SHA-256 over a unit's projected quantitative evidence."""
    return compute_unit_constraints_sha256(quantitative_evidence)
