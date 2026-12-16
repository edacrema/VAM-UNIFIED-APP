"""Deterministic downloadable numerical tables for HITL Market Bulletin.

Produces content-addressed CSV (`utf-8-sig`, `\\n`) and JSON (`utf-8`) artifacts:
- `market_bulletin_price_data.csv`
- `market_bulletin_price_data.json`
- `basket_series_national.csv`
- `basket_series_regional.csv`
- `commodity_statistics.csv`
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Mapping, Sequence
from typing import Any

from app.services.market_monitor.basket_calculation import (
    CANONICAL_BASKET_SERIES_COLUMNS,
)
from app.services.market_monitor.analytical_schemas import (
    MarketBulletinAnalysisProfile,
)
from app.services.market_monitor.schemas import (
    CANONICAL_MODULE_ORDER,
    FrozenMarketDataset,
    NumericalArtifact,
)
from app.shared.persistence.ports import ArtifactStore

PRICE_DATA_CSV_COLUMNS: tuple[str, ...] = (
    "country_iso3",
    "country_name",
    "price_date",
    "year_month",
    "commodity_id",
    "commodity_name",
    "unit_id",
    "unit_name",
    "currency_code",
    "price_type",
    "adm1_name",
    "market_id",
    "market_name",
    "price",
    "source_kind",
)

COMMODITY_STATS_CSV_COLUMNS: tuple[str, ...] = (
    "commodity_id",
    "commodity_name",
    "category",
    "unit",
    "currency_code",
    "is_primary_basket_component",
    "is_secondary_basket_component",
    "current_price",
    "previous_month_price",
    "year_ago_price",
    "mom_change_pct",
    "yoy_change_pct",
    "importance_score",
    "direction",
    "five_year_available",
    "five_year_sample_count",
    "five_year_mean",
    "five_year_min",
    "five_year_max",
    "vs_five_year_mean_pct",
    "hyperinflation_flag",
    "severe_inflation_flag",
    "high_inflation_flag",
)


def _format_cell(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return "; ".join(str(x) for x in value if x is not None and str(x) != "")
    if isinstance(value, float):
        return f"{round(value, 6):.6f}".rstrip("0").rstrip(".")
    return str(value)


def _render_csv_bytes(
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(list(columns))
    for row in rows:
        writer.writerow([_format_cell(row.get(col)) for col in columns])
    return buffer.getvalue().encode("utf-8-sig")


def _normalized_price_rows(
    dataset: FrozenMarketDataset,
    profile: MarketBulletinAnalysisProfile,
) -> list[dict[str, Any]]:
    scope = profile.scope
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

    combined: list[tuple[str, Any]] = [
        *[("report_commodity", r) for r in dataset.report_price_rows],
        *[("optional_module", r) for r in dataset.module_report_price_rows],
    ]
    target_code = scope.currency_code.strip().upper()
    target_name_cf = (scope.currency_name or "").strip().casefold()
    seen_keys: set[tuple[Any, ...]] = set()
    records: list[dict[str, Any]] = []
    for source_kind, row in combined:
        raw_code = (row.currency_code or "").strip().upper()
        raw_name = (row.currency_name or "").strip()
        if raw_code:
            if raw_code != target_code:
                continue
        elif raw_name and (
            raw_name.upper() != target_code
            and (not target_name_cf or raw_name.casefold() != target_name_cf)
        ):
            continue
        code = raw_code or target_code
        dedupe_key = (
            row.country_iso3,
            row.market_id,
            row.commodity_id,
            row.commodity_unit_id,
            row.price_type_name,
            row.price_date.isoformat(),
            code or scope.currency_code,
        )
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        c_name = (
            row.commodity_name
            or name_by_id.get(row.commodity_id)
            or f"commodity_id={row.commodity_id}"
        )
        records.append(
            {
                "country_iso3": scope.iso3,
                "country_name": scope.country,
                "price_date": row.price_date.isoformat(),
                "year_month": row.price_date.strftime("%Y-%m"),
                "commodity_id": row.commodity_id,
                "commodity_name": c_name,
                "unit_id": row.commodity_unit_id,
                "unit_name": row.commodity_unit_name or "",
                "currency_code": code or scope.currency_code,
                "price_type": row.price_type_name or "",
                "adm1_name": row.admin1_name or "",
                "market_id": row.market_id,
                "market_name": row.market_name or "",
                "price": round(float(row.price), 4),
                "source_kind": source_kind,
            }
        )

    records.sort(
        key=lambda r: (
            str(r["price_date"]),
            int(r["commodity_id"]),
            str(r["adm1_name"]).casefold(),
            str(r["market_name"]).casefold(),
            int(r["market_id"] or 0),
            str(r["price_type"]).casefold(),
        )
    )
    return records


def _basket_series_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    normalized = [dict(row) for row in rows]
    normalized.sort(
        key=lambda r: (
            0 if r.get("BasketRole") == "primary" else 1,
            str(r.get("Date") or ""),
            str(r.get("Region") or "").casefold(),
        )
    )
    return normalized


def _commodity_stat_rows(
    profile: MarketBulletinAnalysisProfile,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for comm in profile.commodities:
        rows.append(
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
                "importance_score": comm.importance_score,
                "direction": comm.terminology.direction,
                "five_year_available": comm.five_year.available,
                "five_year_sample_count": comm.five_year.sample_count,
                "five_year_mean": comm.five_year.five_year_mean,
                "five_year_min": comm.five_year.five_year_min,
                "five_year_max": comm.five_year.five_year_max,
                "vs_five_year_mean_pct": comm.five_year.vs_five_year_mean_pct,
                "hyperinflation_flag": comm.terminology.hyperinflation,
                "severe_inflation_flag": comm.terminology.severe_inflation,
                "high_inflation_flag": comm.terminology.high_inflation,
            }
        )
    return rows


def build_market_bulletin_raw_table_downloads(
    dataset: FrozenMarketDataset,
    profile: MarketBulletinAnalysisProfile,
) -> list[dict[str, Any]]:
    """Build deterministic byte payloads for the 5 downloadable raw numerical tables."""
    price_rows = _normalized_price_rows(dataset, profile)
    nat_basket_rows = _basket_series_rows(profile.basket_series_national)
    reg_basket_rows = _basket_series_rows(profile.basket_series_regional)
    comm_stat_rows = _commodity_stat_rows(profile)

    eligible_module_series = {
        mod_id: {
            k: v
            for k, v in profile.modules[mod_id].payload.items()
            if k != "driver_hint"
        }
        for mod_id in CANONICAL_MODULE_ORDER
        if mod_id in profile.modules and profile.modules[mod_id].status == "eligible"
    }
    json_payload = {
        "analysis_version": profile.analysis_version,
        "workflow_revision": profile.workflow_revision,
        "scope_sha256": profile.scope_sha256,
        "analytical_constraints_sha256": profile.analytical_constraints_sha256,
        "scope": profile.scope.model_dump(mode="json"),
        "price_rows": price_rows,
        "basket_series_national": nat_basket_rows,
        "basket_series_regional": reg_basket_rows,
        "commodity_statistics": comm_stat_rows,
        "optional_modules": eligible_module_series,
    }
    json_bytes = (
        json.dumps(
            json_payload,
            indent=2,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")

    return [
        {
            "name": "market_bulletin_price_data.csv",
            "label": "Market Bulletin Monthly Price Data (CSV)",
            "mime_type": "text/csv",
            "content_bytes": _render_csv_bytes(PRICE_DATA_CSV_COLUMNS, price_rows),
        },
        {
            "name": "market_bulletin_price_data.json",
            "label": "Market Bulletin Frozen Quantitative Dataset (JSON)",
            "mime_type": "application/json",
            "content_bytes": json_bytes,
        },
        {
            "name": "basket_series_national.csv",
            "label": "National Food Basket Cost Series (CSV)",
            "mime_type": "text/csv",
            "content_bytes": _render_csv_bytes(
                CANONICAL_BASKET_SERIES_COLUMNS, nat_basket_rows
            ),
        },
        {
            "name": "basket_series_regional.csv",
            "label": "Regional Food Basket Cost Series (CSV)",
            "mime_type": "text/csv",
            "content_bytes": _render_csv_bytes(
                CANONICAL_BASKET_SERIES_COLUMNS, reg_basket_rows
            ),
        },
        {
            "name": "commodity_statistics.csv",
            "label": "Commodity Price Statistics & 5-Year Benchmarks (CSV)",
            "mime_type": "text/csv",
            "content_bytes": _render_csv_bytes(
                COMMODITY_STATS_CSV_COLUMNS, comm_stat_rows
            ),
        },
    ]


def persist_raw_table_downloads(
    artifacts: ArtifactStore,
    dataset: FrozenMarketDataset,
    profile: MarketBulletinAnalysisProfile,
) -> tuple[NumericalArtifact, ...]:
    """Persist all 5 downloadable raw numerical tables into `ArtifactStore` (`id_prefix='mb'`)."""
    persisted: list[NumericalArtifact] = []
    for entry in build_market_bulletin_raw_table_downloads(dataset, profile):
        ref = artifacts.put_immutable(entry["content_bytes"], entry["mime_type"])
        persisted.append(
            NumericalArtifact(
                name=entry["name"],
                label=entry["label"],
                mime_type=entry["mime_type"],
                artifact=ref,
            )
        )
    return tuple(persisted)
