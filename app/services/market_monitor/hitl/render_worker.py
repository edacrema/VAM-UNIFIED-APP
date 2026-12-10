"""Spawned, serial Market Bulletin figure worker (`Agg` backend, zero global `pyplot` state)."""

from __future__ import annotations

import base64
import io
import json
import math
import queue
import subprocess
import sys
import threading
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

from app.services.market_monitor.hitl.identity import canonical_sha256
from app.services.market_monitor.i18n import (
    format_decimal_value,
    format_month_label,
    localize_axis_label,
    normalize_language,
    t,
)

_BASKET_ROLE_COLORS: dict[str, tuple[str, ...]] = {
    "primary": ("#1f77b4", "#4c91c3", "#79abd2", "#a6c5e1", "#d3e2f0"),
    "secondary": ("#ff7f0e", "#ff9b3d", "#ffb66b", "#ffd09a", "#ffe7cc"),
}
_LINE_PALETTE: tuple[str, ...] = (
    "#0072BC",
    "#F68B1F",
    "#2A9D8F",
    "#6F42C1",
    "#D62828",
    "#5C677D",
)
_FX_COLORS: dict[str, str] = {
    "official": "#6f42c1",
    "unofficial": "#d35400",
}
_FUEL_COLORS: dict[str, str] = {
    "diesel": "#0072BC",
    "petrol_gasoline": "#F68B1F",
}
_FIVE_YEAR_LABELS: dict[str, tuple[str, str]] = {
    "en": ("5-year avg", "5-year range"),
    "fr": ("Moyenne 5 ans", "Plage 5 ans"),
    "es": ("Promedio 5 anos", "Rango 5 anos"),
}


def figure_job_fingerprint(job: Mapping[str, Any]) -> str:
    """Compute a deterministic SHA-256 fingerprint over a chart job's visual inputs."""
    return canonical_sha256(
        {
            "figure_id": job["figure_id"],
            "kind": job["kind"],
            "language": job.get("language", "en"),
            "country": job.get("country", ""),
            "time_period": job.get("time_period", ""),
            "currency_code": job.get("currency_code", ""),
            "title": job.get("title"),
            "caption": job.get("caption"),
            "y_axis_label": job.get("y_axis_label"),
            "x_axis_label": job.get("x_axis_label"),
            "data": job.get("data", {}),
        }
    )


def build_worker_job(job: Mapping[str, Any], *, run_id: str) -> dict[str, Any]:
    """Attach `run_id` and `analytical_fingerprint` to a `FigureJobSpec` dictionary."""
    payload = dict(job)
    payload["run_id"] = str(run_id)
    payload["analytical_fingerprint"] = figure_job_fingerprint(payload)
    return payload


def _parse_month_key(month_str: str) -> date | None:
    cleaned = str(month_str or "").strip()
    if len(cleaned) >= 7 and cleaned[4] == "-":
        try:
            return date(int(cleaned[:4]), int(cleaned[5:7]), 1)
        except ValueError:
            return None
    return None


def _extract_ordered_series(
    points: Mapping[str, Any],
    all_months: Sequence[str],
) -> list[float]:
    values: list[float] = []
    for month_key in all_months:
        raw = points.get(month_key)
        if raw is None:
            values.append(math.nan)
            continue
        val = float(raw)
        values.append(val if math.isfinite(val) else math.nan)
    return values


def _collect_months(*point_maps: Mapping[str, Any]) -> list[str]:
    months: set[str] = set()
    for pmap in point_maps:
        for key in pmap:
            if _parse_month_key(key) is not None:
                months.add(str(key)[:7])
    return sorted(months)


def _select_decimals(values: Sequence[float]) -> int:
    finite = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    if not finite:
        return 0
    peak = max(abs(v) for v in finite)
    span = max(finite) - min(finite)
    if peak < 10.0 or (0.0 < span < 5.0):
        return 2
    if peak < 25.0 or (0.0 < span < 20.0):
        return 1
    return 0


def _index_series_base_100(values: Sequence[float]) -> list[float]:
    base: float | None = None
    for val in values:
        if math.isfinite(val) and val != 0.0:
            base = val
            break
    if base is None:
        return [math.nan for _ in values]
    return [
        round(val / base * 100.0, 2) if math.isfinite(val) else math.nan
        for val in values
    ]


def render(job: Mapping[str, Any]) -> dict[str, Any]:
    """Render one Market Bulletin chart specification to a 150 DPI PNG without global pyplot."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.ticker as mticker
    import numpy as np
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    kind = str(job["kind"])
    data = dict(job.get("data") or {})
    lang = normalize_language(str(job.get("language") or "en"))
    currency = str(job.get("currency_code") or "LCU").strip().upper() or "LCU"
    title = str(job.get("title") or job["figure_id"])
    y_axis_label = str(job.get("y_axis_label") or "")
    x_axis_label = str(job.get("x_axis_label") or "")

    if kind == "commodity_trends":
        figsize = (12.0, 6.0)
    elif kind == "regional_comparison":
        bars_for_size = list(data.get("bars") or [])
        height = max(4.5, min(12.0, 1.8 + 0.48 * max(len(bars_for_size), 1)))
        figsize = (10.0, height)
    else:
        figsize = (10.0, 5.0)

    fig = Figure(figsize=figsize)
    FigureCanvasAgg(fig)
    ax = fig.add_subplot(111)
    secondary_ax = None

    series_labels: list[str] = []
    plotted_point_count = 0
    has_five_year_band = False
    mode_used: str | None = None

    def _apply_numeric_y_axis(target_ax: Any, sample_values: Sequence[float]) -> None:
        decimals = _select_decimals(sample_values)
        target_ax.yaxis.set_major_formatter(
            mticker.FuncFormatter(
                lambda val, _pos, dec=decimals: format_decimal_value(
                    val, lang, decimals=dec
                )
            )
        )

    def _apply_month_x_axis(month_keys: Sequence[str]) -> list[float]:
        parsed_dates = [_parse_month_key(m) for m in month_keys]
        x_nums = [
            float(mdates.date2num(d)) for d in parsed_dates if d is not None
        ]
        if x_nums:
            ax.set_xticks(x_nums)
            ax.xaxis.set_major_formatter(
                mticker.FuncFormatter(
                    lambda val, _pos: format_month_label(
                        mdates.num2date(val), lang, width="abbrev"
                    )
                )
            )
            for label in ax.get_xticklabels():
                label.set_rotation(45)
                label.set_horizontalalignment("right")
                label.set_fontsize(8)
        ax.grid(True, alpha=0.2)
        return x_nums

    def _overlay_five_year(
        month_keys: Sequence[str],
        x_nums: Sequence[float],
        band_map: Mapping[str, Any],
        *,
        color: str,
        prefix: str = "",
    ) -> list[float]:
        nonlocal has_five_year_band
        if not band_map or not x_nums:
            return []
        means: list[float] = []
        lows: list[float] = []
        highs: list[float] = []
        for m_key in month_keys:
            entry = band_map.get(m_key)
            if isinstance(entry, Mapping) and all(
                entry.get(k) is not None for k in ("mean", "min", "max")
            ):
                means.append(float(entry["mean"]))
                lows.append(float(entry["min"]))
                highs.append(float(entry["max"]))
            else:
                means.append(math.nan)
                lows.append(math.nan)
                highs.append(math.nan)
        if not any(math.isfinite(v) for v in means):
            return []
        has_five_year_band = True
        avg_lbl, rng_lbl = _FIVE_YEAR_LABELS.get(lang, _FIVE_YEAR_LABELS["en"])
        lead = f"{prefix} - " if prefix else ""
        x_arr = np.asarray(x_nums, dtype=float)
        mean_arr = np.asarray(means, dtype=float)
        low_arr = np.asarray(lows, dtype=float)
        high_arr = np.asarray(highs, dtype=float)
        ax.plot(
            x_arr,
            mean_arr,
            linestyle="--",
            linewidth=1.5,
            color=color,
            alpha=0.78,
            label=f"{lead}{avg_lbl}",
        )
        valid_mask = np.isfinite(low_arr) & np.isfinite(high_arr)
        ax.fill_between(
            x_arr,
            low_arr,
            high_arr,
            where=bool(valid_mask.any()) and valid_mask,
            color=color,
            alpha=0.12,
            label=f"{lead}{rng_lbl}",
        )
        return [
            v
            for seq in (means, lows, highs)
            for v in seq
            if math.isfinite(v)
        ]

    try:
        if kind == "food_basket_trend":
            role = str(data.get("basket_role") or "primary").lower()
            colors = _BASKET_ROLE_COLORS.get(role, _BASKET_ROLE_COLORS["primary"])
            lines = [
                item for item in (data.get("lines") or []) if isinstance(item, Mapping)
            ]
            band = data.get("five_year_band")
            band_map = band if isinstance(band, Mapping) else {}
            months = _collect_months(
                *(item.get("points") or {} for item in lines),
                band_map,
            )
            x_nums = _apply_month_x_axis(months)
            all_y: list[float] = []
            for idx, item in enumerate(lines):
                lbl = str(item.get("label") or t(lang, "chart.label.current"))
                ys = _extract_ordered_series(item.get("points") or {}, months)
                finite_ys = [v for v in ys if math.isfinite(v)]
                if not finite_ys:
                    continue
                ax.plot(
                    x_nums,
                    ys,
                    marker="o",
                    linewidth=2.0,
                    color=colors[idx % len(colors)],
                    label=lbl,
                )
                series_labels.append(lbl)
                plotted_point_count += len(finite_ys)
                all_y.extend(finite_ys)
            if band_map and series_labels:
                all_y.extend(
                    _overlay_five_year(months, x_nums, band_map, color=colors[0])
                )
            if not series_labels:
                raise ValueError(f"No plottable points for {job['figure_id']}")
            ax.set_title(title, fontweight="bold")
            ax.set_ylabel(y_axis_label)
            _apply_numeric_y_axis(ax, all_y)
            ax.legend(loc="upper left", fontsize=8)

        elif kind == "commodity_trends":
            lines = [
                item for item in (data.get("lines") or []) if isinstance(item, Mapping)
            ]
            band = data.get("five_year_band")
            band_map = band if isinstance(band, Mapping) else {}
            months = _collect_months(
                *(item.get("points") or {} for item in lines),
                band_map,
            )
            x_nums = _apply_month_x_axis(months)
            all_y = []
            for idx, item in enumerate(lines):
                lbl = str(item.get("label") or f"Series {idx + 1}")
                ys = _extract_ordered_series(item.get("points") or {}, months)
                finite_ys = [v for v in ys if math.isfinite(v)]
                if not finite_ys:
                    continue
                color = _LINE_PALETTE[idx % len(_LINE_PALETTE)]
                ax.plot(
                    x_nums,
                    ys,
                    marker="o",
                    linewidth=2.0,
                    color=color,
                    label=lbl,
                )
                series_labels.append(lbl)
                plotted_point_count += len(finite_ys)
                all_y.extend(finite_ys)
                if len(lines) == 1 and band_map:
                    all_y.extend(
                        _overlay_five_year(
                            months,
                            x_nums,
                            band_map,
                            color=color,
                            prefix=lbl,
                        )
                    )
            if not series_labels:
                raise ValueError(f"No plottable commodity series for {job['figure_id']}")
            ax.set_title(title, fontweight="bold")
            ax.set_ylabel(y_axis_label)
            _apply_numeric_y_axis(ax, all_y)
            ax.legend(loc="upper left", fontsize=8)

        elif kind == "regional_comparison":
            role = str(data.get("basket_role") or "primary").lower()
            bar_color = _BASKET_ROLE_COLORS.get(role, _BASKET_ROLE_COLORS["primary"])[0]
            bars = [
                item for item in (data.get("bars") or []) if isinstance(item, Mapping)
            ]
            if not bars:
                raise ValueError(f"No regional bars for {job['figure_id']}")
            regions = [str(b.get("region") or "") for b in bars]
            costs = [float(b["cost"]) for b in bars]
            y_positions = list(range(len(regions)))
            ax.barh(
                y_positions,
                costs,
                color=bar_color,
                alpha=0.88,
                edgecolor="white",
                linewidth=0.6,
            )
            ax.set_yticks(y_positions, regions, fontsize=9)
            ax.invert_yaxis()
            max_cost = max(costs) if costs else 0.0
            pad = max_cost * 0.015 if max_cost > 0 else 0.1
            ax.set_xlim(0.0, max_cost * 1.22 if max_cost > 0 else 1.0)
            for pos, bar, cost in zip(y_positions, bars, costs, strict=True):
                disp = str(
                    bar.get("cost_display")
                    or format_decimal_value(cost, lang, decimals=1)
                )
                ax.text(
                    cost + pad,
                    pos,
                    disp,
                    va="center",
                    ha="left",
                    fontsize=8,
                )
            decimals = _select_decimals(costs)
            ax.xaxis.set_major_formatter(
                mticker.FuncFormatter(
                    lambda val, _pos, dec=decimals: format_decimal_value(
                        val, lang, decimals=dec
                    )
                )
            )
            ax.set_xlabel(x_axis_label or y_axis_label)
            ax.set_title(title, fontweight="bold")
            ax.grid(axis="x", alpha=0.2)
            series_labels = list(regions)
            plotted_point_count = len(costs)

        elif kind == "exchange_rate_trend":
            lines = [
                item for item in (data.get("lines") or []) if isinstance(item, Mapping)
            ]
            months = _collect_months(*(item.get("points") or {} for item in lines))
            x_nums = _apply_month_x_axis(months)
            all_y = []
            for idx, item in enumerate(lines):
                s_key = str(item.get("series_key") or "").lower()
                lbl = str(
                    item.get("label")
                    or (
                        t(lang, "chart.label.unofficial")
                        if s_key == "unofficial"
                        else t(lang, "chart.label.official")
                    )
                )
                ys = _extract_ordered_series(item.get("points") or {}, months)
                finite_ys = [v for v in ys if math.isfinite(v)]
                if not finite_ys:
                    continue
                color = _FX_COLORS.get(
                    s_key, _LINE_PALETTE[idx % len(_LINE_PALETTE)]
                )
                ax.plot(
                    x_nums,
                    ys,
                    marker="o",
                    linewidth=2.0,
                    color=color,
                    label=lbl,
                )
                series_labels.append(lbl)
                plotted_point_count += len(finite_ys)
                all_y.extend(finite_ys)
            if not series_labels:
                raise ValueError(f"No plottable exchange-rate series for {job['figure_id']}")
            ax.set_title(title, fontweight="bold")
            ax.set_ylabel(y_axis_label or t(lang, "chart.axis.fx", currency=currency))
            _apply_numeric_y_axis(ax, all_y)
            ax.legend(loc="upper left", fontsize=8)

        elif kind == "fuel_prices":
            lines = [
                item for item in (data.get("lines") or []) if isinstance(item, Mapping)
            ]
            months = _collect_months(*(item.get("points") or {} for item in lines))
            x_nums = _apply_month_x_axis(months)
            all_y = []
            for idx, item in enumerate(lines):
                f_kind = str(item.get("kind") or "").lower()
                lbl = str(item.get("label") or f_kind or f"Fuel {idx + 1}")
                ys = _extract_ordered_series(item.get("points") or {}, months)
                finite_ys = [v for v in ys if math.isfinite(v)]
                if not finite_ys:
                    continue
                color = _FUEL_COLORS.get(
                    f_kind, _LINE_PALETTE[idx % len(_LINE_PALETTE)]
                )
                ax.plot(
                    x_nums,
                    ys,
                    marker="o",
                    linewidth=2.0,
                    color=color,
                    label=lbl,
                )
                series_labels.append(lbl)
                plotted_point_count += len(finite_ys)
                all_y.extend(finite_ys)
            if not series_labels:
                raise ValueError(f"No plottable fuel series for {job['figure_id']}")
            ax.set_title(title, fontweight="bold")
            ax.set_ylabel(y_axis_label or t(lang, "chart.axis.fuel", currency=currency))
            _apply_numeric_y_axis(ax, all_y)
            ax.legend(loc="upper left", fontsize=8)

        elif kind == "livestock_animal_products":
            chart_cfg = data.get("chart") if isinstance(data.get("chart"), Mapping) else {}
            mode_used = str(data.get("mode") or chart_cfg.get("mode") or "absolute").lower()
            raw_series = [
                item for item in (data.get("series") or []) if isinstance(item, Mapping)
            ]
            by_col = {
                str(s.get("column_name")): s
                for s in raw_series
                if s.get("column_name")
            }
            by_label = {
                str(s.get("label")): s for s in raw_series if s.get("label")
            }
            chart_refs = [
                item
                for item in (chart_cfg.get("series") or [])
                if isinstance(item, Mapping)
            ]
            selected_series: list[Mapping[str, Any]] = []
            if chart_refs:
                for ref in chart_refs:
                    matched = by_col.get(str(ref.get("column_name") or "")) or by_label.get(
                        str(ref.get("label") or "")
                    )
                    if matched is not None and matched not in selected_series:
                        selected_series.append(matched)
            if not selected_series:
                selected_series = raw_series

            months = _collect_months(
                *(
                    item.get("monthly_series") or item.get("points") or {}
                    for item in selected_series
                )
            )
            x_nums = _apply_month_x_axis(months)
            all_y = []
            for idx, item in enumerate(selected_series):
                lbl = str(item.get("label") or item.get("commodity_name") or f"Series {idx + 1}")
                pts = item.get("monthly_series") or item.get("points") or {}
                ys = _extract_ordered_series(pts, months)
                if mode_used == "indexed":
                    ys = _index_series_base_100(ys)
                finite_ys = [v for v in ys if math.isfinite(v)]
                if not finite_ys:
                    continue
                ax.plot(
                    x_nums,
                    ys,
                    marker="o",
                    linewidth=2.0,
                    color=_LINE_PALETTE[idx % len(_LINE_PALETTE)],
                    label=lbl,
                )
                series_labels.append(lbl)
                plotted_point_count += len(finite_ys)
                all_y.extend(finite_ys)
            if not series_labels:
                raise ValueError(f"No plottable livestock series for {job['figure_id']}")
            resolved_y = (
                t(lang, "chart.axis.index_first_month")
                if mode_used == "indexed"
                else localize_axis_label(
                    y_axis_label or chart_cfg.get("axis_label") or f"{currency}/unit",
                    lang,
                )
            )
            ax.set_title(title, fontweight="bold")
            ax.set_ylabel(resolved_y)
            _apply_numeric_y_axis(ax, all_y)
            ax.legend(loc="upper left", fontsize=8)

        elif kind == "labour_market":
            chart_cfg = data.get("chart") if isinstance(data.get("chart"), Mapping) else {}
            mode_used = str(data.get("mode") or chart_cfg.get("mode") or "nominal_wage").lower()
            wage_series = [
                item for item in (data.get("series") or []) if isinstance(item, Mapping)
            ]
            pp = (
                data.get("purchasing_power")
                if isinstance(data.get("purchasing_power"), Mapping)
                else None
            )
            pp_points = (
                (pp.get("monthly_series") or pp.get("points") or {})
                if pp is not None
                else {}
            )

            if (
                mode_used == "purchasing_power"
                and pp is not None
                and any(v is not None for v in pp_points.values())
                and wage_series
            ):
                lead_wage = wage_series[0]
                wage_points = (
                    lead_wage.get("monthly_series") or lead_wage.get("points") or {}
                )
                months = _collect_months(pp_points, wage_points)
                x_nums = _apply_month_x_axis(months)

                pp_ys = _extract_ordered_series(pp_points, months)
                finite_pp = [v for v in pp_ys if math.isfinite(v)]
                staple_name = str(pp.get("staple_name") or "staple")
                pp_label = localize_axis_label(
                    pp.get("unit") or f"kg of {staple_name} per day's wage",
                    lang,
                )
                ax.plot(
                    x_nums,
                    pp_ys,
                    marker="o",
                    linewidth=2.0,
                    color="#006b70",
                    label=pp_label,
                )
                series_labels.append(pp_label)
                plotted_point_count += len(finite_pp)

                wage_ys = _extract_ordered_series(wage_points, months)
                finite_wage = [v for v in wage_ys if math.isfinite(v)]
                if finite_wage:
                    secondary_ax = ax.twinx()
                    wage_lbl = str(lead_wage.get("label") or t(lang, "chart.axis.wage"))
                    secondary_ax.plot(
                        x_nums,
                        wage_ys,
                        marker="s",
                        linestyle="--",
                        linewidth=2.0,
                        color="#F68B1F",
                        label=wage_lbl,
                    )
                    sec_axis_raw = next(
                        (
                            str(item.get("axis_label"))
                            for item in (chart_cfg.get("series") or [])
                            if isinstance(item, Mapping)
                            and item.get("axis") == "secondary"
                            and item.get("axis_label")
                        ),
                        str(lead_wage.get("axis_unit") or f"{currency}/day"),
                    )
                    secondary_ax.set_ylabel(localize_axis_label(sec_axis_raw, lang))
                    _apply_numeric_y_axis(secondary_ax, finite_wage)
                    series_labels.append(wage_lbl)
                    plotted_point_count += len(finite_wage)

                ax.set_title(title, fontweight="bold")
                ax.set_ylabel(
                    localize_axis_label(
                        y_axis_label
                        or chart_cfg.get("axis_label")
                        or f"kg of {staple_name} per day's wage",
                        lang,
                    )
                )
                _apply_numeric_y_axis(ax, finite_pp)
                if secondary_ax is not None:
                    combined_lines = ax.get_lines() + secondary_ax.get_lines()
                    combined_labels = [line.get_label() for line in combined_lines]
                    ax.legend(combined_lines, combined_labels, loc="upper left", fontsize=8)
                else:
                    ax.legend(loc="upper left", fontsize=8)
            else:
                mode_used = "nominal_wage"
                months = _collect_months(
                    *(
                        item.get("monthly_series") or item.get("points") or {}
                        for item in wage_series
                    )
                )
                x_nums = _apply_month_x_axis(months)
                all_y = []
                for idx, item in enumerate(wage_series):
                    lbl = str(item.get("label") or t(lang, "chart.axis.wage"))
                    pts = item.get("monthly_series") or item.get("points") or {}
                    ys = _extract_ordered_series(pts, months)
                    finite_ys = [v for v in ys if math.isfinite(v)]
                    if not finite_ys:
                        continue
                    ax.plot(
                        x_nums,
                        ys,
                        marker="o",
                        linewidth=2.0,
                        color=_LINE_PALETTE[idx % len(_LINE_PALETTE)],
                        label=lbl,
                    )
                    series_labels.append(lbl)
                    plotted_point_count += len(finite_ys)
                    all_y.extend(finite_ys)
                if not series_labels:
                    raise ValueError(f"No plottable wage series for {job['figure_id']}")
                ax.set_title(title, fontweight="bold")
                ax.set_ylabel(
                    localize_axis_label(
                        y_axis_label or chart_cfg.get("axis_label") or f"{currency}/day",
                        lang,
                    )
                )
                _apply_numeric_y_axis(ax, all_y)
                ax.legend(loc="upper left", fontsize=8)

        else:
            raise ValueError(f"Unsupported Market Bulletin chart kind: {kind!r}")

        fig.tight_layout()
        buffer = io.BytesIO()
        fig.savefig(buffer, format="png", dpi=150, bbox_inches="tight")
        metadata: dict[str, Any] = {
            "figure_id": job["figure_id"],
            "kind": kind,
            "language": lang,
            "title": ax.get_title(),
            "y_axis_label": ax.get_ylabel(),
            "x_axis_label": ax.get_xlabel(),
            "secondary_y_axis_label": (
                secondary_ax.get_ylabel() if secondary_ax is not None else None
            ),
            "series_labels": series_labels,
            "point_count": plotted_point_count,
            "mode": mode_used,
            "has_five_year_band": has_five_year_band,
        }
        return {
            "run_id": job["run_id"],
            "figure_id": job["figure_id"],
            "analytical_fingerprint": job["analytical_fingerprint"],
            "image": base64.b64encode(buffer.getvalue()).decode("ascii"),
            "metadata": metadata,
        }
    finally:
        fig.clear()


def _serve() -> None:
    """Dedicated subprocess line-JSON server loop (`stdin` -> `stdout`)."""
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            job = json.loads(line)
            response: dict[str, Any] = {"result": render(job)}
        except Exception as exc:  # noqa: BLE001
            response = {"error": f"{type(exc).__name__}: {exc}"}
        sys.stdout.write(json.dumps(response, ensure_ascii=True, allow_nan=False) + "\n")
        sys.stdout.flush()


class RenderWorker:
    """Isolated serial subprocess Matplotlib chart worker with 120s timeout and 1 restart retry."""

    def __init__(self, timeout: int = 120) -> None:
        self.timeout = timeout
        self.process: subprocess.Popen[str] | None = None
        self.responses: queue.Queue[dict[str, Any]] | None = None
        self.reader: threading.Thread | None = None
        self.error_reader: threading.Thread | None = None
        self.stderr_tail = ""

    def _start(self) -> None:
        self.responses = queue.Queue()
        self.stderr_tail = ""
        # `app/services/market_monitor/hitl/render_worker.py` is 4 directories below repo root.
        repo_root = Path(__file__).resolve().parents[4]
        self.process = subprocess.Popen(
            [sys.executable, "-m", "app.services.market_monitor.hitl.render_worker"],
            cwd=repo_root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        process, responses = self.process, self.responses

        def read_responses() -> None:
            try:
                assert process.stdout is not None
                for line in process.stdout:
                    responses.put(json.loads(line))
            except Exception as exc:  # noqa: BLE001
                responses.put({"error": f"Invalid figure worker response: {exc}"})
            finally:
                responses.put({"worker_exited": True})

        def read_errors() -> None:
            assert process.stderr is not None
            for line in process.stderr:
                self.stderr_tail = (self.stderr_tail + line)[-4096:]

        self.reader = threading.Thread(target=read_responses, daemon=True)
        self.error_reader = threading.Thread(target=read_errors, daemon=True)
        self.reader.start()
        self.error_reader.start()

    def close(self) -> None:
        if self.process is not None:
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=3)
            for reader in (self.reader, self.error_reader):
                if reader is not None:
                    reader.join(timeout=3)
            for stream in (self.process.stdin, self.process.stdout, self.process.stderr):
                if stream is not None:
                    stream.close()
        self.process = None
        self.responses = None

    def run(self, job: Mapping[str, Any]) -> dict[str, Any]:
        for attempt in range(2):
            try:
                if self.process is None:
                    self._start()
                assert self.process is not None and self.process.stdin is not None
                assert self.responses is not None
                self.process.stdin.write(
                    json.dumps(dict(job), ensure_ascii=True, allow_nan=False) + "\n"
                )
                self.process.stdin.flush()
                try:
                    response = self.responses.get(timeout=self.timeout)
                except queue.Empty as exc:
                    raise TimeoutError(
                        f"Market Bulletin figure {job['figure_id']} exceeded {self.timeout} seconds"
                    ) from exc
                if response.get("worker_exited"):
                    if self.error_reader is not None:
                        self.error_reader.join(timeout=1)
                    raise RuntimeError(
                        f"Market Bulletin figure worker exited: {self.stderr_tail.strip()}"
                    )
                if "error" in response:
                    raise RuntimeError(str(response["error"]))
                result = response["result"]
                if any(
                    result.get(key) != job[key]
                    for key in ("run_id", "figure_id", "analytical_fingerprint")
                ):
                    raise RuntimeError("Market Bulletin figure response identity mismatch")
                return result
            except Exception:
                self.close()
                if attempt:
                    raise
        raise RuntimeError("Unreachable RenderWorker retry loop exit")


if __name__ == "__main__":
    _serve()
