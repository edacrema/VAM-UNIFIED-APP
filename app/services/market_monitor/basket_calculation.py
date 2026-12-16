from __future__ import annotations

from dataclasses import dataclass, field
import json
import math
import re
from typing import Any, Iterable, Mapping, Optional, Sequence

import numpy as np
import pandas as pd

from app.services.market_monitor.i18n import t as i18n_t

_NON_RETAIL_PRICE_TYPES = frozenset({"wholesale", "farm gate", "farmgate", "producer"})
_NON_CONVERTIBLE_UNIT_TOKENS = frozenset(
    {
        "day",
        "days",
        "month",
        "months",
        "week",
        "weeks",
        "piece",
        "pieces",
        "pcs",
        "pc",
        "head",
        "heads",
        "unit",
        "units",
        "egg",
        "eggs",
        "loaf",
        "loaves",
        "bunch",
        "bunches",
        "pair",
        "pairs",
        "dozen",
    }
)
_MASS_UNIT_RE = re.compile(
    r"^\s*(?:(?P<qty>\d+(?:\.\d+)?)\s*)?(?P<unit>kg|kilogram|kilograms|g|gm|gram|grams|mt|ton|tonne|tonnes|lb|lbs|pound|pounds)\s*$",
    re.IGNORECASE,
)
_VOL_UNIT_RE = re.compile(
    r"^\s*(?:(?P<qty>\d+(?:\.\d+)?)\s*)?(?P<unit>l|lt|ltr|liter|liters|litre|litres|ml|milliliter|milliliters|millilitre|millilitres|cl|gal|gallon|gallons)\s*$",
    re.IGNORECASE,
)
_MASS_TO_KG = {
    "kg": 1.0,
    "kilogram": 1.0,
    "kilograms": 1.0,
    "g": 0.001,
    "gm": 0.001,
    "gram": 0.001,
    "grams": 0.001,
    "mt": 1000.0,
    "ton": 1000.0,
    "tonne": 1000.0,
    "tonnes": 1000.0,
    "lb": 0.45359237,
    "lbs": 0.45359237,
    "pound": 0.45359237,
    "pounds": 0.45359237,
}
_VOL_TO_L = {
    "l": 1.0,
    "lt": 1.0,
    "ltr": 1.0,
    "liter": 1.0,
    "liters": 1.0,
    "litre": 1.0,
    "litres": 1.0,
    "ml": 0.001,
    "milliliter": 0.001,
    "milliliters": 0.001,
    "millilitre": 0.001,
    "millilitres": 0.001,
    "cl": 0.01,
    "gal": 3.785411784,
    "gallon": 3.785411784,
    "gallons": 3.785411784,
}


def unit_measure_and_factor(
    unit_id: Optional[int],
    unit_name: str,
    *,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> tuple[Optional[str], Optional[float]]:
    """Resolve physical measure family ('mass'|'volume'|'catalog') and kg/L factor."""
    resolved_name = (unit_name or "").strip()
    if not resolved_name and unit_id is not None and unit_names_by_id:
        resolved_name = str(unit_names_by_id.get(unit_id) or "").strip()

    lowered = resolved_name.casefold()
    tokens = {tok for tok in re.split(r"[^a-z]+", lowered) if tok}
    if tokens and tokens & _NON_CONVERTIBLE_UNIT_TOKENS:
        return None, None

    family: Optional[str] = None
    parsed_factor: Optional[float] = None
    m_mass = _MASS_UNIT_RE.match(resolved_name)
    if m_mass:
        family = "mass"
        qty = float(m_mass.group("qty")) if m_mass.group("qty") else 1.0
        parsed_factor = qty * _MASS_TO_KG[m_mass.group("unit").casefold()]
    else:
        m_vol = _VOL_UNIT_RE.match(resolved_name)
        if m_vol:
            family = "volume"
            qty = float(m_vol.group("qty")) if m_vol.group("qty") else 1.0
            parsed_factor = qty * _VOL_TO_L[m_vol.group("unit").casefold()]

    catalog_factor: Optional[float] = None
    if unit_id is not None and unit_conversions:
        raw_conv = unit_conversions.get(int(unit_id))
        if raw_conv is not None:
            try:
                num = float(raw_conv)
                if math.isfinite(num) and num > 0.0:
                    catalog_factor = num
            except (TypeError, ValueError):
                catalog_factor = None

    if catalog_factor is not None:
        return (family or "catalog"), catalog_factor
    if parsed_factor is not None and math.isfinite(parsed_factor) and parsed_factor > 0.0:
        return family, parsed_factor
    return None, None


def unit_price_scale_factor(
    *,
    target_unit_id: Optional[int],
    target_unit_name: str,
    row_unit_id: Optional[int],
    row_unit_name: str,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> Optional[float]:
    """Return multiplier mapping a row price into the target unit, or None if incompatible."""
    target_family, target_factor = unit_measure_and_factor(
        target_unit_id,
        target_unit_name,
        unit_conversions=unit_conversions,
        unit_names_by_id=unit_names_by_id,
    )
    row_family, row_factor = unit_measure_and_factor(
        row_unit_id,
        row_unit_name,
        unit_conversions=unit_conversions,
        unit_names_by_id=unit_names_by_id,
    )
    if target_factor is None or row_factor is None or row_factor <= 0.0:
        return None
    if (
        target_family in {"mass", "volume"}
        and row_family in {"mass", "volume"}
        and target_family != row_family
    ):
        return None
    scale = target_factor / row_factor
    return scale if math.isfinite(scale) and scale > 0.0 else None


def normalize_frame_commodity_units(
    frame: pd.DataFrame,
    *,
    preferred_unit_by_id: Mapping[int, tuple[Optional[int], str]] | None = None,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    """Enforce fail-closed unit homogeneity per Commodity ID (MB-1.2).

    For each Commodity ID, locks to its preferred unit (if matched/convertible)
    or its modal/most-recent unit, converting compatible same-family rows via
    `conversion_to_kg_l` / metric scaling and dropping incompatible pack sizes
    rather than averaging heterogeneous units together.
    """
    if frame is None or frame.empty or "Commodity ID" not in frame.columns:
        return frame
    working = frame.copy()
    prices = pd.to_numeric(working["Price"], errors="coerce")
    working = working[np.isfinite(prices) & (prices > 0.0)].copy()
    if working.empty:
        return working
    if "Unit ID" not in working.columns:
        working["Unit ID"] = None
    if "Unit" not in working.columns:
        working["Unit"] = ""

    kept_chunks: list[pd.DataFrame] = []
    for cid_val, group in working.groupby("Commodity ID", sort=False):
        try:
            cid = int(cid_val)
        except (TypeError, ValueError):
            kept_chunks.append(group)
            continue

        row_uids = pd.to_numeric(group["Unit ID"], errors="coerce")
        row_unames = group["Unit"].fillna("").astype(str).str.strip()
        distinct_pairs: dict[tuple[Optional[int], str], tuple[int, pd.Timestamp]] = {}
        for idx in group.index:
            uid_v = row_uids.at[idx]
            uid = int(uid_v) if pd.notna(uid_v) else None
            uname = row_unames.at[idx]
            key = (uid, uname.casefold())
            ts = pd.Timestamp(group.at[idx, "Price Date"]) if pd.notna(group.at[idx, "Price Date"]) else pd.Timestamp.min
            cnt, latest = distinct_pairs.get(key, (0, pd.Timestamp.min))
            distinct_pairs[key] = (cnt + 1, max(latest, ts))

        if len(distinct_pairs) <= 1:
            kept_chunks.append(group)
            continue

        target_uid: Optional[int] = None
        target_uname: str = ""
        pref = (preferred_unit_by_id or {}).get(cid)
        if pref is not None and (pref[0] is not None or (pref[1] or "").strip()):
            target_uid, target_uname = pref[0], (pref[1] or "").strip()
        else:
            # Deterministic modal unit, breaking ties by most recent date then unit name.
            best_key = max(
                distinct_pairs.items(),
                key=lambda kv: (kv[1][0], kv[1][1], kv[0][0] is not None, kv[0][1]),
            )[0]
            target_uid = best_key[0]
            # Recover original casing for target_uname
            matching_names = [
                row_unames.at[i]
                for i in group.index
                if (int(row_uids.at[i]) if pd.notna(row_uids.at[i]) else None) == target_uid
                and row_unames.at[i].casefold() == best_key[1]
            ]
            target_uname = matching_names[0] if matching_names else best_key[1]

        out_rows: list[dict[str, Any]] = []
        target_uname_cf = target_uname.casefold()
        for idx in group.index:
            uid_v = row_uids.at[idx]
            uid = int(uid_v) if pd.notna(uid_v) else None
            uname = row_unames.at[idx]
            raw_price = float(group.at[idx, "Price"])
            if (target_uid is not None and uid == target_uid) or (
                target_uname_cf and uname.casefold() == target_uname_cf
            ):
                row_dict = group.loc[idx].to_dict()
                out_rows.append(row_dict)
                continue
            scale = unit_price_scale_factor(
                target_unit_id=target_uid,
                target_unit_name=target_uname,
                row_unit_id=uid,
                row_unit_name=uname,
                unit_conversions=unit_conversions,
                unit_names_by_id=unit_names_by_id,
            )
            if scale is not None:
                row_dict = group.loc[idx].to_dict()
                row_dict["Price"] = raw_price * scale
                if target_uid is not None:
                    row_dict["Unit ID"] = target_uid
                if target_uname:
                    row_dict["Unit"] = target_uname
                out_rows.append(row_dict)

        if out_rows:
            kept_chunks.append(pd.DataFrame(out_rows))
        elif pref is not None:
            # Preferred unit matched/converted zero rows: fall back to modal unit of rows
            # (still strictly single-unit, never pooling mixed units).
            best_key = max(
                distinct_pairs.items(),
                key=lambda kv: (kv[1][0], kv[1][1], kv[0][0] is not None, kv[0][1]),
            )[0]
            modal_mask = (
                (row_uids.fillna(-999999).astype(int) == (best_key[0] if best_key[0] is not None else -999999))
                & (row_unames.str.casefold() == best_key[1])
            )
            kept_chunks.append(group[modal_mask])

    if not kept_chunks:
        return working.iloc[0:0].copy()
    return pd.concat(kept_chunks, ignore_index=True)


CANONICAL_BASKET_SERIES_COLUMNS = [
    "Date",
    "BasketRole",
    "BasketVersionId",
    "BasketName",
    "ScopeType",
    "ScopeLabel",
    "Region",
    "Cost",
    "SelectedComponentCount",
    "AvailableComponentCount",
    "MissingComponentNames",
    "Complete",
]


class BasketScopeValidationError(ValueError):
    """Raised when report regions cannot satisfy a configured basket scope."""


@dataclass(frozen=True)
class BasketCalculationItem:
    commodity_id: int
    commodity_name: str
    unit_id: Optional[int]
    unit_name: str
    quantity: float
    sort_order: int
    note: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "commodity_id": self.commodity_id,
            "commodity_name": self.commodity_name,
            "databridges_unit_id": self.unit_id,
            "databridges_unit": self.unit_name,
            "weight_quantity": self.quantity,
            "sort_order": self.sort_order,
            "item_note": self.note,
        }


@dataclass(frozen=True)
class BasketCalculationSpec:
    role: str
    basket_version_id: str
    name: str
    description: Optional[str]
    scope_type: str
    configured_regions: tuple[str, ...]
    items: tuple[BasketCalculationItem, ...]

    @classmethod
    def from_snapshot(cls, snapshot: Any, *, default_role: str = "primary") -> "BasketCalculationSpec":
        role = _wire_value(_read(snapshot, "basket_role", default_role)) or default_role
        scope_type = _wire_value(_read(snapshot, "scope_type", "national")) or "national"
        raw_items = list(_read(snapshot, "items", []) or [])
        items: list[BasketCalculationItem] = []
        for index, raw in enumerate(raw_items, start=1):
            commodity_id = _int_or_none(_read(raw, "commodity_id"))
            quantity = _float_or_none(_read(raw, "weight_quantity", 1.0))
            if commodity_id is None or quantity is None or quantity <= 0:
                continue
            items.append(
                BasketCalculationItem(
                    commodity_id=commodity_id,
                    commodity_name=str(
                        _read(raw, "commodity_name_snapshot", None)
                        or _read(raw, "commodity_name", None)
                        or f"commodity_id={commodity_id}"
                    ).strip(),
                    unit_id=_int_or_none(_read(raw, "databridges_unit_id", None)),
                    unit_name=str(
                        _read(raw, "databridges_unit", None)
                        or _read(raw, "unit", None)
                        or ""
                    ).strip(),
                    quantity=float(quantity),
                    sort_order=_int_or_none(_read(raw, "sort_order", index)) or index,
                    note=_optional_text(_read(raw, "item_note", None)),
                )
            )
        items.sort(key=lambda item: (item.sort_order, item.commodity_id))
        return cls(
            role=role,
            basket_version_id=str(_read(snapshot, "basket_version_id", "") or "").strip(),
            name=str(_read(snapshot, "basket_name", None) or ("MEB" if role == "primary" else role)).strip(),
            description=_optional_text(_read(snapshot, "short_description", None)),
            scope_type=scope_type,
            configured_regions=tuple(
                str(item).strip() for item in (_read(snapshot, "regions", []) or []) if str(item).strip()
            ),
            items=tuple(items),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "basket_role": self.role,
            "basket_version_id": self.basket_version_id,
            "basket_name": self.name,
            "short_description": self.description,
            "scope_type": self.scope_type,
            "regions": list(self.configured_regions),
            "items": [item.to_dict() for item in self.items],
        }


@dataclass
class BasketCalculationResult:
    national: pd.DataFrame
    regional: pd.DataFrame
    summaries: dict[str, pd.DataFrame]
    applicable_regions: dict[str, list[str]]
    warnings: list[str] = field(default_factory=list)

    def records(self, kind: str) -> list[dict[str, Any]]:
        frame = self.national if kind == "national" else self.regional
        if frame.empty:
            return []
        records = frame.copy()
        records["Date"] = pd.to_datetime(records["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
        return json.loads(records.to_json(orient="records"))


def legacy_primary_spec(items: Sequence[Mapping[str, Any]], *, basket_version_id: str = "") -> BasketCalculationSpec:
    return BasketCalculationSpec.from_snapshot(
        {
            "basket_role": "primary",
            "basket_version_id": basket_version_id,
            "basket_name": "MEB",
            "scope_type": "national",
            "regions": [],
            "items": list(items),
        }
    )


def canonicalize_run_regions(
    requested_regions: Optional[Sequence[str]],
    available_regions: Sequence[str],
) -> list[str]:
    available = _dedupe_text(available_regions)
    lookup = {item.casefold(): item for item in available}
    requested = _dedupe_text(requested_regions or [])
    if not requested:
        return available
    canonical: list[str] = []
    unknown: list[str] = []
    for item in requested:
        match = lookup.get(item.casefold())
        if match is None:
            unknown.append(item)
        elif match not in canonical:
            canonical.append(match)
    if unknown:
        raise BasketScopeValidationError(
            "Unknown report region(s): " + ", ".join(unknown) + ". Refresh country metadata and select available regions."
        )
    return canonical


def resolve_spec_regions(
    spec: BasketCalculationSpec,
    *,
    run_regions: Sequence[str],
    available_regions: Sequence[str],
) -> list[str]:
    if spec.scope_type == "national":
        return []
    available_lookup = {item.casefold(): item for item in _dedupe_text(available_regions)}
    run_keys = {item.casefold() for item in run_regions}
    configured: list[str] = []
    for raw in spec.configured_regions:
        canonical = available_lookup.get(raw.casefold(), raw)
        if canonical.casefold() in run_keys and canonical not in configured:
            configured.append(canonical)
    if not configured:
        role_label = "Secondary" if spec.role == "secondary" else "Primary"
        suffix = " Uncheck it to run the primary basket only." if spec.role == "secondary" else ""
        raise BasketScopeValidationError(
            f"{role_label} basket {spec.name!r} has no overlap between its configured regions and the report regions.{suffix}"
        )
    return configured


def calculate_basket_series(
    price_frame: pd.DataFrame,
    specs: Sequence[BasketCalculationSpec],
    *,
    full_date_index: pd.DatetimeIndex,
    run_regions: Optional[Sequence[str]],
    available_regions: Sequence[str],
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
    language: str = "en",
) -> BasketCalculationResult:
    normalized_run_regions = canonicalize_run_regions(run_regions, available_regions)
    working = _prepare_price_frame(price_frame)
    national_rows: list[dict[str, Any]] = []
    regional_rows: list[dict[str, Any]] = []
    summaries: dict[str, pd.DataFrame] = {}
    applicable: dict[str, list[str]] = {}
    warnings: list[str] = []

    for spec in specs:
        spec_regions = resolve_spec_regions(
            spec,
            run_regions=normalized_run_regions,
            available_regions=available_regions,
        )
        applicable[spec.role] = list(
            normalized_run_regions if spec.scope_type == "national" else spec_regions
        )
        if any(item.unit_id is None and not item.unit_name for item in spec.items):
            warnings.append(
                f"{spec.role.title()} basket {spec.name!r} contains legacy component unit metadata; "
                "commodity-level matching was used only for components without a configured unit."
            )
        warnings.extend(
            _unit_drift_warnings(
                working,
                spec,
                unit_conversions=unit_conversions,
                unit_names_by_id=unit_names_by_id,
            )
        )

        mean_index = _ComponentMeanIndex(
            working,
            spec.items,
            unit_conversions=unit_conversions,
            unit_names_by_id=unit_names_by_id,
        )
        if spec.scope_type == "national":
            for date in full_date_index:
                national_rows.append(
                    _series_row(
                        mean_index, spec, pd.Timestamp(date), region=None, language=language
                    )
                )
            for region in normalized_run_regions:
                for date in full_date_index:
                    regional_rows.append(
                        _series_row(
                            mean_index, spec, pd.Timestamp(date), region=region, language=language
                        )
                    )
        else:
            for region in spec_regions:
                for date in full_date_index:
                    regional_rows.append(
                        _series_row(
                            mean_index, spec, pd.Timestamp(date), region=region, language=language
                        )
                    )

        spec_national = [row for row in national_rows if row["BasketRole"] == spec.role]
        spec_regional = [row for row in regional_rows if row["BasketRole"] == spec.role]
        summaries[spec.role] = _build_summary_frame(
            spec,
            national_rows=spec_national,
            regional_rows=spec_regional,
            applicable_regions=spec_regions,
            full_date_index=full_date_index,
            language=language,
        )

    return BasketCalculationResult(
        national=_rows_frame(national_rows),
        regional=_rows_frame(regional_rows),
        summaries=summaries,
        applicable_regions=applicable,
        warnings=_dedupe_text(warnings),
    )


def missing_required_commodity_ids(
    price_frame: pd.DataFrame,
    specs: Sequence[BasketCalculationSpec],
    *,
    months: Sequence[pd.Timestamp],
    run_regions: Optional[Sequence[str]],
    available_regions: Sequence[str],
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> list[int]:
    normalized_run_regions = canonicalize_run_regions(run_regions, available_regions)
    working = _prepare_price_frame(price_frame)
    missing: list[int] = []
    for spec in specs:
        regions = resolve_spec_regions(spec, run_regions=normalized_run_regions, available_regions=available_regions)
        contexts: list[Optional[str]] = [None] if spec.scope_type == "national" else list(regions)
        for item in spec.items:
            if any(
                not _component_has_price(
                    working,
                    item,
                    pd.Timestamp(month),
                    region,
                    unit_conversions=unit_conversions,
                    unit_names_by_id=unit_names_by_id,
                )
                for month in months
                for region in contexts
            ):
                missing.append(item.commodity_id)
    return _dedupe_ints(missing)


def calculate_basket_statistics(
    price_frame: pd.DataFrame,
    specs: Sequence[BasketCalculationSpec],
    calculation: BasketCalculationResult,
    *,
    target_date: pd.Timestamp,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
    language: str = "en",
) -> dict[str, Optional[dict[str, Any]]]:
    working = _prepare_price_frame(price_frame)
    output: dict[str, Optional[dict[str, Any]]] = {"primary": None, "secondary": None}
    for spec in specs:
        summary = calculation.summaries.get(spec.role, pd.DataFrame())
        stats = _statistics_for_frame(summary, target_date, spec)
        stats["applicable_regions"] = list(calculation.applicable_regions.get(spec.role, []))
        stats["scope_label"] = (
            i18n_t(language, "basket.scope.national")
            if spec.scope_type == "national"
            else i18n_t(language, "basket.scope.selected_regions_avg")
        )
        stats["component_contributions"] = _component_contributions(
            working,
            spec,
            target_date,
            regions=calculation.applicable_regions.get(spec.role, []),
            unit_conversions=unit_conversions,
            unit_names_by_id=unit_names_by_id,
        )
        regional_stats: dict[str, Any] = {}
        if not calculation.regional.empty:
            role_rows = calculation.regional[calculation.regional["BasketRole"] == spec.role]
            for region in _dedupe_text(role_rows["Region"].dropna().astype(str).tolist()):
                regional_stats[region] = _statistics_for_frame(
                    role_rows[role_rows["Region"] == region],
                    target_date,
                    spec,
                    scope_label=region,
                )
        stats["regional_statistics"] = regional_stats
        output[spec.role] = stats
    return output


def apply_primary_food_basket_aliases(
    df_national: pd.DataFrame,
    df_regional: pd.DataFrame,
    calculation: BasketCalculationResult,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    national = df_national.copy()
    regional = df_regional.copy()
    primary_summary = calculation.summaries.get("primary")
    primary_national = calculation.national[
        calculation.national["BasketRole"] == "primary"
    ] if not calculation.national.empty else pd.DataFrame()
    if primary_national.empty:
        national["FoodBasket"] = np.nan
    else:
        values = primary_national.set_index("Date")["Cost"]
        national["FoodBasket"] = values.reindex(pd.to_datetime(national.index)).to_numpy()

    if "Date" in regional.columns and "Region" in regional.columns:
        primary_regional = calculation.regional[
            calculation.regional["BasketRole"] == "primary"
        ] if not calculation.regional.empty else pd.DataFrame()
        regional = regional.drop(columns=["FoodBasket"], errors="ignore")
        if primary_regional.empty:
            regional["FoodBasket"] = np.nan
        else:
            alias = primary_regional[["Date", "Region", "Cost"]].rename(columns={"Cost": "FoodBasket"})
            regional["Date"] = pd.to_datetime(regional["Date"], errors="coerce")
            regional = regional.merge(alias, on=["Date", "Region"], how="left")
    elif primary_summary is not None:
        regional["FoodBasket"] = np.nan
    return national, regional


def target_coverage_gaps(
    specs: Sequence[BasketCalculationSpec],
    calculation: BasketCalculationResult,
    *,
    target_date: pd.Timestamp,
) -> list[dict[str, Any]]:
    gaps: list[dict[str, Any]] = []
    target = pd.Timestamp(target_date).to_period("M").to_timestamp()
    for spec in specs:
        if spec.scope_type == "national":
            rows = calculation.national[
                (calculation.national["BasketRole"] == spec.role)
                & (pd.to_datetime(calculation.national["Date"]) == target)
            ] if not calculation.national.empty else pd.DataFrame()
        else:
            rows = calculation.regional[
                (calculation.regional["BasketRole"] == spec.role)
                & (pd.to_datetime(calculation.regional["Date"]) == target)
            ] if not calculation.regional.empty else pd.DataFrame()
        for row in rows.to_dict(orient="records"):
            if bool(row.get("Complete")):
                continue
            gaps.append(
                {
                    "basket_role": spec.role,
                    "basket_version_id": spec.basket_version_id,
                    "basket_name": spec.name,
                    "scope_type": spec.scope_type,
                    "scope_label": row.get("ScopeLabel"),
                    "region": row.get("Region"),
                    "missing_component_names": list(row.get("MissingComponentNames") or []),
                }
            )
    return gaps


class _ComponentMeanIndex:
    """Precomputed per-component monthly mean prices with fail-closed unit locking.

    Enforces MB-1.2 unit integrity:
    1. Exact locked `unit_id` match
    2. Exact normalized `unit_name` match
    3. Deterministic `conversion_to_kg_l` / metric same-family scale conversion
    4. Fail closed (no silent unit-agnostic fallback when a unit is configured)
    """

    def __init__(
        self,
        frame: pd.DataFrame,
        items: Sequence[BasketCalculationItem],
        *,
        unit_conversions: Mapping[int, float] | None = None,
        unit_names_by_id: Mapping[int, str] | None = None,
    ) -> None:
        self._national: list[dict[Any, Optional[float]]] = [{} for _ in items]
        self._regional: list[dict[Any, Optional[float]]] = [{} for _ in items]
        if frame is None or frame.empty or not items:
            return
        commodity_ids = pd.to_numeric(frame["Commodity ID"], errors="coerce")
        unit_ids = pd.to_numeric(frame["Unit ID"], errors="coerce")
        unit_names = frame["Unit"].astype(str).str.strip().str.casefold()
        base = pd.DataFrame(
            {
                "month": frame["Price Date"],
                "region_cf": frame["Admin 1"].astype(str).str.casefold(),
                "price": frame["Price"],
            }
        )
        for item_index, item in enumerate(items):
            item_mask = commodity_ids == item.commodity_id
            if not bool(item_mask.any()):
                continue
            tier_entries: list[tuple[pd.Series, Optional[pd.Series]]] = []
            has_configured_unit = item.unit_id is not None or bool(item.unit_name)
            if item.unit_id is not None:
                tier_entries.append((item_mask & (unit_ids == item.unit_id), None))
            if item.unit_name:
                tier_entries.append((item_mask & (unit_names == item.unit_name.casefold()), None))
            if has_configured_unit:
                conv_mask, conv_prices = _convertible_tier(
                    frame,
                    item_mask=item_mask,
                    item=item,
                    unit_ids=unit_ids,
                    unit_names=unit_names,
                    unit_conversions=unit_conversions,
                    unit_names_by_id=unit_names_by_id,
                )
                if bool(conv_mask.any()):
                    tier_entries.append((conv_mask, conv_prices))
            else:
                # Only legacy basket items carrying neither unit_id nor unit_name
                # fall back to commodity-level rows.
                tier_entries.append((item_mask, None))
            self._national[item_index] = _first_tier_means(base, tier_entries, ["month"])
            self._regional[item_index] = _first_tier_means(base, tier_entries, ["region_cf", "month"])

    def mean_price(self, item_index: int, month: pd.Timestamp, region: Optional[str]) -> Optional[float]:
        if region is None:
            return self._national[item_index].get(month)
        return self._regional[item_index].get((str(region).casefold(), month))


def _convertible_tier(
    frame: pd.DataFrame,
    *,
    item_mask: pd.Series,
    item: BasketCalculationItem,
    unit_ids: pd.Series,
    unit_names: pd.Series,
    unit_conversions: Mapping[int, float] | None,
    unit_names_by_id: Mapping[int, str] | None,
) -> tuple[pd.Series, pd.Series]:
    """Compute a mask & converted price series for unit-convertible commodity rows."""
    converted = pd.Series(np.nan, index=frame.index, dtype=float)
    matched = pd.Series(False, index=frame.index, dtype=bool)
    subset_idx = frame.index[item_mask]
    if len(subset_idx) == 0:
        return matched, converted
    scale_cache: dict[tuple[Optional[int], str], Optional[float]] = {}
    for idx in subset_idx:
        raw_uid = unit_ids.at[idx]
        row_uid = int(raw_uid) if pd.notna(raw_uid) else None
        row_uname = str(unit_names.at[idx] or "")
        key = (row_uid, row_uname)
        if key not in scale_cache:
            scale_cache[key] = unit_price_scale_factor(
                target_unit_id=item.unit_id,
                target_unit_name=item.unit_name,
                row_unit_id=row_uid,
                row_unit_name=row_uname,
                unit_conversions=unit_conversions,
                unit_names_by_id=unit_names_by_id,
            )
        scale = scale_cache[key]
        if scale is None:
            continue
        raw_price = frame.at[idx, "Price"]
        if pd.notna(raw_price) and math.isfinite(float(raw_price)) and float(raw_price) > 0.0:
            converted.at[idx] = float(raw_price) * scale
            matched.at[idx] = True
    return matched, converted


def _first_tier_means(
    base: pd.DataFrame,
    tier_entries: Sequence[tuple[pd.Series, Optional[pd.Series]]],
    keys: list[str],
) -> dict[Any, Optional[float]]:
    """Mean price per group taken from the first tier with rows for that group."""
    means: dict[Any, Optional[float]] = {}
    for mask, override_price in tier_entries:
        subset = base[mask]
        if subset.empty:
            continue
        if override_price is not None:
            subset = subset.copy()
            subset["price"] = override_price.loc[subset.index]
        grouped = subset.groupby(keys, sort=False)["price"].mean()
        for key, value in grouped.items():
            if key in means:
                continue
            means[key] = float(value) if pd.notna(value) and math.isfinite(float(value)) and float(value) > 0.0 else None
    return means


def _series_row(
    mean_index: _ComponentMeanIndex,
    spec: BasketCalculationSpec,
    date: pd.Timestamp,
    *,
    region: Optional[str],
    language: str = "en",
) -> dict[str, Any]:
    month_key = pd.Timestamp(date).to_period("M").to_timestamp()
    contributions: list[Optional[float]] = []
    missing: list[str] = []
    for item_index, item in enumerate(spec.items):
        mean_price = mean_index.mean_price(item_index, month_key, region)
        if mean_price is None:
            contributions.append(None)
            missing.append(item.commodity_name)
        else:
            contributions.append(float(mean_price) * item.quantity)
    complete = bool(spec.items) and not missing
    cost = round(float(sum(value for value in contributions if value is not None)), 2) if complete else None
    scope_label = (
        i18n_t(language, "basket.scope.national")
        if spec.scope_type == "national" and region is None
        else (
            region
            if region is not None
            else i18n_t(language, "basket.scope.selected_regions_avg")
        )
    )
    return {
        "Date": month_key,
        "BasketRole": spec.role,
        "BasketVersionId": spec.basket_version_id,
        "BasketName": spec.name,
        "ScopeType": spec.scope_type,
        "ScopeLabel": scope_label,
        "Region": region,
        "Cost": cost,
        "SelectedComponentCount": len(spec.items),
        "AvailableComponentCount": len(spec.items) - len(missing),
        "MissingComponentNames": missing,
        "Complete": complete,
    }


def _build_summary_frame(
    spec: BasketCalculationSpec,
    *,
    national_rows: Sequence[dict[str, Any]],
    regional_rows: Sequence[dict[str, Any]],
    applicable_regions: Sequence[str],
    full_date_index: pd.DatetimeIndex,
    language: str = "en",
) -> pd.DataFrame:
    if spec.scope_type == "national":
        return _rows_frame(national_rows)
    rows: list[dict[str, Any]] = []
    for date in full_date_index:
        date_value = pd.Timestamp(date).to_period("M").to_timestamp()
        matches = [row for row in regional_rows if pd.Timestamp(row["Date"]) == date_value]
        missing_names = [
            item.commodity_name
            for item in spec.items
            if any(item.commodity_name in (row.get("MissingComponentNames") or []) for row in matches)
        ]
        complete = len(matches) == len(applicable_regions) and bool(matches) and all(row["Complete"] for row in matches)
        cost = round(float(np.mean([row["Cost"] for row in matches])), 2) if complete else None
        rows.append(
            {
                "Date": date_value,
                "BasketRole": spec.role,
                "BasketVersionId": spec.basket_version_id,
                "BasketName": spec.name,
                "ScopeType": spec.scope_type,
                "ScopeLabel": i18n_t(language, "basket.scope.selected_regions_avg"),
                "Region": None,
                "Cost": cost,
                "SelectedComponentCount": len(spec.items),
                "AvailableComponentCount": len(spec.items) - len(missing_names),
                "MissingComponentNames": missing_names,
                "Complete": complete,
            }
        )
    return _rows_frame(rows)


def _statistics_for_frame(
    frame: pd.DataFrame,
    target_date: pd.Timestamp,
    spec: BasketCalculationSpec,
    *,
    scope_label: Optional[str] = None,
) -> dict[str, Any]:
    target = pd.Timestamp(target_date).to_period("M").to_timestamp()
    previous = target - pd.DateOffset(months=1)
    year_ago = target - pd.DateOffset(years=1)
    current = _row_at(frame, target)
    mom = _row_at(frame, previous)
    yoy = _row_at(frame, year_ago)
    current_complete = bool(current and current.get("Complete"))
    mom_complete = bool(mom and mom.get("Complete"))
    yoy_complete = bool(yoy and yoy.get("Complete"))
    current_cost = _float_or_none(current.get("Cost")) if current_complete and current else None
    mom_cost = _float_or_none(mom.get("Cost")) if mom_complete and mom else None
    yoy_cost = _float_or_none(yoy.get("Cost")) if yoy_complete and yoy else None
    missing = list(current.get("MissingComponentNames") or []) if current else [item.commodity_name for item in spec.items]
    available_names = [item.commodity_name for item in spec.items if item.commodity_name not in missing]
    stats = {
        "current_cost": _round_or_none(current_cost, 2),
        "current_price": _round_or_none(current_cost, 2),
        "mom_change_pct": _pct_change(current_cost, mom_cost),
        "yoy_change_pct": _pct_change(current_cost, yoy_cost),
        "current_complete": current_complete,
        "mom_complete": current_complete and mom_complete,
        "yoy_complete": current_complete and yoy_complete,
        "mom_reference_complete": mom_complete,
        "yoy_reference_complete": yoy_complete,
        "selected_component_count": len(spec.items),
        "selected_component_names": [item.commodity_name for item in spec.items],
        "configured_component_count": len(spec.items),
        "configured_component_names": [item.commodity_name for item in spec.items],
        "available_component_count": len(available_names),
        "available_component_names": available_names,
        "latest_component_count": len(available_names),
        "latest_component_names": available_names,
        "missing_component_names": missing,
        "missing_latest_component_names": missing,
        "scope_label": scope_label or (current.get("ScopeLabel") if current else None),
    }
    return stats


def _component_contributions(
    frame: pd.DataFrame,
    spec: BasketCalculationSpec,
    target_date: pd.Timestamp,
    *,
    regions: Sequence[str],
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> list[dict[str, Any]]:
    target = pd.Timestamp(target_date).to_period("M").to_timestamp()
    summary_contexts: list[Optional[str]] = [None] if spec.scope_type == "national" else list(regions)
    per_item: list[tuple[BasketCalculationItem, list[dict[str, Any]], list[dict[str, Any]]]] = []
    for item in spec.items:
        summary_values: list[dict[str, Any]] = []
        for region in summary_contexts:
            price = _component_mean_price(
                frame,
                item,
                target,
                region,
                unit_conversions=unit_conversions,
                unit_names_by_id=unit_names_by_id,
            )
            value = None if price is None else float(price) * item.quantity
            summary_values.append(
                {
                    "region": region,
                    "mean_price": _round_or_none(price, 2),
                    "absolute_contribution": _round_or_none(value, 2),
                }
            )
        by_region: list[dict[str, Any]] = []
        for region in regions:
            price = _component_mean_price(
                frame,
                item,
                target,
                region,
                unit_conversions=unit_conversions,
                unit_names_by_id=unit_names_by_id,
            )
            value = None if price is None else float(price) * item.quantity
            by_region.append(
                {
                    "region": region,
                    "mean_price": _round_or_none(price, 2),
                    "absolute_contribution": _round_or_none(value, 2),
                }
            )
        per_item.append((item, summary_values, by_region))
    complete = bool(per_item) and all(
        all(entry["absolute_contribution"] is not None for entry in summary_values)
        for _item, summary_values, _by_region in per_item
    )
    absolute_values: list[Optional[float]] = []
    for _item, summary_values, _by_region in per_item:
        values = [
            entry["absolute_contribution"]
            for entry in summary_values
            if entry["absolute_contribution"] is not None
        ]
        absolute_values.append(float(np.mean(values)) if complete and values else None)
    total = sum(value for value in absolute_values if value is not None) if complete else None
    output: list[dict[str, Any]] = []
    for (item, _summary_values, by_region), absolute in zip(per_item, absolute_values):
        if total and absolute is not None:
            share = round(absolute / total * 100.0, 1)
        else:
            share = None
        output.append(
            {
                "commodity_id": item.commodity_id,
                "commodity_name": item.commodity_name,
                "unit_id": item.unit_id,
                "unit": item.unit_name,
                "quantity": item.quantity,
                "absolute_contribution": _round_or_none(absolute, 2),
                "share_pct": share,
                "by_region": by_region,
            }
        )
    return output


def _prepare_price_frame(frame: pd.DataFrame) -> pd.DataFrame:
    if frame is None or frame.empty:
        return pd.DataFrame(columns=["Commodity ID", "Price Date", "Price", "Admin 1", "Unit ID", "Unit"])
    working = frame.copy()
    working["Price Date"] = pd.to_datetime(working["Price Date"], errors="coerce").dt.to_period("M").dt.to_timestamp()
    prices = pd.to_numeric(working["Price"], errors="coerce")
    invalid_price = (~np.isfinite(prices)) | (prices <= 0.0)
    prices = prices.mask(invalid_price, np.nan)
    working["Price"] = prices
    if "Price Type" in working.columns:
        pt = working["Price Type"].fillna("").astype(str).str.strip().str.casefold()
        has_any_price_type = bool((pt != "").any())
        if has_any_price_type:
            working = working[pt == "retail"].copy()
    if "Unit ID" not in working.columns:
        working["Unit ID"] = None
    if "Unit" not in working.columns:
        working["Unit"] = ""
    return working


def _unit_drift_warnings(
    frame: pd.DataFrame,
    spec: BasketCalculationSpec,
    *,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> list[str]:
    """Report components whose cached price rows do not match or convert to the configured unit."""
    if frame.empty:
        return []
    warnings: list[str] = []
    commodity_ids = pd.to_numeric(frame["Commodity ID"], errors="coerce")
    unit_ids = pd.to_numeric(frame["Unit ID"], errors="coerce")
    unit_names = frame["Unit"].astype(str).str.strip().str.casefold()
    for item in spec.items:
        if item.unit_id is None and not item.unit_name:
            continue
        commodity_mask = commodity_ids == item.commodity_id
        if not bool(commodity_mask.any()):
            continue
        exact_id_match = item.unit_id is not None and bool((unit_ids[commodity_mask] == item.unit_id).any())
        exact_name_match = bool(item.unit_name) and bool((unit_names[commodity_mask] == item.unit_name.casefold()).any())
        if exact_id_match or exact_name_match:
            continue
        conv_mask, _ = _convertible_tier(
            frame,
            item_mask=commodity_mask,
            item=item,
            unit_ids=unit_ids,
            unit_names=unit_names,
            unit_conversions=unit_conversions,
            unit_names_by_id=unit_names_by_id,
        )
        if bool(conv_mask.any()):
            continue
        unit_desc = item.unit_name or (f"id {item.unit_id}" if item.unit_id is not None else "configured unit")
        warnings.append(
            f"{spec.role.title()} basket {spec.name!r}: cached prices for "
            f"{item.commodity_name} do not match the configured unit "
            f"({unit_desc}); incompatible rows were excluded (fail-closed)."
        )
    return warnings


def _component_rows(
    frame: pd.DataFrame,
    item: BasketCalculationItem,
    date: pd.Timestamp,
    region: Optional[str],
    *,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    if frame.empty:
        return frame
    rows = frame[
        (pd.to_numeric(frame["Commodity ID"], errors="coerce") == item.commodity_id)
        & (frame["Price Date"] == pd.Timestamp(date).to_period("M").to_timestamp())
    ]
    if region is not None:
        rows = rows[rows["Admin 1"].astype(str).str.casefold() == str(region).casefold()]
    if rows.empty:
        return rows

    has_configured_unit = item.unit_id is not None or bool(item.unit_name)
    if has_configured_unit:
        matching = pd.DataFrame(columns=rows.columns)
        if item.unit_id is not None:
            matching = rows[pd.to_numeric(rows["Unit ID"], errors="coerce") == item.unit_id]
        if matching.empty and item.unit_name:
            matching = rows[rows["Unit"].astype(str).str.strip().str.casefold() == item.unit_name.casefold()]
        if matching.empty:
            row_uids = pd.to_numeric(rows["Unit ID"], errors="coerce")
            row_unames = rows["Unit"].astype(str).str.strip().str.casefold()
            conv_mask, conv_prices = _convertible_tier(
                rows,
                item_mask=pd.Series(True, index=rows.index, dtype=bool),
                item=item,
                unit_ids=row_uids,
                unit_names=row_unames,
                unit_conversions=unit_conversions,
                unit_names_by_id=unit_names_by_id,
            )
            if bool(conv_mask.any()):
                matching = rows[conv_mask].copy()
                matching["Price"] = conv_prices.loc[matching.index]
        rows = matching

    prices = pd.to_numeric(rows["Price"], errors="coerce")
    return rows[np.isfinite(prices) & (prices > 0.0)]


def _component_mean_price(
    frame: pd.DataFrame,
    item: BasketCalculationItem,
    date: pd.Timestamp,
    region: Optional[str],
    *,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> Optional[float]:
    rows = _component_rows(
        frame,
        item,
        date,
        region,
        unit_conversions=unit_conversions,
        unit_names_by_id=unit_names_by_id,
    )
    if rows.empty:
        return None
    value = pd.to_numeric(rows["Price"], errors="coerce").mean()
    return None if pd.isna(value) or not math.isfinite(float(value)) or float(value) <= 0.0 else float(value)


def _component_has_price(
    frame: pd.DataFrame,
    item: BasketCalculationItem,
    date: pd.Timestamp,
    region: Optional[str],
    *,
    unit_conversions: Mapping[int, float] | None = None,
    unit_names_by_id: Mapping[int, str] | None = None,
) -> bool:
    return (
        _component_mean_price(
            frame,
            item,
            date,
            region,
            unit_conversions=unit_conversions,
            unit_names_by_id=unit_names_by_id,
        )
        is not None
    )


def _row_at(frame: pd.DataFrame, date: pd.Timestamp) -> Optional[dict[str, Any]]:
    if frame is None or frame.empty:
        return None
    matches = frame[pd.to_datetime(frame["Date"], errors="coerce") == pd.Timestamp(date)]
    return matches.iloc[0].to_dict() if not matches.empty else None


def _rows_frame(rows: Sequence[dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=CANONICAL_BASKET_SERIES_COLUMNS)
    frame = pd.DataFrame(list(rows), columns=CANONICAL_BASKET_SERIES_COLUMNS)
    frame["Date"] = pd.to_datetime(frame["Date"], errors="coerce")
    return frame.sort_values(["Date", "BasketRole", "Region"], na_position="first").reset_index(drop=True)


def _pct_change(current: Optional[float], reference: Optional[float]) -> Optional[float]:
    if current is None or reference in (None, 0):
        return None
    return round((float(current) - float(reference)) / float(reference) * 100.0, 1)


def _read(value: Any, key: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        return value.get(key, default)
    return getattr(value, key, default)


def _wire_value(value: Any) -> str:
    raw = getattr(value, "value", value)
    return str(raw or "").strip().lower()


def _optional_text(value: Any) -> Optional[str]:
    text = str(value or "").strip()
    return text or None


def _int_or_none(value: Any) -> Optional[int]:
    try:
        return int(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _float_or_none(value: Any) -> Optional[float]:
    try:
        parsed = float(value) if value not in (None, "") else None
        return None if parsed is not None and np.isnan(parsed) else parsed
    except (TypeError, ValueError):
        return None


def _round_or_none(value: Any, digits: int) -> Optional[float]:
    parsed = _float_or_none(value)
    return None if parsed is None else round(parsed, digits)


def _dedupe_text(values: Iterable[Any]) -> list[str]:
    seen: set[str] = set()
    output: list[str] = []
    for value in values:
        text = str(value or "").strip()
        key = text.casefold()
        if not text or key in seen:
            continue
        seen.add(key)
        output.append(text)
    return output


def _dedupe_ints(values: Iterable[Any]) -> list[int]:
    seen: set[int] = set()
    output: list[int] = []
    for value in values:
        parsed = _int_or_none(value)
        if parsed is None or parsed in seen:
            continue
        seen.add(parsed)
        output.append(parsed)
    return output
