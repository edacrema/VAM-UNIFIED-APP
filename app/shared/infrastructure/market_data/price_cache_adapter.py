"""Concrete PriceDataPort adapter over SqlPriceCacheRepository and DataBridgesClientAdapter."""

from __future__ import annotations

import math
import os
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import replace
from datetime import date, datetime
from typing import Any

from sqlalchemy.engine import Engine

from app.services.price_cache.config import load_price_cache_config
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.repository import PriceCacheRepository
from app.services.price_cache.row_hygiene import (
    current_month_start_utc,
    deduplicate_monthly_price_rows,
    enrich_price_rows_with_metadata,
    filter_future_monthly_price_rows,
    filter_real_monthly_price_rows,
    price_deduplication_key,
)
from app.services.price_cache.schemas import MonthlyPriceRecord, UnitRecord
from app.services.price_cache.sql_repository import (
    SqlPriceCacheRepository,
    create_price_cache_engine,
)

DEFAULT_EXTERNAL_BUDGET_SECONDS = 60.0


def _safe_error(exc: BaseException) -> str:
    text = str(exc).strip() or exc.__class__.__name__
    text = re.sub(
        r"(?i)(api[_-]?secret|client[_-]?secret|api[_-]?key|token|authorization)[=:]\S+",
        r"\1=<redacted>",
        text,
    )
    if len(text) > 500:
        text = text[:497] + "..."
    return text


def _iso_date(value: Any) -> str | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]


def _iso_datetime(value: Any) -> str | None:
    if value in (None, ""):
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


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


def _to_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def _optional_text(value: Any) -> str | None:
    if value in (None, ""):
        return None
    text = str(value).strip()
    return text or None


def _unit_to_dict(unit: UnitRecord) -> dict[str, Any]:
    return {
        "cache_version_id": unit.cache_version_id,
        "commodity_unit_id": int(unit.commodity_unit_id),
        "commodity_unit_name": str(unit.commodity_unit_name),
        "conversion_to_kg_l": unit.conversion_to_kg_l,
        "active": bool(unit.active),
    }


def _monthly_record_to_dict(row: MonthlyPriceRecord) -> dict[str, Any]:
    return {
        "cache_version_id": str(row.cache_version_id),
        "country_iso3": str(row.country_iso3).upper(),
        "commodity_id": int(row.commodity_id),
        "market_id": int(row.market_id),
        "price_date": _iso_date(row.price_date),
        "price": float(row.price),
        "currency_id": row.currency_id,
        "currency_code": row.currency_code,
        "currency_name": row.currency_name,
        "commodity_unit_id": row.commodity_unit_id,
        "commodity_unit_name": row.commodity_unit_name,
        "price_type_id": row.price_type_id,
        "price_type_name": row.price_type_name or "",
        "price_flag": row.price_flag or "",
        "original_frequency": row.original_frequency,
        "observations": row.observations,
        "source_payload_hash": row.source_payload_hash,
        "admin1_name": row.admin1_name,
        "admin2_name": row.admin2_name,
        "market_name": row.market_name,
        "commodity_name": row.commodity_name,
        "data_source": row.data_source,
    }


def _normalized_row_to_monthly_dict(
    row: Mapping[str, Any],
    *,
    cache_version_id: str,
    source_label: str,
    default_country_iso3: str = "",
) -> dict[str, Any] | None:
    country_iso3 = str(row.get("country_iso3") or default_country_iso3 or "").upper()
    commodity_id = _to_int(row.get("commodity_id"))
    market_id = _to_int(row.get("market_id"))
    price_date = _date_obj(row.get("price_date"))
    price = _to_float(row.get("price"))
    if (
        not country_iso3
        or commodity_id is None
        or market_id is None
        or price_date is None
        or price is None
        or price <= 0
    ):
        return None
    return {
        "cache_version_id": cache_version_id,
        "country_iso3": country_iso3,
        "commodity_id": commodity_id,
        "market_id": market_id,
        "price_date": price_date.isoformat(),
        "price": price,
        "currency_id": _to_int(row.get("currency_id")),
        "currency_code": _optional_text(row.get("currency_code")),
        "currency_name": _optional_text(row.get("currency_name")),
        "commodity_unit_id": _to_int(row.get("commodity_unit_id")),
        "commodity_unit_name": _optional_text(row.get("commodity_unit_name")),
        "price_type_id": _to_int(row.get("price_type_id")),
        "price_type_name": _optional_text(row.get("price_type_name")) or "",
        "price_flag": _optional_text(row.get("price_flag")) or "",
        "original_frequency": _optional_text(row.get("original_frequency")),
        "observations": _to_int(row.get("observations")),
        "source_payload_hash": _optional_text(row.get("source_payload_hash")),
        "admin1_name": _optional_text(row.get("admin1_name")),
        "admin2_name": _optional_text(row.get("admin2_name")),
        "market_name": _optional_text(row.get("market_name")),
        "commodity_name": _optional_text(row.get("commodity_name")),
        "data_source": _optional_text(row.get("data_source")) or source_label,
    }


class PriceCacheDataAdapter:
    """Thread-safe adapter implementing `PriceDataPort` with bounded external deadlines."""

    def __init__(
        self,
        *,
        repository: PriceCacheRepository | None = None,
        engine: Engine | None = None,
        databridges_adapter: Any | None = None,
        databridges_factory: Callable[[float | None], Any] | None = None,
        environment: Mapping[str, str] | None = None,
        clock: Callable[[], float] = time.monotonic,
        current_month_fn: Callable[[], date] = current_month_start_utc,
        default_budget_seconds: float = DEFAULT_EXTERNAL_BUDGET_SECONDS,
    ) -> None:
        self._repository = repository
        self._engine = engine
        self._databridges_adapter = databridges_adapter
        self._databridges_factory = databridges_factory
        self._environment = environment
        self._clock = clock
        self._current_month_fn = current_month_fn
        self._default_budget_seconds = float(default_budget_seconds)
        self._lock = threading.Lock()

    @property
    def engine(self) -> Engine | None:
        return self._engine

    def _env(self) -> Mapping[str, str]:
        return os.environ if self._environment is None else self._environment

    def _get_repository(self) -> PriceCacheRepository:
        if self._repository is not None:
            return self._repository
        with self._lock:
            if self._repository is None:
                if self._engine is None:
                    config = load_price_cache_config(self._env())
                    self._engine = create_price_cache_engine(config)
                    apply_migrations(self._engine, config.backend)
                self._repository = SqlPriceCacheRepository(self._engine)
        return self._repository

    def _effective_deadline(self, budget_deadline: float | None) -> float:
        if budget_deadline is not None:
            return float(budget_deadline)
        return self._clock() + self._default_budget_seconds

    def _remaining_seconds(self, deadline: float) -> float:
        return deadline - self._clock()

    def _get_databridges(self, remaining_seconds: float) -> Any:
        if self._databridges_adapter is not None:
            return self._databridges_adapter
        if self._databridges_factory is not None:
            return self._databridges_factory(remaining_seconds)
        from app.services.price_cache.databridges_adapter import (
            DataBridgesClientAdapter,
            load_databridges_adapter_config,
        )

        cfg = load_databridges_adapter_config(self._env())
        capped_timeout = max(
            1, min(int(cfg.request_timeout_seconds), math.ceil(remaining_seconds))
        )
        return DataBridgesClientAdapter(replace(cfg, request_timeout_seconds=capped_timeout))

    def _call_with_deadline(
        self,
        deadline: float,
        fn: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        remaining = self._remaining_seconds(deadline)
        if remaining <= 0:
            raise TimeoutError("DataBridges request budget exhausted before call")
        executor = ThreadPoolExecutor(max_workers=1)
        future = executor.submit(fn, *args, **kwargs)
        try:
            return future.result(timeout=remaining)
        except FuturesTimeoutError as exc:
            executor.shutdown(wait=False, cancel_futures=True)
            raise TimeoutError("DataBridges request exceeded budget deadline") from exc
        except BaseException:
            executor.shutdown(wait=False, cancel_futures=True)
            raise
        else:
            executor.shutdown(wait=True)

    def cache_status(self) -> dict[str, Any]:
        status = self._get_repository().get_cache_status()
        return {
            "has_active_cache": bool(status.has_active_cache),
            "active_version_id": status.active_version_id,
            "status": status.status,
            "activated_at": _iso_datetime(status.activated_at),
            "completed_at": _iso_datetime(status.completed_at),
            "rows_prices": int(status.rows_prices or 0),
            "rows_commodities": int(status.rows_commodities or 0),
            "rows_markets": int(status.rows_markets or 0),
            "rows_countries": int(status.rows_countries or 0),
            "active_country_count": int(status.active_country_count or 0),
            "validation_summary": dict(status.validation_summary or {}),
            "error_message": status.error_message,
        }

    def list_countries(self) -> list[dict[str, Any]]:
        repo = self._get_repository()
        status = repo.get_cache_status()
        if not status.has_active_cache:
            return []
        countries: list[dict[str, Any]] = []
        for country in repo.list_countries():
            availability = repo.get_country_availability(country.country_iso3)
            has_data = bool(
                availability and availability.date_start and availability.date_end
            )
            countries.append(
                {
                    "country_iso3": country.country_iso3,
                    "country_name": country.country_name,
                    "cache_version_id": (
                        availability.cache_version_id
                        if availability is not None
                        else country.cache_version_id
                    ),
                    "currency_code": country.currency_code,
                    "currency_name": country.currency_name,
                    "has_data": has_data,
                    "date_start": _iso_date(availability.date_start) if availability else None,
                    "date_end": _iso_date(availability.date_end) if availability else None,
                    "latest_price_date": (
                        _iso_date(availability.latest_price_date)
                        if availability
                        else _iso_date(country.latest_price_date)
                    ),
                }
            )
        return sorted(countries, key=lambda item: str(item["country_name"]))

    def country_metadata(self, country_iso3: str) -> dict[str, Any] | None:
        iso3 = str(country_iso3 or "").strip().upper()
        if not iso3:
            return None
        repo = self._get_repository()
        status = repo.get_cache_status()
        if not status.has_active_cache:
            return None
        metadata = repo.get_country_metadata(iso3)
        availability = repo.get_country_availability(iso3)
        if metadata is None or availability is None:
            return None

        priced_ids = {int(cid) for cid in (availability.priced_commodity_ids or [])}
        missing_unit_ids = [
            int(item.commodity_id)
            for item in metadata.commodities
            if item.commodity_unit_id is None
            or not str(item.commodity_unit_name or "").strip()
        ]
        price_row_units: dict[int, dict[str, Any]] = {}
        if missing_unit_ids:
            price_row_units = self._lookup_price_row_units(
                repo, iso3, availability, missing_unit_ids
            )

        commodities = [
            {
                "cache_version_id": item.cache_version_id,
                "country_iso3": item.country_iso3,
                "commodity_id": int(item.commodity_id),
                "commodity_name": str(item.commodity_name),
                "commodity_unit_id": item.commodity_unit_id,
                "commodity_unit_name": item.commodity_unit_name,
                "category_name": item.category_name,
                "active": bool(item.active),
                "priced": int(item.commodity_id) in priced_ids,
            }
            for item in metadata.commodities
        ]
        markets = [
            {
                "cache_version_id": item.cache_version_id,
                "country_iso3": item.country_iso3,
                "market_id": int(item.market_id),
                "market_name": str(item.market_name),
                "admin1_name": item.admin1_name,
                "admin2_name": item.admin2_name,
                "latitude": item.latitude,
                "longitude": item.longitude,
                "active": bool(item.active),
            }
            for item in metadata.markets
        ]
        currencies = [
            {
                "cache_version_id": item.cache_version_id,
                "currency_id": int(item.currency_id),
                "currency_code": item.currency_code,
                "currency_name": str(item.currency_name),
            }
            for item in metadata.currencies
        ]

        return {
            "country_iso3": metadata.country.country_iso3,
            "country_name": metadata.country.country_name,
            "cache_version_id": metadata.country.cache_version_id,
            "availability_cache_version_id": availability.cache_version_id,
            "currency_code": metadata.country.currency_code,
            "currency_name": metadata.country.currency_name,
            "date_start": _iso_date(availability.date_start),
            "date_end": _iso_date(availability.date_end),
            "latest_price_date": _iso_date(availability.latest_price_date),
            "priced_commodity_ids": sorted(priced_ids),
            "admin1_names": [str(r) for r in (availability.admin1_names or []) if str(r).strip()],
            "commodities": commodities,
            "units": [_unit_to_dict(u) for u in metadata.units],
            "availability_units": [_unit_to_dict(u) for u in (availability.units or [])],
            "markets": markets,
            "currencies": currencies,
            "price_row_units": price_row_units,
        }

    def _lookup_price_row_units(
        self,
        repo: PriceCacheRepository,
        iso3: str,
        availability: Any,
        commodity_ids: Sequence[int],
    ) -> dict[int, dict[str, Any]]:
        if hasattr(repo, "get_commodity_price_units"):
            return {
                int(cid): {"unit_id": unit_id, "unit_name": str(unit_name)}
                for cid, (unit_id, unit_name) in repo.get_commodity_price_units(
                    iso3, commodity_ids=commodity_ids
                ).items()
                if unit_name
            }
        start = _iso_date(getattr(availability, "date_start", None))
        end = _iso_date(getattr(availability, "date_end", None))
        if not start or not end:
            return {}
        units: dict[int, dict[str, Any]] = {}
        for row in repo.get_price_window(iso3, start, end, commodity_ids=commodity_ids):
            unit_name = str(row.commodity_unit_name or "").strip()
            if not unit_name:
                continue
            units.setdefault(
                int(row.commodity_id),
                {"unit_id": row.commodity_unit_id, "unit_name": unit_name},
            )
        return units

    def list_commodities(self, country_iso3: str) -> list[dict[str, Any]]:
        meta = self.country_metadata(country_iso3)
        if meta is None:
            return []
        price_units = meta.get("price_row_units") or {}
        items: list[dict[str, Any]] = []
        for item in meta.get("commodities") or []:
            if not item.get("priced"):
                continue
            name = str(item.get("commodity_name") or "").strip()
            if not name:
                continue
            cid = int(item["commodity_id"])
            fallback = price_units.get(cid) or {}
            items.append(
                {
                    **item,
                    "commodity_unit_id": item.get("commodity_unit_id")
                    or fallback.get("unit_id"),
                    "commodity_unit_name": item.get("commodity_unit_name")
                    or fallback.get("unit_name"),
                }
            )
        return sorted(
            items,
            key=lambda x: (str(x["commodity_name"]).lower(), int(x["commodity_id"])),
        )

    def query_monthly_prices(
        self,
        country_iso3: str,
        *,
        start_date: date | str,
        end_date: date | str,
        commodity_ids: Sequence[int] | None = None,
        admin1_names: Sequence[str] | None = None,
        price_type_name: str | None = None,
    ) -> list[dict[str, Any]]:
        iso3 = str(country_iso3 or "").strip().upper()
        start_wire = _iso_date(start_date)
        end_wire = _iso_date(end_date)
        if not iso3 or not start_wire or not end_wire:
            return []
        ids = (
            tuple(sorted({int(cid) for cid in commodity_ids if cid is not None}))
            if commodity_ids is not None
            else None
        )
        if commodity_ids is not None and not ids:
            return []
        records = self._get_repository().get_price_window(
            iso3,
            start_wire,
            end_wire,
            commodity_ids=ids,
            admin1_names=admin1_names,
            price_type_name=price_type_name,
        )
        return [
            _monthly_record_to_dict(record)
            for record in records
            if math.isfinite(float(record.price)) and float(record.price) > 0
        ]

    def fetch_exchange_rates(
        self,
        country_iso3: str,
        *,
        currency_code: str,
        start_date: date | str,
        end_date: date | str,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]:
        deadline = self._effective_deadline(budget_deadline)
        remaining = self._remaining_seconds(deadline)
        if remaining <= 0:
            return {
                "rows": [],
                "pages": 0,
                "permission_denied": False,
                "error": "DataBridges FX request budget exhausted",
            }
        try:
            adapter = self._get_databridges(remaining)
        except Exception as exc:  # noqa: BLE001
            return {
                "rows": [],
                "pages": 0,
                "permission_denied": False,
                "error": _safe_error(exc),
            }
        method = getattr(adapter, "fetch_exchange_rate_rows_result", None)
        fallback_method = getattr(adapter, "fetch_exchange_rate_rows", None)
        if method is None and fallback_method is None:
            return {
                "rows": [],
                "pages": 0,
                "permission_denied": False,
                "error": "DataBridges adapter does not expose exchange-rate fetch methods",
            }
        try:
            if method is not None:
                result = self._call_with_deadline(
                    deadline,
                    method,
                    str(country_iso3 or "").strip().upper(),
                    currency_name=str(currency_code or "").strip().upper(),
                    start_date=_date_obj(start_date),
                    end_date=_date_obj(end_date),
                )
                raw_fx_rows = getattr(result, "rows", []) or []
                pages = int(getattr(result, "pages", 0) or 0)
                permission_denied = bool(getattr(result, "permission_denied", False))
                result_error = getattr(result, "error", None)
            else:
                raw_fx_rows = list(
                    self._call_with_deadline(
                        deadline,
                        fallback_method,
                        str(country_iso3 or "").strip().upper(),
                        start_date=_iso_date(start_date),
                        end_date=_iso_date(end_date),
                    )
                    or []
                )
                pages = 1 if raw_fx_rows else 0
                permission_denied = False
                result_error = None
        except Exception as exc:  # noqa: BLE001
            return {
                "rows": [],
                "pages": 0,
                "permission_denied": False,
                "error": _safe_error(exc),
            }

        normalized_rows: list[dict[str, Any]] = []
        for raw in raw_fx_rows:
            row_date = _date_obj(raw.get("date"))
            value = _to_float(raw.get("value"))
            if row_date is None or value is None or value <= 0:
                continue
            normalized_rows.append(
                {
                    "country_iso3": str(
                        raw.get("country_iso3") or country_iso3 or ""
                    ).upper(),
                    "date": row_date.isoformat(),
                    "value": value,
                    "currency_code": _optional_text(raw.get("currency_code")),
                    "currency_name": _optional_text(raw.get("currency_name")),
                    "is_official": bool(raw.get("is_official", True)),
                }
            )
        return {
            "rows": normalized_rows,
            "pages": pages,
            "permission_denied": permission_denied,
            "error": result_error,
        }

    def fetch_targeted_backfill(
        self,
        country_iso3: str,
        *,
        commodity_ids: Sequence[int],
        start_date: date | str,
        end_date: date | str,
        cache_version_id: str | None = None,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]:
        iso3 = str(country_iso3 or "").strip().upper()
        ids = list(dict.fromkeys(int(cid) for cid in commodity_ids if cid is not None))
        if not ids:
            return {
                "rows": [],
                "commodity_outcomes": {},
                "raw_rows_fetched": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "budget_exhausted": False,
            }

        deadline = self._effective_deadline(budget_deadline)
        remaining = self._remaining_seconds(deadline)
        outcomes: dict[int, dict[str, Any]] = {
            cid: {
                "commodity_id": cid,
                "attempted": True,
                "fetched_rows": 0,
                "error": None,
                "timed_out": False,
            }
            for cid in ids
        }
        if remaining <= 0:
            for cid in ids:
                outcomes[cid]["error"] = "DataBridges targeted backfill budget exhausted"
                outcomes[cid]["timed_out"] = True
            return {
                "rows": [],
                "commodity_outcomes": outcomes,
                "raw_rows_fetched": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "budget_exhausted": True,
            }

        try:
            adapter = self._get_databridges(remaining)
        except Exception as exc:  # noqa: BLE001
            err = _safe_error(exc)
            for cid in ids:
                outcomes[cid]["error"] = err
            return {
                "rows": [],
                "commodity_outcomes": outcomes,
                "raw_rows_fetched": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "budget_exhausted": False,
            }

        commodities: list[dict[str, Any]] = []
        markets: list[dict[str, Any]] = []
        budget_exhausted = False
        try:
            if hasattr(adapter, "fetch_commodities"):
                commodities = list(
                    self._call_with_deadline(deadline, adapter.fetch_commodities, iso3) or []
                )
        except TimeoutError:
            budget_exhausted = True
        except Exception:  # noqa: BLE001
            commodities = []

        if not budget_exhausted:
            try:
                if hasattr(adapter, "fetch_markets"):
                    markets = list(
                        self._call_with_deadline(deadline, adapter.fetch_markets, iso3) or []
                    )
            except TimeoutError:
                budget_exhausted = True
            except Exception:  # noqa: BLE001
                markets = []

        raw_rows: list[dict[str, Any]] = []
        remaining = self._remaining_seconds(deadline)
        if budget_exhausted or remaining <= 0:
            for cid in ids:
                outcomes[cid]["error"] = "DataBridges targeted backfill budget exhausted"
                outcomes[cid]["timed_out"] = True
            return {
                "rows": [],
                "commodity_outcomes": outcomes,
                "raw_rows_fetched": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "budget_exhausted": True,
            }

        cfg_workers = _to_int(getattr(getattr(adapter, "config", None), "max_workers", None)) or 5
        workers = max(1, min(cfg_workers, 5, len(ids)))
        start_wire = _iso_date(start_date)
        end_wire = _iso_date(end_date)
        executor = ThreadPoolExecutor(max_workers=workers)
        futures = {
            executor.submit(
                adapter.fetch_monthly_price_rows,
                iso3,
                commodity_id=cid,
                start_date=start_wire,
                end_date=end_wire,
            ): cid
            for cid in ids
        }
        completed_ids: set[int] = set()
        try:
            for future in as_completed(futures, timeout=max(0.001, self._remaining_seconds(deadline))):
                cid = futures[future]
                completed_ids.add(cid)
                try:
                    rows = [dict(row) for row in (future.result() or [])]
                    outcomes[cid]["fetched_rows"] = len(rows)
                    raw_rows.extend(rows)
                except Exception as exc:  # noqa: BLE001
                    outcomes[cid]["error"] = _safe_error(exc)
        except FuturesTimeoutError:
            budget_exhausted = True
            for future, cid in futures.items():
                if cid not in completed_ids:
                    future.cancel()
                    outcomes[cid]["error"] = "DataBridges targeted backfill budget exhausted"
                    outcomes[cid]["timed_out"] = True
            executor.shutdown(wait=False, cancel_futures=True)
        else:
            executor.shutdown(wait=True)

        enriched = enrich_price_rows_with_metadata(
            raw_rows, markets=markets, commodities=commodities
        )
        real_filtered = filter_real_monthly_price_rows(enriched)
        future_filtered = filter_future_monthly_price_rows(
            real_filtered.rows,
            current_month_start=self._current_month_fn(),
        )
        deduped = deduplicate_monthly_price_rows(future_filtered.rows)
        version_tag = str(cache_version_id or "targeted-backfill")
        normalized_rows = [
            converted
            for item in deduped.rows
            if (
                converted := _normalized_row_to_monthly_dict(
                    item,
                    cache_version_id=version_tag,
                    source_label="DataBridges targeted backfill",
                    default_country_iso3=iso3,
                )
            )
            is not None
        ]
        return {
            "rows": normalized_rows,
            "commodity_outcomes": outcomes,
            "raw_rows_fetched": len(raw_rows),
            "excluded_non_real_rows": int(real_filtered.excluded_rows),
            "excluded_future_rows": int(future_filtered.excluded_rows),
            "deduplicated_rows": int(deduped.duplicate_rows),
            "budget_exhausted": budget_exhausted,
        }

    def refresh_country_cache(
        self,
        country_iso3: str,
        *,
        start_date: date | str,
        end_date: date | str,
        required_commodity_ids: Sequence[int],
        source_cache_version_id: str,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]:
        iso3 = str(country_iso3 or "").strip().upper()
        priced_ids = {int(cid) for cid in required_commodity_ids if cid is not None}
        if not priced_ids:
            return {
                "status": "no_update",
                "source_cache_version_id": source_cache_version_id,
                "new_cache_version_id": None,
                "rows_fetched": 0,
                "rows_real": 0,
                "rows_saved": 0,
                "rows_skipped_existing": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "warnings": ("No required basket commodity IDs provided for refresh.",),
                "budget_exhausted": False,
            }

        deadline = self._effective_deadline(budget_deadline)
        remaining = self._remaining_seconds(deadline)
        if remaining <= 0:
            return {
                "status": "unavailable",
                "source_cache_version_id": source_cache_version_id,
                "new_cache_version_id": None,
                "rows_fetched": 0,
                "rows_real": 0,
                "rows_saved": 0,
                "rows_skipped_existing": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "warnings": ("DataBridges refresh budget exhausted.",),
                "budget_exhausted": True,
            }

        try:
            adapter = self._get_databridges(remaining)
        except Exception as exc:  # noqa: BLE001
            return {
                "status": "unavailable",
                "source_cache_version_id": source_cache_version_id,
                "new_cache_version_id": None,
                "rows_fetched": 0,
                "rows_real": 0,
                "rows_saved": 0,
                "rows_skipped_existing": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "warnings": (f"DataBridges refresh unavailable: {_safe_error(exc)}",),
                "budget_exhausted": False,
            }

        start_wire = _iso_date(start_date) or ""
        end_wire = _iso_date(end_date) or ""
        warnings: list[str] = []
        try:
            raw_rows = list(
                self._call_with_deadline(
                    deadline,
                    adapter.fetch_monthly_price_rows,
                    iso3,
                    start_date=start_wire,
                    end_date=end_wire,
                )
                or []
            )
        except TimeoutError as exc:
            return {
                "status": "unavailable",
                "source_cache_version_id": source_cache_version_id,
                "new_cache_version_id": None,
                "rows_fetched": 0,
                "rows_real": 0,
                "rows_saved": 0,
                "rows_skipped_existing": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "warnings": (f"DataBridges refresh unavailable: {_safe_error(exc)}",),
                "budget_exhausted": True,
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "status": "unavailable",
                "source_cache_version_id": source_cache_version_id,
                "new_cache_version_id": None,
                "rows_fetched": 0,
                "rows_real": 0,
                "rows_saved": 0,
                "rows_skipped_existing": 0,
                "excluded_non_real_rows": 0,
                "excluded_future_rows": 0,
                "deduplicated_rows": 0,
                "warnings": (f"DataBridges refresh unavailable: {_safe_error(exc)}",),
                "budget_exhausted": False,
            }

        commodities: list[dict[str, Any]] = []
        markets: list[dict[str, Any]] = []
        if hasattr(adapter, "fetch_commodities"):
            try:
                commodities = list(
                    self._call_with_deadline(deadline, adapter.fetch_commodities, iso3) or []
                )
            except Exception as exc:  # noqa: BLE001
                warnings.append(
                    f"Could not refresh DataBridges commodity metadata: {_safe_error(exc)}"
                )
        if hasattr(adapter, "fetch_markets"):
            try:
                markets = list(
                    self._call_with_deadline(deadline, adapter.fetch_markets, iso3) or []
                )
            except Exception as exc:  # noqa: BLE001
                warnings.append(
                    f"Could not refresh DataBridges market metadata: {_safe_error(exc)}"
                )

        priced_rows = [
            {"country_iso3": iso3, **dict(row)}
            for row in raw_rows
            if _to_int(row.get("commodity_id")) in priced_ids
        ]
        real_filter = filter_real_monthly_price_rows(priced_rows)
        future_filter = filter_future_monthly_price_rows(
            real_filter.rows, current_month_start=self._current_month_fn()
        )
        enriched = enrich_price_rows_with_metadata(
            future_filter.rows, markets=markets, commodities=commodities
        )
        deduped = deduplicate_monthly_price_rows(enriched)

        repo = self._get_repository()
        existing_records = repo.get_price_window(
            iso3,
            start_wire,
            end_wire,
            commodity_ids=sorted(priced_ids),
        )
        existing_keys = {
            price_deduplication_key(_monthly_record_to_dict(row)) for row in existing_records
        }
        new_rows = [
            row for row in deduped.rows if price_deduplication_key(row) not in existing_keys
        ]
        skipped_existing = len(deduped.rows) - len(new_rows)
        warnings.extend(_refresh_filter_warnings(real_filter, future_filter, deduped))

        if not new_rows:
            return {
                "status": "no_update",
                "source_cache_version_id": source_cache_version_id,
                "new_cache_version_id": None,
                "rows_fetched": len(raw_rows),
                "rows_real": len(real_filter.rows),
                "rows_saved": 0,
                "rows_skipped_existing": skipped_existing,
                "excluded_non_real_rows": int(real_filter.excluded_rows),
                "excluded_future_rows": int(future_filter.excluded_rows),
                "deduplicated_rows": int(deduped.duplicate_rows),
                "warnings": tuple(warnings),
                "budget_exhausted": False,
            }

        new_version_id = repo.create_cache_version(  # type: ignore[attr-defined]
            refresh_type="manual_country_latest",
            triggered_by="manual",
            source_host=_optional_text(getattr(getattr(adapter, "config", None), "base_url", None)),
            source_env=_optional_text(getattr(getattr(adapter, "config", None), "env", None)),
        )
        repo.copy_country_snapshot(
            source_cache_version_id=source_cache_version_id,
            target_cache_version_id=new_version_id,
            country_iso3=iso3,
        )
        repo.upsert_country_metadata(
            cache_version_id=new_version_id,
            country_iso3=iso3,
            commodities=commodities,
            markets=markets,
        )
        rows_saved = repo.upsert_monthly_prices(
            cache_version_id=new_version_id,
            country_iso3=iso3,
            prices=new_rows,
        )
        rows_total = repo.count_country_price_rows(
            cache_version_id=new_version_id, country_iso3=iso3
        )
        repo.record_country_result(  # type: ignore[attr-defined]
            cache_version_id=new_version_id,
            country_iso3=iso3,
            status="success",
            rows_prices=rows_total,
            rows_commodities=len(commodities),
            rows_markets=len(markets),
            latest_price_date=max(
                [
                    parsed
                    for parsed in (_date_obj(row.get("price_date")) for row in new_rows)
                    if parsed is not None
                ],
                default=None,
            ),
            validation_summary={
                "manual_country_latest": True,
                "source_cache_version_id": source_cache_version_id,
                "rows_fetched": len(raw_rows),
                "rows_real": len(real_filter.rows),
                "rows_saved": rows_saved,
                "rows_skipped_existing": skipped_existing,
                "excluded_non_real_rows": real_filter.excluded_rows,
                "excluded_future_rows": future_filter.excluded_rows,
                "deduplicated_rows": deduped.duplicate_rows,
                "warnings": list(warnings),
            },
        )
        repo.finalize_cache_version(  # type: ignore[attr-defined]
            new_version_id,
            status="partial_active",
            validation_summary={"manual_country_latest": True, "country_iso3": iso3},
        )
        repo.set_country_active_version(iso3, new_version_id)
        return {
            "status": "updated" if rows_saved else "no_update",
            "source_cache_version_id": source_cache_version_id,
            "new_cache_version_id": new_version_id,
            "rows_fetched": len(raw_rows),
            "rows_real": len(real_filter.rows),
            "rows_saved": rows_saved,
            "rows_skipped_existing": skipped_existing,
            "excluded_non_real_rows": int(real_filter.excluded_rows),
            "excluded_future_rows": int(future_filter.excluded_rows),
            "deduplicated_rows": int(deduped.duplicate_rows),
            "warnings": tuple(warnings),
            "budget_exhausted": False,
        }


def _refresh_filter_warnings(
    flag_filter: Any, future_filter: Any, deduplication: Any
) -> list[str]:
    warnings: list[str] = []
    if getattr(flag_filter, "excluded_rows", 0):
        parts = ", ".join(
            f"{flag}={count}"
            for flag, count in (getattr(flag_filter, "excluded_flags", ()) or ())
        )
        warnings.append(
            f"DataBridges refresh excluded {flag_filter.excluded_rows} non-real monthly price row(s): {parts}."
        )
    if getattr(future_filter, "excluded_rows", 0):
        warnings.append(
            f"DataBridges refresh excluded {future_filter.excluded_rows} future-dated monthly price row(s)."
        )
    if getattr(deduplication, "duplicate_rows", 0):
        warnings.append(
            f"DataBridges refresh deduplicated {deduplication.duplicate_rows} duplicate monthly price row(s)."
        )
    return warnings
