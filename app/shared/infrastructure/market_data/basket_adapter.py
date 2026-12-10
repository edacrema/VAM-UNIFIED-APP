"""Concrete BasketStorePort adapter over `country_food_basket_*` tables in PriceCache DB.

Maintains 100% schema and wire compatibility with existing saved country food baskets
without importing any `app.services.market_monitor` modules.
"""

from __future__ import annotations

import os
import threading
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.services.price_cache.config import load_price_cache_config
from app.services.price_cache.db_resilience import retry_disconnected_read
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.sql_repository import (
    SqlPriceCacheRepository,
    create_price_cache_engine,
)

DEFAULT_PRIMARY_BASKET_NAME = "MEB"
DEFAULT_PRIMARY_BASKET_DESCRIPTION = (
    "Primary MEB reference basket configured by the Country Office."
)
VALID_ROLES = frozenset({"primary", "secondary"})
VALID_SCOPES = frozenset({"national", "selected_regions"})


class BasketAdapterValidationError(ValueError):
    """Raised when a basket save or archive request violates country/schema rules."""

    code = "invalid_basket"


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _datetime_wire(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    if value in (None, ""):
        return datetime.min.replace(tzinfo=UTC).isoformat()
    try:
        return datetime.fromisoformat(str(value)).isoformat()
    except ValueError:
        return str(value)


def _optional_str(value: Any) -> str | None:
    if value in (None, ""):
        return None
    cleaned = str(value).strip()
    return cleaned or None


def _optional_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    return int(value)


def _required_int(value: Any, name: str) -> int:
    try:
        parsed = _optional_int(value)
    except (TypeError, ValueError) as exc:
        raise BasketAdapterValidationError(f"Invalid integer value for {name}: {value!r}.") from exc
    if parsed is None:
        raise BasketAdapterValidationError(f"Missing required integer field {name}.")
    return parsed


def _required_float(value: Any, name: str) -> float:
    if value in (None, ""):
        raise BasketAdapterValidationError(f"Missing required numeric field {name}.")
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise BasketAdapterValidationError(f"Invalid numeric value for {name}: {value!r}.") from exc


def _payload_get(payload: Mapping[str, Any] | Any, key: str, default: Any = None) -> Any:
    if isinstance(payload, Mapping):
        return payload.get(key, default)
    return getattr(payload, key, default)


def _normalize_role(role: Any) -> str:
    cleaned = str(getattr(role, "value", role) or "").strip().lower()
    if cleaned not in VALID_ROLES:
        raise BasketAdapterValidationError(
            f"Invalid basket role {role!r}; expected 'primary' or 'secondary'."
        )
    return cleaned


def _normalize_scope(scope_type: Any) -> str:
    cleaned = str(getattr(scope_type, "value", scope_type) or "").strip().lower()
    if cleaned not in VALID_SCOPES:
        raise BasketAdapterValidationError(
            f"Invalid basket scope {scope_type!r}; expected 'national' or 'selected_regions'."
        )
    return cleaned


def _normalize_metadata(
    role: str,
    basket_name: str | None,
    short_description: str | None,
) -> tuple[str, str]:
    name = _optional_str(basket_name)
    description = _optional_str(short_description)
    if role == "primary":
        if name is None or name.casefold() == DEFAULT_PRIMARY_BASKET_NAME.casefold():
            name = DEFAULT_PRIMARY_BASKET_NAME
            description = description or DEFAULT_PRIMARY_BASKET_DESCRIPTION
        elif description is None:
            raise BasketAdapterValidationError(
                "A custom primary basket name requires a short description."
            )
        return name, description
    if name is None:
        raise BasketAdapterValidationError("The secondary food basket requires a name.")
    if description is None:
        raise BasketAdapterValidationError(
            "The secondary food basket requires a short description."
        )
    return name, description


class SqlBasketStoreAdapter:
    """Thread-safe SQL adapter implementing `BasketStorePort`."""

    def __init__(
        self,
        *,
        engine: Engine | None = None,
        environment: Mapping[str, str] | None = None,
        clock: Callable[[], datetime] = _now_utc,
    ) -> None:
        self._engine = engine
        self._price_repo: SqlPriceCacheRepository | None = (
            SqlPriceCacheRepository(engine) if engine is not None else None
        )
        self._environment = environment
        self._clock = clock
        self._lock = threading.Lock()

    def _ensure_engine(self) -> tuple[Engine, SqlPriceCacheRepository]:
        if self._engine is not None and self._price_repo is not None:
            return self._engine, self._price_repo
        with self._lock:
            if self._engine is None:
                env = os.environ if self._environment is None else self._environment
                config = load_price_cache_config(env)
                self._engine = create_price_cache_engine(config)
                apply_migrations(self._engine, config.backend)
            if self._price_repo is None:
                self._price_repo = SqlPriceCacheRepository(self._engine)
        return self._engine, self._price_repo

    @property
    def engine(self) -> Engine:
        engine, _ = self._ensure_engine()
        return engine

    @retry_disconnected_read
    def get_baskets(self, country_iso3: str) -> dict[str, dict[str, Any] | None]:
        engine, _ = self._ensure_engine()
        country = str(country_iso3 or "").strip().upper()
        with engine.begin() as conn:
            rows = (
                conn.execute(
                    text(
                        """
                        SELECT v.*
                        FROM country_food_basket_current c
                        JOIN country_food_basket_versions v
                          ON v.basket_version_id = c.active_basket_version_id
                        WHERE c.country_iso3 = :country_iso3
                          AND v.basket_role = c.basket_role
                          AND v.status = 'active'
                        ORDER BY c.basket_role
                        """
                    ),
                    {"country_iso3": country},
                )
                .mappings()
                .all()
            )
        baskets: dict[str, dict[str, Any] | None] = {"primary": None, "secondary": None}
        for row in rows:
            version_id = str(row["basket_version_id"])
            payload = self._version_dict(
                row,
                regions=self._get_regions(engine, version_id),
                items=self._get_items(engine, version_id),
            )
            baskets[payload["basket_role"]] = payload
        return baskets

    @retry_disconnected_read
    def get_basket_version(
        self,
        country_iso3: str,
        role: str | None,
        basket_version_id: str,
    ) -> dict[str, Any] | None:
        engine, _ = self._ensure_engine()
        country = str(country_iso3 or "").strip().upper()
        expected_role = _normalize_role(role) if role is not None else None
        with engine.begin() as conn:
            row = (
                conn.execute(
                    text(
                        """
                        SELECT *
                        FROM country_food_basket_versions
                        WHERE country_iso3 = :country_iso3
                          AND basket_version_id = :basket_version_id
                        """
                    ),
                    {
                        "country_iso3": country,
                        "basket_version_id": str(basket_version_id),
                    },
                )
                .mappings()
                .first()
            )
        if row is None:
            return None
        row_role = _normalize_role(row.get("basket_role") or "primary")
        if expected_role is not None and row_role != expected_role:
            return None
        version_id = str(row["basket_version_id"])
        return self._version_dict(
            row,
            regions=self._get_regions(engine, version_id),
            items=self._get_items(engine, version_id),
        )

    @retry_disconnected_read
    def list_history(
        self,
        country_iso3: str,
        role: str,
        *,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        engine, _ = self._ensure_engine()
        country = str(country_iso3 or "").strip().upper()
        basket_role = _normalize_role(role)
        safe_limit = min(max(int(limit), 1), 100)
        with engine.begin() as conn:
            rows = (
                conn.execute(
                    text(
                        """
                        SELECT *
                        FROM country_food_basket_versions
                        WHERE country_iso3 = :country_iso3
                          AND basket_role = :basket_role
                        ORDER BY version_number DESC
                        LIMIT :limit
                        """
                    ),
                    {
                        "country_iso3": country,
                        "basket_role": basket_role,
                        "limit": safe_limit,
                    },
                )
                .mappings()
                .all()
            )
        return [
            self._version_dict(
                row,
                regions=self._get_regions(engine, str(row["basket_version_id"])),
                items=self._get_items(engine, str(row["basket_version_id"])),
            )
            for row in rows
        ]

    def save_basket(
        self,
        country_iso3: str,
        role: str,
        payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        engine, price_repo = self._ensure_engine()
        country = str(country_iso3 or "").strip().upper()
        basket_role = _normalize_role(role)
        if isinstance(payload, Mapping) and "basket_role" in payload and payload["basket_role"] is not None:
            payload_role = _normalize_role(payload["basket_role"])
            if payload_role != basket_role:
                raise BasketAdapterValidationError(
                    f"Basket role {payload_role!r} does not match the {basket_role!r} target."
                )
        basket_scope = _normalize_scope(_payload_get(payload, "scope_type", "national"))
        normalized_name, normalized_description = _normalize_metadata(
            basket_role,
            _payload_get(payload, "basket_name"),
            _payload_get(payload, "short_description"),
        )
        normalized_regions = self._validate_regions(
            price_repo,
            country,
            basket_scope,
            _payload_get(payload, "regions") or (),
        )
        normalized_items, cache_version_id = self._validate_items(
            engine,
            price_repo,
            country,
            _payload_get(payload, "items") or (),
        )
        version_id = str(uuid.uuid4())
        created_at = self._clock()
        user_id = str(_payload_get(payload, "created_by_user_id") or "unknown").strip() or "unknown"
        note = _optional_str(_payload_get(payload, "change_note"))

        with engine.begin() as conn:
            current_row = (
                conn.execute(
                    text(
                        """
                        SELECT active_basket_version_id
                        FROM country_food_basket_current
                        WHERE country_iso3 = :country_iso3
                          AND basket_role = :basket_role
                        """
                    ),
                    {"country_iso3": country, "basket_role": basket_role},
                )
                .mappings()
                .first()
            )
            if current_row is not None:
                conn.execute(
                    text(
                        """
                        UPDATE country_food_basket_versions
                        SET status = 'superseded'
                        WHERE basket_version_id = :basket_version_id
                          AND basket_role = :basket_role
                        """
                    ),
                    {
                        "basket_version_id": str(current_row["active_basket_version_id"]),
                        "basket_role": basket_role,
                    },
                )

            next_version = (
                conn.execute(
                    text(
                        """
                        SELECT COALESCE(MAX(version_number), 0) + 1 AS version_number
                        FROM country_food_basket_versions
                        WHERE country_iso3 = :country_iso3
                        """
                    ),
                    {"country_iso3": country},
                )
                .mappings()
                .first()
            )
            version_number = int((next_version or {}).get("version_number") or 1)

            conn.execute(
                text(
                    """
                    INSERT INTO country_food_basket_versions (
                        basket_version_id,
                        country_iso3,
                        version_number,
                        basket_role,
                        basket_name,
                        short_description,
                        scope_type,
                        status,
                        created_at,
                        created_by_user_id,
                        cache_version_id_at_creation,
                        change_note
                    ) VALUES (
                        :basket_version_id,
                        :country_iso3,
                        :version_number,
                        :basket_role,
                        :basket_name,
                        :short_description,
                        :scope_type,
                        'active',
                        :created_at,
                        :created_by_user_id,
                        :cache_version_id_at_creation,
                        :change_note
                    )
                    """
                ),
                {
                    "basket_version_id": version_id,
                    "country_iso3": country,
                    "version_number": version_number,
                    "basket_role": basket_role,
                    "basket_name": normalized_name,
                    "short_description": normalized_description,
                    "scope_type": basket_scope,
                    "created_at": _datetime_wire(created_at),
                    "created_by_user_id": user_id,
                    "cache_version_id_at_creation": cache_version_id,
                    "change_note": note,
                },
            )

            item_rows = [
                {
                    "basket_item_id": str(uuid.uuid4()),
                    "basket_version_id": version_id,
                    "commodity_id": item["commodity_id"],
                    "commodity_name_snapshot": item["commodity_name_snapshot"],
                    "databridges_unit_id": item["databridges_unit_id"],
                    "databridges_unit": item["databridges_unit"],
                    "weight_quantity": item["weight_quantity"],
                    "sort_order": index,
                    "item_note": item["item_note"],
                }
                for index, item in enumerate(normalized_items, start=1)
            ]
            conn.execute(
                text(
                    """
                    INSERT INTO country_food_basket_items (
                        basket_item_id,
                        basket_version_id,
                        commodity_id,
                        commodity_name_snapshot,
                        databridges_unit_id,
                        databridges_unit,
                        weight_quantity,
                        sort_order,
                        item_note
                    ) VALUES (
                        :basket_item_id,
                        :basket_version_id,
                        :commodity_id,
                        :commodity_name_snapshot,
                        :databridges_unit_id,
                        :databridges_unit,
                        :weight_quantity,
                        :sort_order,
                        :item_note
                    )
                    """
                ),
                item_rows,
            )

            if normalized_regions:
                region_rows = [
                    {
                        "basket_region_id": str(uuid.uuid4()),
                        "basket_version_id": version_id,
                        "region_name": region_name,
                        "sort_order": index,
                    }
                    for index, region_name in enumerate(normalized_regions, start=1)
                ]
                conn.execute(
                    text(
                        """
                        INSERT INTO country_food_basket_regions (
                            basket_region_id,
                            basket_version_id,
                            region_name,
                            sort_order
                        ) VALUES (
                            :basket_region_id,
                            :basket_version_id,
                            :region_name,
                            :sort_order
                        )
                        """
                    ),
                    region_rows,
                )

            conn.execute(
                text(
                    """
                    DELETE FROM country_food_basket_current
                    WHERE country_iso3 = :country_iso3
                      AND basket_role = :basket_role
                    """
                ),
                {"country_iso3": country, "basket_role": basket_role},
            )
            conn.execute(
                text(
                    """
                    INSERT INTO country_food_basket_current (
                        country_iso3,
                        basket_role,
                        active_basket_version_id,
                        updated_at,
                        updated_by_user_id
                    ) VALUES (
                        :country_iso3,
                        :basket_role,
                        :active_basket_version_id,
                        :updated_at,
                        :updated_by_user_id
                    )
                    """
                ),
                {
                    "country_iso3": country,
                    "basket_role": basket_role,
                    "active_basket_version_id": version_id,
                    "updated_at": _datetime_wire(created_at),
                    "updated_by_user_id": user_id,
                },
            )

        saved = self.get_basket_version(country, basket_role, version_id)
        if saved is None:
            raise RuntimeError(
                f"Basket save completed but version {version_id} could not be reloaded for {country}."
            )
        return saved

    def archive_secondary(self, country_iso3: str) -> dict[str, Any] | None:
        engine, _ = self._ensure_engine()
        country = str(country_iso3 or "").strip().upper()
        archived_version_id: str | None = None
        with engine.begin() as conn:
            current_row = (
                conn.execute(
                    text(
                        """
                        SELECT active_basket_version_id
                        FROM country_food_basket_current
                        WHERE country_iso3 = :country_iso3
                          AND basket_role = 'secondary'
                        """
                    ),
                    {"country_iso3": country},
                )
                .mappings()
                .first()
            )
            if current_row is None:
                return None
            archived_version_id = str(current_row["active_basket_version_id"])
            conn.execute(
                text(
                    """
                    UPDATE country_food_basket_versions
                    SET status = 'archived'
                    WHERE basket_version_id = :basket_version_id
                      AND country_iso3 = :country_iso3
                      AND basket_role = 'secondary'
                    """
                ),
                {
                    "basket_version_id": archived_version_id,
                    "country_iso3": country,
                },
            )
            conn.execute(
                text(
                    """
                    DELETE FROM country_food_basket_current
                    WHERE country_iso3 = :country_iso3
                      AND basket_role = 'secondary'
                    """
                ),
                {"country_iso3": country},
            )
        return self.get_basket_version(country, "secondary", archived_version_id)

    def _validate_regions(
        self,
        price_repo: SqlPriceCacheRepository,
        country_iso3: str,
        scope_type: str,
        regions: Sequence[str],
    ) -> list[str]:
        if scope_type == "national":
            return []
        metadata = price_repo.get_country_metadata(country_iso3)
        if metadata is None:
            raise BasketAdapterValidationError(
                f"No active PriceCache metadata is available for {country_iso3}."
            )
        availability = price_repo.get_country_availability(country_iso3)
        if availability is None:
            raise BasketAdapterValidationError(
                f"No active PriceCache availability is available for {country_iso3}."
            )
        available_regions = [
            str(region).strip()
            for region in (availability.admin1_names or [])
            if str(region).strip()
        ]
        if not available_regions:
            available_regions = [
                str(market.admin1_name).strip()
                for market in metadata.markets
                if market.admin1_name and str(market.admin1_name).strip()
            ]
        canonical_by_key: dict[str, str] = {}
        for region in available_regions:
            canonical_by_key.setdefault(region.casefold(), region)
        if not canonical_by_key:
            raise BasketAdapterValidationError(
                f"No regions are available for {country_iso3} in the active PriceCache."
            )

        normalized: list[str] = []
        seen: set[str] = set()
        unknown: list[str] = []
        for raw_region in list(regions or []):
            candidate = str(raw_region or "").strip()
            if not candidate:
                continue
            key = candidate.casefold()
            canonical = canonical_by_key.get(key)
            if canonical is None:
                unknown.append(candidate)
                continue
            if key in seen:
                continue
            seen.add(key)
            normalized.append(canonical)

        if unknown:
            raise BasketAdapterValidationError(
                f"Regions are not available for {country_iso3}: {', '.join(unknown)}."
            )
        if not normalized:
            raise BasketAdapterValidationError(
                "Selected-regions basket scope requires at least one region."
            )
        return normalized

    def _validate_items(
        self,
        engine: Engine,
        price_repo: SqlPriceCacheRepository,
        country_iso3: str,
        items: Sequence[Mapping[str, Any] | Any],
    ) -> tuple[list[dict[str, Any]], str | None]:
        metadata = price_repo.get_country_metadata(country_iso3)
        if metadata is None:
            raise BasketAdapterValidationError(
                f"No active PriceCache metadata is available for {country_iso3}."
            )
        availability = price_repo.get_country_availability(country_iso3)
        if availability is None:
            raise BasketAdapterValidationError(
                f"No active PriceCache availability is available for {country_iso3}."
            )
        raw_items = list(items or [])
        if not raw_items:
            raise BasketAdapterValidationError(
                "Food basket must contain at least one commodity."
            )
        commodities = {int(item.commodity_id): item for item in metadata.commodities}
        priced_ids = {int(item) for item in (availability.priced_commodity_ids or [])}
        if not priced_ids:
            raise BasketAdapterValidationError(
                f"No commodities with cached price rows are available for {country_iso3}."
            )

        seen: set[int] = set()
        normalized: list[dict[str, Any]] = []
        for raw in raw_items:
            commodity_id = _required_int(_payload_get(raw, "commodity_id"), "commodity_id")
            if commodity_id in seen:
                raise BasketAdapterValidationError(
                    f"Duplicate basket commodity ID {commodity_id}."
                )
            seen.add(commodity_id)
            commodity = commodities.get(commodity_id)
            if commodity is None:
                raise BasketAdapterValidationError(
                    f"Commodity ID {commodity_id} is not available for {country_iso3}."
                )
            if commodity_id not in priced_ids:
                raise BasketAdapterValidationError(
                    f"Commodity ID {commodity_id} has no cached price rows for {country_iso3}."
                )
            unit_id = commodity.commodity_unit_id
            unit = str(commodity.commodity_unit_name or "").strip()
            if not unit:
                unit_id, unit = self._get_price_row_unit(
                    engine, price_repo, country_iso3, commodity_id
                )
            if not unit:
                raise BasketAdapterValidationError(
                    f"Commodity {commodity.commodity_name} has no Databridges unit in the active cache."
                )
            weight = _required_float(_payload_get(raw, "weight_quantity"), "weight_quantity")
            if weight <= 0:
                raise BasketAdapterValidationError(
                    f"Weight/quantity for {commodity.commodity_name} must be positive."
                )
            normalized.append(
                {
                    "commodity_id": commodity_id,
                    "commodity_name_snapshot": str(commodity.commodity_name),
                    "databridges_unit_id": unit_id,
                    "databridges_unit": unit,
                    "weight_quantity": weight,
                    "item_note": _optional_str(_payload_get(raw, "item_note")),
                }
            )
        return normalized, availability.cache_version_id or metadata.country.cache_version_id

    @retry_disconnected_read
    def _get_price_row_unit(
        self,
        engine: Engine,
        price_repo: SqlPriceCacheRepository,
        country_iso3: str,
        commodity_id: int,
    ) -> tuple[int | None, str]:
        active_version_id = price_repo.get_active_version_id_for_country(country_iso3)
        if active_version_id is None:
            return None, ""
        with engine.begin() as conn:
            row = (
                conn.execute(
                    text(
                        """
                        SELECT commodity_unit_id, commodity_unit_name
                        FROM cached_price_monthly
                        WHERE cache_version_id = :cache_version_id
                          AND country_iso3 = :country_iso3
                          AND commodity_id = :commodity_id
                          AND commodity_unit_name IS NOT NULL
                          AND commodity_unit_name <> ''
                        ORDER BY price_date DESC, commodity_unit_name
                        LIMIT 1
                        """
                    ),
                    {
                        "cache_version_id": active_version_id,
                        "country_iso3": str(country_iso3 or "").upper(),
                        "commodity_id": int(commodity_id),
                    },
                )
                .mappings()
                .first()
            )
        if row is None:
            return None, ""
        return (
            _optional_int(row.get("commodity_unit_id")),
            str(row.get("commodity_unit_name") or "").strip(),
        )

    def _get_items(self, engine: Engine, basket_version_id: str) -> list[dict[str, Any]]:
        with engine.begin() as conn:
            rows = (
                conn.execute(
                    text(
                        """
                        SELECT *
                        FROM country_food_basket_items
                        WHERE basket_version_id = :basket_version_id
                        ORDER BY sort_order, commodity_name_snapshot
                        """
                    ),
                    {"basket_version_id": basket_version_id},
                )
                .mappings()
                .all()
            )
        return [
            {
                "basket_item_id": str(row["basket_item_id"]),
                "basket_version_id": str(row["basket_version_id"]),
                "commodity_id": int(row["commodity_id"]),
                "commodity_name_snapshot": str(row["commodity_name_snapshot"]),
                "commodity_name": str(row["commodity_name_snapshot"]),
                "databridges_unit_id": _optional_int(row.get("databridges_unit_id")),
                "databridges_unit": str(row["databridges_unit"]),
                "unit": str(row["databridges_unit"]),
                "weight_quantity": float(row["weight_quantity"]),
                "sort_order": int(row["sort_order"]),
                "item_note": _optional_str(row.get("item_note")),
            }
            for row in rows
        ]

    def _get_regions(self, engine: Engine, basket_version_id: str) -> list[str]:
        with engine.begin() as conn:
            rows = (
                conn.execute(
                    text(
                        """
                        SELECT region_name
                        FROM country_food_basket_regions
                        WHERE basket_version_id = :basket_version_id
                        ORDER BY sort_order, region_name
                        """
                    ),
                    {"basket_version_id": basket_version_id},
                )
                .mappings()
                .all()
            )
        return [str(row["region_name"]) for row in rows]

    def _version_dict(
        self,
        row: Mapping[str, Any],
        *,
        regions: list[str],
        items: list[dict[str, Any]],
    ) -> dict[str, Any]:
        role = _normalize_role(row.get("basket_role") or "primary")
        return {
            "basket_version_id": str(row["basket_version_id"]),
            "country_iso3": str(row["country_iso3"]),
            "version_number": int(row["version_number"]),
            "basket_role": role,
            "basket_name": str(row.get("basket_name") or DEFAULT_PRIMARY_BASKET_NAME),
            "short_description": _optional_str(row.get("short_description")),
            "scope_type": _normalize_scope(row.get("scope_type") or "national"),
            "status": str(row["status"]),
            "created_at": _datetime_wire(row.get("created_at")),
            "created_by_user_id": str(row.get("created_by_user_id") or "unknown"),
            "cache_version_id_at_creation": _optional_str(
                row.get("cache_version_id_at_creation")
            ),
            "change_note": _optional_str(row.get("change_note")),
            "regions": list(regions),
            "items": list(items),
        }
