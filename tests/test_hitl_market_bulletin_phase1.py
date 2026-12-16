"""Phase 1 unit and contract tests for HITL Market Bulletin ports, adapters, scope validation, and deterministic analysis."""

from __future__ import annotations

import csv
import io
import json
import subprocess
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any
from unittest.mock import create_autospec
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, text

from app.services.market_monitor import service as mb_service
from app.services.market_monitor.analysis import build_market_bulletin_analysis
from app.services.market_monitor.analytical_schemas import MBAnalysisConfig
from app.services.market_monitor.contracts import ContractError, validate_unit_plan
from app.services.market_monitor.facts import (
    build_basket_definitions_table,
    build_figure_jobs,
    plan_review_units,
)
from app.services.market_monitor.identity import (
    artifact_uuid,
    confirmation_uuid,
    evidence_version_uuid,
    operation_uuid,
    session_uuid,
    unit_uuid,
    validated_scope_uuid,
)
from app.services.market_monitor.ports import (
    BasketStorePort,
    FxFallbackPort,
    PriceDataPort,
)
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.schemas import ValidateScopeCommand
from app.services.market_monitor.storage_policy import (
    ARTIFACT_ID_PREFIX,
    CHECKPOINT_POLICY,
    MB_APPLICATION_ID,
    STORAGE_POLICY,
)
from app.services.market_monitor.price_backfill import (
    BasketReferenceMonthMissing,
    ReportPriceBackfillUnavailable,
)
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.sql_repository import SqlPriceCacheRepository
from app.shared.infrastructure.execution import OperationExecutor
from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.infrastructure.market_data import (
    BasketAdapterValidationError,
    PriceCacheDataAdapter,
    SqlBasketStoreAdapter,
    TradingEconomicsFxAdapter,
)
from app.shared.persistence.ports import StorageConflict
from scripts import check_architecture

ROOT = Path(__file__).resolve().parents[1]
CURRENT_MONTH = date(2026, 4, 1)


def _month_dates_ending(target_year: int, target_month: int, count: int) -> list[date]:
    months: list[date] = []
    year, month = target_year, target_month
    for _ in range(count):
        months.append(date(year, month, 1))
        month -= 1
        if month == 0:
            month = 12
            year -= 1
    months.reverse()
    return months


def _seed_sqlite_price_cache(
    tmp_path: Path,
    *,
    country_iso3: str = "SDN",
    country_name: str = "Sudan",
    currency_code: str = "SDG",
    currency_name: str = "Sudanese Pound",
    include_target_month_beans: bool = True,
    include_modules: bool = True,
    include_five_year_history: bool = True,
    multi_currency_noise: bool = False,
) -> tuple[Any, SqlPriceCacheRepository, str]:
    db_path = tmp_path / f"price_cache_{country_iso3.lower()}.sqlite3"
    engine = create_engine(f"sqlite:///{db_path}", future=True)
    apply_migrations(engine, "sqlite")
    repo = SqlPriceCacheRepository(engine)

    version_id = repo.create_cache_version(
        cache_version_id=f"ver-{country_iso3.lower()}-1",
        refresh_type="weekly_full",
        triggered_by="pytest",
    )
    repo.insert_units(
        version_id,
        [
            {"commodity_unit_id": 1, "commodity_unit_name": "KG", "conversion_to_kg_l": 1.0},
            {"commodity_unit_id": 2, "commodity_unit_name": "L", "conversion_to_kg_l": 1.0},
            {"commodity_unit_id": 3, "commodity_unit_name": "Head", "conversion_to_kg_l": None},
            {"commodity_unit_id": 4, "commodity_unit_name": "Day", "conversion_to_kg_l": None},
        ],
    )
    repo.insert_currencies(
        version_id,
        [
            {"currency_id": 10, "currency_code": currency_code, "currency_name": currency_name},
            {"currency_id": 99, "currency_code": "USD", "currency_name": "US Dollar"},
        ],
    )

    commodities = [
        {
            "commodity_id": 101,
            "commodity_name": "Sorghum",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "category_name": "cereals and tubers",
        },
        {
            "commodity_id": 102,
            "commodity_name": "Beans",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "category_name": "pulses and nuts",
        },
        {
            "commodity_id": 103,
            "commodity_name": "Vegetable Oil",
            "commodity_unit_id": None,  # exercises price-row unit fallback
            "commodity_unit_name": None,
            "category_name": "oil and fats",
        },
        {
            "commodity_id": 104,
            "commodity_name": "Sugar",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "category_name": "miscellaneous food",
        },
    ]
    if include_modules:
        commodities.extend(
            [
                {
                    "commodity_id": 201,
                    "commodity_name": "Fuel (diesel)",
                    "commodity_unit_id": 2,
                    "commodity_unit_name": "L",
                    "category_name": "non-food",
                },
                {
                    "commodity_id": 202,
                    "commodity_name": "Meat (beef)",
                    "commodity_unit_id": 1,
                    "commodity_unit_name": "KG",
                    "category_name": "meat, fish and eggs",
                },
                {
                    "commodity_id": 203,
                    "commodity_name": "Livestock (goat)",
                    "commodity_unit_id": 3,
                    "commodity_unit_name": "Head",
                    "category_name": "meat, fish and eggs",
                },
                {
                    "commodity_id": 204,
                    "commodity_name": "Wage (non-qualified labour)",
                    "commodity_unit_id": 4,
                    "commodity_unit_name": "Day",
                    "category_name": "non-food",
                },
            ]
        )

    markets = [
        {"market_id": 1, "market_name": "Khartoum Central", "admin1_name": "Khartoum"},
        {"market_id": 2, "market_name": "Kassala Market", "admin1_name": "Kassala"},
        {"market_id": 3, "market_name": "Nyala Market", "admin1_name": "South Darfur"},
    ]

    month_count = 73 if include_five_year_history else 13
    months = _month_dates_ending(2026, 3, month_count)
    target_date = date(2026, 3, 1)
    region_multipliers = {
        (1, "Khartoum", "Khartoum Central"): 1.0,
        (2, "Kassala", "Kassala Market"): 1.15,
        (3, "South Darfur", "Nyala Market"): 1.30,
    }

    prices: list[dict[str, Any]] = []
    for idx, m_date in enumerate(months):
        growth = 1.0 + (idx * 0.015)
        for (m_id, adm1, m_name), reg_mult in region_multipliers.items():
            base_items = [
                (101, "Sorghum", 1, "KG", round(900.0 * growth * reg_mult, 2)),
                (102, "Beans", 1, "KG", round(1400.0 * growth * reg_mult, 2)),
                (103, "Vegetable Oil", 2, "L", round(2200.0 * growth * reg_mult, 2)),
                (104, "Sugar", 1, "KG", round(1600.0 * growth * reg_mult, 2)),
            ]
            if include_modules:
                base_items.extend(
                    [
                        (201, "Fuel (diesel)", 2, "L", round(1800.0 * growth * reg_mult, 2)),
                        (202, "Meat (beef)", 1, "KG", round(4500.0 * growth * reg_mult, 2)),
                        (203, "Livestock (goat)", 3, "Head", round(55000.0 * growth * reg_mult, 2)),
                        (204, "Wage (non-qualified labour)", 4, "Day", round(9500.0 * growth, 2)),
                    ]
                )
            for cid, cname, uid, uname, price_val in base_items:
                if cid == 102 and m_date == target_date and not include_target_month_beans:
                    continue
                prices.append(
                    {
                        "commodity_id": cid,
                        "commodity_name": cname,
                        "market_id": m_id,
                        "market_name": m_name,
                        "admin1_name": adm1,
                        "price_date": m_date.isoformat(),
                        "price": price_val,
                        "currency_id": 10,
                        "currency_code": currency_code,
                        "currency_name": currency_name,
                        "commodity_unit_id": uid,
                        "commodity_unit_name": uname,
                        "price_type_id": 15,
                        "price_type_name": "Retail",
                        "price_flag": "actual",
                        "observations": 4,
                        "data_source": "PriceCache",
                    }
                )
        if multi_currency_noise and m_date == target_date:
            prices.append(
                {
                    "commodity_id": 104,
                    "commodity_name": "Sugar",
                    "market_id": 1,
                    "market_name": "Khartoum Central",
                    "admin1_name": "Khartoum",
                    "price_date": m_date.isoformat(),
                    "price": 2.5,
                    "currency_id": 99,
                    "currency_code": "USD",
                    "currency_name": "US Dollar",
                    "commodity_unit_id": 1,
                    "commodity_unit_name": "KG",
                    "price_type_id": 15,
                    "price_type_name": "Retail",
                    "price_flag": "actual",
                    "observations": 1,
                    "data_source": "PriceCache",
                }
            )

    repo.insert_country_snapshot(
        cache_version_id=version_id,
        country_iso3=country_iso3,
        country_name=country_name,
        commodities=commodities,
        markets=markets,
        prices=prices,
        latest_price_date=target_date,
        currency_code=currency_code,
        currency_name=currency_name,
    )
    repo.record_country_result(
        cache_version_id=version_id,
        country_iso3=country_iso3,
        status="success",
        rows_prices=len(prices),
        rows_commodities=len(commodities),
        rows_markets=len(markets),
        latest_price_date=target_date,
    )
    repo.publish_cache_version(
        version_id,
        country_iso3s=[country_iso3],
        status="active",
    )
    return engine, repo, version_id


class _FakeDataBridgesClient:
    def __init__(
        self,
        *,
        price_rows: list[dict[str, Any]] | None = None,
        fx_rows: list[dict[str, Any]] | None = None,
        sleep_seconds: float = 0.0,
        raise_exc: Exception | None = None,
    ) -> None:
        self.price_rows = list(price_rows or [])
        self.fx_rows = list(fx_rows or [])
        self.sleep_seconds = sleep_seconds
        self.raise_exc = raise_exc
        self.calls: list[tuple[str, Any]] = []

    def fetch_monthly_price_rows(
        self,
        country_iso3: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        commodity_id: int | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append(("prices", country_iso3, commodity_id, start_date, end_date))
        if self.sleep_seconds > 0:
            time.sleep(self.sleep_seconds)
        if self.raise_exc is not None:
            raise self.raise_exc
        if commodity_id is None:
            return list(self.price_rows)
        return [r for r in self.price_rows if int(r.get("commodity_id") or 0) == int(commodity_id)]

    def fetch_exchange_rate_rows(
        self,
        country_iso3: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append(("fx", country_iso3, start_date, end_date))
        if self.sleep_seconds > 0:
            time.sleep(self.sleep_seconds)
        if self.raise_exc is not None:
            raise self.raise_exc
        return list(self.fx_rows)

    def fetch_commodities(self, country_iso3: str) -> list[dict[str, Any]]:
        return []

    def fetch_markets(self, country_iso3: str) -> list[dict[str, Any]]:
        return []


def _compose_mb_runtime(
    tmp_path: Path,
    *,
    engine: Any,
    repo: SqlPriceCacheRepository,
    databridges: _FakeDataBridgesClient | None = None,
    fx_fallback: FxFallbackPort | None = None,
) -> MarketBulletinRuntime:
    store_root = tmp_path / "hitl_store"
    artifacts = LocalArtifacts(store_root / "artifacts", id_prefix=ARTIFACT_ID_PREFIX)
    repository = SQLiteRepository(
        store_root / "domain.sqlite3",
        artifacts,
        policy=STORAGE_POLICY,
    )
    checkpoints = SQLiteCheckpoints(
        store_root / "checkpoints",
        policy=CHECKPOINT_POLICY,
    )
    executor = create_autospec(OperationExecutor, instance=True)
    price_adapter = PriceCacheDataAdapter(
        repository=repo,
        engine=engine,
        databridges_adapter=databridges or _FakeDataBridgesClient(),
        current_month_fn=lambda: CURRENT_MONTH,
    )
    basket_adapter = SqlBasketStoreAdapter(engine=engine)
    te_adapter = fx_fallback or TradingEconomicsFxAdapter(environment={})
    return MarketBulletinRuntime(
        repository=repository,
        artifacts=artifacts,
        checkpoints=checkpoints,
        executor=executor,
        sources={},
        price_data=price_adapter,
        baskets=basket_adapter,
        fx_fallback=te_adapter,
    )


# ---------------------------------------------------------------------------
# 1. Architecture Guard, Identity & Inert Import Tests
# ---------------------------------------------------------------------------


def test_architecture_guard_enforces_strict_hitl_market_bulletin_boundary() -> None:
    assert check_architecture.check(ROOT) == []

    forbidden_samples = [
        (
            "app/services/market_monitor/bad_price_cache.py",
            "from app.services.price_cache.schemas import CacheStatus\n",
            "HITL Market Bulletin boundary imports legacy VAM module or sibling service",
        ),
        (
            "app/services/market_monitor/bad_mfi.py",
            "from app.services.mfi_drafter.schemas import Session\n",
            "HITL Market Bulletin boundary imports legacy VAM module or sibling service",
        ),
        (
            "app/services/market_monitor/bad_runs.py",
            "from app.shared.runs import store\n",
            "HITL Market Bulletin boundary imports legacy VAM module or sibling service",
        ),
        (
            "app/services/market_monitor/bad_llm.py",
            "from app.shared.llm.client import generate_text\n",
            "HITL Market Bulletin boundary imports legacy VAM module or sibling service",
        ),
        (
            "app/services/market_monitor/bad_requests.py",
            "import requests\n",
            "HITL Market Bulletin boundary imports direct HTTP, SQL, or external data client",
        ),
        (
            "app/services/market_monitor/bad_httpx.py",
            "import httpx\n",
            "HITL Market Bulletin boundary imports direct HTTP, SQL, or external data client",
        ),
        (
            "app/services/market_monitor/bad_sql.py",
            "import sqlalchemy\n",
            "HITL Market Bulletin boundary imports direct HTTP, SQL, or external data client",
        ),
        (
            "app/services/market_monitor/bad_cloud.py",
            "from app.shared.cloud import storage_client\n",
            "HITL Market Bulletin boundary imports legacy VAM module or sibling service",
        ),
        (
            "app/services/market_monitor/bad_fastapi.py",
            "from fastapi import APIRouter\n",
            "application service depends on HTTP framework",
        ),
    ]
    for path, src, expected in forbidden_samples:
        errors = check_architecture.inspect_python(path, src)
        assert expected in errors, f"Expected {expected!r} for {path}, got {errors}"

    # Thin HTTP adapter path is explicitly allowed to import FastAPI when added in Phase 5
    assert (
        check_architecture.inspect_python(
            "app/services/market_monitor/http.py",
            "from fastapi import APIRouter\n",
        )
        == []
    )

    # Market-data infrastructure bridge is allowed to import price_cache, but NEVER market_monitor or mfi_drafter
    assert (
        check_architecture.inspect_python(
            "app/shared/infrastructure/market_data/price_cache_adapter.py",
            "from app.services.price_cache.sql_repository import SqlPriceCacheRepository\n",
        )
        == []
    )
    assert "shared imports product service" in check_architecture.inspect_python(
        "app/shared/infrastructure/market_data/bad_back_import.py",
        "from app.services.market_monitor.ports import PriceDataPort\n",
    )
    assert "shared imports product service" in check_architecture.inspect_python(
        "app/shared/persistence/bad_price_cache.py",
        "from app.services.price_cache.schemas import CacheStatus\n",
    )


def test_hitl_modules_and_market_data_adapters_are_inert_on_import() -> None:
    hitl_script = """
import pathlib
import socket
import sqlite3
import sys

def _forbid(*args, **kwargs):
    raise AssertionError("side effect executed during module import")

sqlite3.connect = _forbid
socket.getaddrinfo = _forbid
def _forbid_mkdir(self, *args, **kwargs):
    raise AssertionError(f"Path.mkdir called on import: {self}")
pathlib.Path.mkdir = _forbid_mkdir

modules = [
    "app.services.market_monitor.storage_policy",
    "app.services.market_monitor.identity",
    "app.services.market_monitor.ports",
    "app.services.market_monitor.runtime",
    "app.services.market_monitor.schemas",
    "app.services.market_monitor.contracts",
    "app.services.market_monitor.catalog_service",
    "app.services.market_monitor.scope_validation",
    "app.services.market_monitor.analytical_schemas",
    "app.services.market_monitor.analysis",
    "app.services.market_monitor.facts",
    "app.services.market_monitor.table_projection",
    "app.services.market_monitor.service",
]
for mod in modules:
    __import__(mod)

assert "fastapi" not in sys.modules, "fastapi was imported transitively"
assert "app.services.price_cache" not in sys.modules, "price_cache was imported by HITL domain"
assert "app.shared.infrastructure.market_data" not in sys.modules, "concrete market_data adapters imported by HITL domain"
"""
    completed_hitl = subprocess.run(
        [sys.executable, "-c", hitl_script],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed_hitl.returncode == 0, completed_hitl.stderr or completed_hitl.stdout

    adapter_script = """
import pathlib
import socket
import sqlite3
import sys

def _forbid(*args, **kwargs):
    raise AssertionError("side effect executed during adapter import")

sqlite3.connect = _forbid
socket.getaddrinfo = _forbid
def _forbid_mkdir(self, *args, **kwargs):
    raise AssertionError(f"Path.mkdir called on import: {self}")
pathlib.Path.mkdir = _forbid_mkdir

for mod in [
    "app.shared.infrastructure.market_data",
    "app.shared.infrastructure.market_data.price_cache_adapter",
    "app.shared.infrastructure.market_data.basket_adapter",
    "app.shared.infrastructure.market_data.tradingeconomics_adapter",
]:
    __import__(mod)

assert "fastapi" not in sys.modules, "fastapi was imported transitively"
assert "app.services.market_monitor" not in sys.modules, "market_monitor was imported by market_data adapter"
"""
    completed_adapters = subprocess.run(
        [sys.executable, "-c", adapter_script],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed_adapters.returncode == 0, (
        completed_adapters.stderr or completed_adapters.stdout
    )


def test_protocol_ports_autospec_and_identity_isolation() -> None:
    price_mock = create_autospec(PriceDataPort, instance=True, spec_set=True)
    basket_mock = create_autospec(BasketStorePort, instance=True, spec_set=True)
    fx_mock = create_autospec(FxFallbackPort, instance=True, spec_set=True)
    assert isinstance(price_mock, PriceDataPort)
    assert isinstance(basket_mock, BasketStorePort)
    assert isinstance(fx_mock, FxFallbackPort)

    assert MB_APPLICATION_ID == 0x4D423230
    assert ARTIFACT_ID_PREFIX == "mb"
    digest = "a" * 64
    assert artifact_uuid(digest) == uuid5(NAMESPACE_URL, f"mb:sha256:{digest}")
    assert artifact_uuid(digest) != uuid5(NAMESPACE_URL, f"mfi:sha256:{digest}")

    req_id = UUID("11111111-2222-3333-4444-555555555555")
    val_id = validated_scope_uuid(req_id)
    assert val_id == validated_scope_uuid(req_id)
    sess_id = session_uuid(req_id, val_id)
    assert sess_id == session_uuid(req_id, val_id)
    assert val_id != sess_id
    u_comm = unit_uuid(sess_id, "commodity_analysis")
    assert u_comm != unit_uuid(sess_id, "highlights")
    assert evidence_version_uuid(sess_id) == evidence_version_uuid(sess_id)
    assert operation_uuid(sess_id, req_id, "draft") != confirmation_uuid(
        sess_id, u_comm, req_id
    )


# ---------------------------------------------------------------------------
# 2. Concrete Market-Data Adapter Tests
# ---------------------------------------------------------------------------


def test_sql_basket_store_adapter_legacy_compatibility_and_lifecycle(tmp_path: Path) -> None:
    engine, _repo, _ = _seed_sqlite_price_cache(tmp_path)
    adapter = SqlBasketStoreAdapter(engine=engine)

    # Seed a pre-existing v1 primary basket row directly in SQL and verify neutral adapter reads it
    legacy_version_id = str(uuid4())
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO country_food_basket_versions (
                    basket_version_id,
                    country_iso3,
                    basket_role,
                    basket_name,
                    short_description,
                    scope_type,
                    version_number,
                    status,
                    created_at,
                    created_by_user_id,
                    cache_version_id_at_creation,
                    change_note
                ) VALUES (
                    :vid,
                    'SDN',
                    'primary',
                    'MEB',
                    NULL,
                    'national',
                    1,
                    'active',
                    '2026-01-01T00:00:00+00:00',
                    'legacy_editor',
                    NULL,
                    'legacy seed'
                )
                """
            ),
            {"vid": legacy_version_id},
        )
        for item_order, (commodity_id, commodity_name, unit_id, unit_name, weight) in enumerate(
            (
                (101, "Sorghum", 1, "KG", 90.0),
                (102, "Lentils", 1, "KG", 15.0),
            ),
            start=1,
        ):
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
                        :iid,
                        :vid,
                        :cid,
                        :cname,
                        :uid,
                        :uname,
                        :weight,
                        :sort_order,
                        NULL
                    )
                    """
                ),
                {
                    "iid": str(uuid4()),
                    "vid": legacy_version_id,
                    "cid": commodity_id,
                    "cname": commodity_name,
                    "uid": unit_id,
                    "uname": unit_name,
                    "weight": weight,
                    "sort_order": item_order,
                },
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
                    'SDN',
                    'primary',
                    :vid,
                    '2026-01-01T00:00:00+00:00',
                    'legacy_editor'
                )
                """
            ),
            {"vid": legacy_version_id},
        )

    from_adapter = adapter.get_baskets("SDN")
    assert from_adapter["primary"] is not None
    assert from_adapter["primary"]["basket_version_id"] == legacy_version_id
    assert from_adapter["primary"]["version_number"] == 1
    assert [i["commodity_id"] for i in from_adapter["primary"]["items"]] == [101, 102]
    assert from_adapter["secondary"] is None

    # Save secondary selected_regions basket through adapter and verify persistence
    sec_v1 = adapter.save_basket(
        "SDN",
        "secondary",
        {
            "basket_name": "Urban Survival Basket",
            "short_description": "Khartoum & Kassala urban household reference basket.",
            "scope_type": "selected_regions",
            "regions": ["Khartoum", "Kassala"],
            "items": [
                {"commodity_id": 101, "weight_quantity": 60.0},
                {"commodity_id": 103, "weight_quantity": 5.0},
            ],
            "created_by_user_id": "co_analyst",
        },
    )
    reloaded_pair = adapter.get_baskets("SDN")
    assert reloaded_pair["secondary"] is not None
    assert reloaded_pair["secondary"]["basket_version_id"] == sec_v1["basket_version_id"]
    assert list(reloaded_pair["secondary"]["regions"]) == ["Khartoum", "Kassala"]

    # Supersede primary basket -> country-wide monotonic version_number=3 active, v1 superseded
    prim_v2 = adapter.save_basket(
        "SDN",
        "primary",
        {
            "basket_name": "MEB",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 95.0},
                {"commodity_id": 102, "weight_quantity": 15.0},
                {"commodity_id": 103, "weight_quantity": 4.5},
            ],
        },
    )
    assert prim_v2["version_number"] == 3
    history = adapter.list_history("SDN", "primary")
    assert [v["version_number"] for v in history] == [3, 1]
    assert [v["status"] for v in history] == ["active", "superseded"]

    # Archive secondary basket
    archived = adapter.archive_secondary("SDN")
    assert archived is not None
    assert archived["status"] == "archived"
    assert adapter.get_baskets("SDN")["secondary"] is None

    # Validation failures
    with pytest.raises(BasketAdapterValidationError):
        adapter.save_basket(
            "SDN",
            "primary",
            {"scope_type": "national", "items": [{"commodity_id": 999999, "weight_quantity": 10.0}]},
        )
    with pytest.raises(BasketAdapterValidationError):
        adapter.save_basket(
            "SDN",
            "secondary",
            {
                "basket_name": "Bad Region Basket",
                "short_description": "Invalid region test",
                "scope_type": "selected_regions",
                "regions": ["NonExistentAdmin1"],
                "items": [{"commodity_id": 101, "weight_quantity": 10.0}],
            },
        )


def test_price_cache_data_adapter_row_hygiene_refresh_and_deadline_budget(tmp_path: Path) -> None:
    engine, repo, version_id = _seed_sqlite_price_cache(
        tmp_path, include_target_month_beans=False, include_five_year_history=False
    )
    backfill_rows = [
        # Valid real row for missing 2026-03 Beans
        {
            "commodity_id": 102,
            "commodity_name": "Beans",
            "market_id": 1,
            "market_name": "Khartoum Central",
            "admin1_name": "Khartoum",
            "price_date": "2026-03-01",
            "price": 1750.0,
            "currency_code": "SDG",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Retail",
            "price_flag": "actual",
            "observations": 3,
        },
        # Duplicate of same key
        {
            "commodity_id": 102,
            "commodity_name": "Beans",
            "market_id": 1,
            "market_name": "Khartoum Central",
            "admin1_name": "Khartoum",
            "price_date": "2026-03-01",
            "price": 1750.0,
            "currency_code": "SDG",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Retail",
            "price_flag": "actual",
            "observations": 3,
        },
        # Non-real forecast row -> must be excluded
        {
            "commodity_id": 102,
            "commodity_name": "Beans",
            "market_id": 2,
            "market_name": "Kassala Market",
            "admin1_name": "Kassala",
            "price_date": "2026-03-01",
            "price": 1900.0,
            "currency_code": "SDG",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Retail",
            "price_flag": "forecast",
        },
        # Future-dated row (2026-06 > CURRENT_MONTH 2026-04) -> must be excluded
        {
            "commodity_id": 102,
            "commodity_name": "Beans",
            "market_id": 1,
            "market_name": "Khartoum Central",
            "admin1_name": "Khartoum",
            "price_date": "2026-06-01",
            "price": 2100.0,
            "currency_code": "SDG",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "price_type_name": "Retail",
            "price_flag": "actual",
        },
    ]
    fake_db = _FakeDataBridgesClient(price_rows=backfill_rows)
    adapter = PriceCacheDataAdapter(
        repository=repo,
        engine=engine,
        databridges_adapter=fake_db,
        current_month_fn=lambda: CURRENT_MONTH,
    )

    meta = adapter.country_metadata("SDN")
    assert meta is not None
    # Commodity 103 had unit=None in catalog -> unit fallback resolved from cached price rows!
    assert meta["price_row_units"][103]["unit_name"] == "L"

    outcome = adapter.fetch_targeted_backfill(
        "SDN",
        commodity_ids=[102],
        start_date=date(2026, 3, 1),
        end_date=date(2026, 6, 30),
        cache_version_id=version_id,
    )
    assert len(outcome["rows"]) == 1
    assert outcome["rows"][0]["price"] == 1750.0
    assert outcome["excluded_non_real_rows"] == 1
    assert outcome["excluded_future_rows"] == 1
    assert outcome["deduplicated_rows"] == 1
    assert outcome["budget_exhausted"] is False

    # Country partial_active cache refresh promotes new version for SDN
    refresh = adapter.refresh_country_cache(
        "SDN",
        start_date=date(2026, 3, 1),
        end_date=date(2026, 4, 30),
        required_commodity_ids=[102],
        source_cache_version_id=version_id,
    )
    assert refresh["status"] == "updated"
    assert refresh["new_cache_version_id"] is not None
    assert refresh["new_cache_version_id"] != version_id
    assert refresh["rows_saved"] == 1

    # Strict budget_deadline timeout aborts slow DataBridges calls immediately
    slow_db = _FakeDataBridgesClient(price_rows=backfill_rows, sleep_seconds=1.5)
    slow_adapter = PriceCacheDataAdapter(
        repository=repo,
        engine=engine,
        databridges_adapter=slow_db,
        current_month_fn=lambda: CURRENT_MONTH,
    )
    t0 = time.monotonic()
    timed_out = slow_adapter.fetch_targeted_backfill(
        "SDN",
        commodity_ids=[101, 102],
        start_date=date(2026, 1, 1),
        end_date=date(2026, 3, 31),
        budget_deadline=t0 + 0.08,
    )
    elapsed = time.monotonic() - t0
    assert elapsed < 0.8
    assert timed_out["budget_exhausted"] is True


def test_tradingeconomics_fx_adapter_mock_transport_redaction_and_budget() -> None:
    secret_key = "guest:super_secret_te_token_123"

    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("c") == secret_key
        if "USDERR:CUR" in str(request.url):
            raise httpx.ConnectError(f"upstream failed for {request.url}", request=request)
        return httpx.Response(
            200,
            json=[
                {"Symbol": "USDSDG:CUR", "DateTime": "2026-02-28T00:00:00", "Close": 1950.0},
                {"Symbol": "USDSDG:CUR", "DateTime": "2026-03-31T00:00:00", "Close": 2145.0},
            ],
        )

    transport = httpx.MockTransport(_handler)
    adapter = TradingEconomicsFxAdapter(
        environment={"TE_API_KEY": secret_key},
        transport=transport,
    )
    ok = adapter.fetch_historical_fx("SDG", date(2025, 3, 1), date(2026, 3, 31))
    assert ok["available"] is True
    assert ok["configured"] is True
    assert ok["symbol"] == "USDSDG:CUR"
    assert len(ok["rows"]) == 2
    assert ok["rows"][-1]["close"] == 2145.0

    # Secret must never leak in error strings
    err = adapter.fetch_historical_fx("ERR", date(2025, 3, 1), date(2026, 3, 31))
    assert err["available"] is False
    assert secret_key not in (err["error"] or "")
    assert "<redacted>" in (err["error"] or "")

    # Unconfigured TE_API_KEY
    unconfigured = TradingEconomicsFxAdapter(environment={}).fetch_historical_fx(
        "SDG", date(2025, 3, 1), date(2026, 3, 31)
    )
    assert unconfigured["available"] is False
    assert unconfigured["configured"] is False

    # Expired budget_deadline
    expired = adapter.fetch_historical_fx(
        "SDG",
        date(2025, 3, 1),
        date(2026, 3, 31),
        budget_deadline=time.monotonic() - 1.0,
    )
    assert expired["available"] is False
    assert expired["timed_out"] is True


# ---------------------------------------------------------------------------
# 3. Catalog Facade & `validate_scope` Contract Tests
# ---------------------------------------------------------------------------


def test_validate_scope_drops_previous_report_text_and_replays_idempotently(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValidationError):
        ValidateScopeCommand.model_validate(
            {
                "request_id": str(uuid4()),
                "country": "Sudan",
                "time_period": "2026-03",
                "previous_report_text": "legacy field must be rejected",
            }
        )

    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path,
        country_iso3="MLI",
        country_name="Mali",
        currency_code="XOF",
        currency_name="CFA Franc BCEAO",
        include_five_year_history=False,
    )
    fake_db = _FakeDataBridgesClient()
    runtime = _compose_mb_runtime(tmp_path, engine=engine, repo=repo, databridges=fake_db)

    mb_service.save_country_basket(
        runtime,
        "Mali",
        "primary",
        {
            "basket_name": "Panier MEB",
            "short_description": "Panier alimentaire national de reference.",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 100.0},
                {"commodity_id": 102, "weight_quantity": 20.0},
            ],
        },
    )

    reportable = mb_service.get_reportable_months(
        runtime, "Mali", current_month=CURRENT_MONTH
    )
    assert "2026-03" in reportable["reportable_months"]
    assert reportable["latest_reportable_month"] == "2026-03"

    req_id = uuid4()
    cmd = ValidateScopeCommand(
        request_id=req_id,
        country="Mali",
        time_period="2026-03",
        language="auto",
        commodity_list=("Sugar",),
        enabled_modules=("fuel_energy", "labour_market"),
    )
    preview = mb_service.validate_scope(
        runtime, cmd, current_month=CURRENT_MONTH, environ={}
    )
    assert preview.validation_id == validated_scope_uuid(cmd.request_id)
    assert preview.valid is True
    assert preview.replayed is False
    assert preview.resolved_language == "fr"
    assert preview.locale == "fr_FR"
    assert preview.language_source == "country_default"
    assert preview.additional_commodity_ids == (104,)
    assert preview.eligible_modules == ("fuel_energy", "labour_market")

    # Mutate underlying port adapter to fail if called during idempotent replay!
    def _must_not_be_called(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Market-data port must not be called on idempotent replay")

    runtime.price_data.query_monthly_prices = _must_not_be_called  # type: ignore[method-assign]
    replayed = mb_service.validate_scope(
        runtime, cmd, current_month=CURRENT_MONTH, environ={}
    )
    assert replayed.replayed is True
    assert replayed.scope_sha256 == preview.scope_sha256
    assert replayed.validation_id == preview.validation_id

    # Same request_id with different body -> StorageConflict("idempotency_conflict")
    conflicting_cmd = ValidateScopeCommand(
        request_id=req_id,
        country="Mali",
        time_period="2026-02",
        language="auto",
    )
    with pytest.raises(StorageConflict) as exc_info:
        mb_service.validate_scope(
            runtime, conflicting_cmd, current_month=CURRENT_MONTH, environ={}
        )
    assert exc_info.value.code == "idempotency_conflict"


def test_validate_scope_hard_gate_409_503_and_error_mappings(tmp_path: Path) -> None:
    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path, include_target_month_beans=False, include_five_year_history=False
    )
    empty_db = _FakeDataBridgesClient(price_rows=[])
    runtime = _compose_mb_runtime(tmp_path, engine=engine, repo=repo, databridges=empty_db)

    # 1. No primary basket configured -> 409 basket_not_configured
    with pytest.raises(ContractError) as no_basket_err:
        mb_service.validate_scope(
            runtime,
            ValidateScopeCommand(request_id=uuid4(), country="Sudan", time_period="2026-03"),
            current_month=CURRENT_MONTH,
        )
    assert no_basket_err.value.status == 409
    assert no_basket_err.value.error.code == "basket_not_configured"

    # Configure primary basket containing Sorghum (101) + Beans (102, missing in 2026-03)
    baskets = mb_service.save_country_basket(
        runtime,
        "Sudan",
        "primary",
        {
            "basket_name": "MEB",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 90.0},
                {"commodity_id": 102, "weight_quantity": 15.0},
            ],
        },
    )
    active_primary_id = baskets["primary"]["basket_version_id"]

    # 2. Stale basket_version_id -> 409 basket_version_conflict
    with pytest.raises(ContractError) as stale_err:
        mb_service.validate_scope(
            runtime,
            ValidateScopeCommand(
                request_id=uuid4(),
                country="Sudan",
                time_period="2026-03",
                primary_basket_version_id="stale-version-id",
            ),
            current_month=CURRENT_MONTH,
        )
    assert stale_err.value.status == 409
    assert stale_err.value.error.code == "basket_version_conflict"

    # 3. Missing target-month basket component in both cache & DataBridges -> 409 basket_reference_month_missing
    with pytest.raises(ContractError) as gap_err:
        mb_service.validate_scope(
            runtime,
            ValidateScopeCommand(
                request_id=uuid4(),
                country="Sudan",
                time_period="2026-03",
                primary_basket_version_id=active_primary_id,
            ),
            current_month=CURRENT_MONTH,
        )
    assert gap_err.value.status == 409
    assert gap_err.value.error.code == "basket_reference_month_missing"
    assert isinstance(gap_err.value.__cause__, BasketReferenceMonthMissing)
    assert "price_gap_report" in gap_err.value.error.details

    # 4. DataBridges backfill fails while hard gap remains -> 503 price_backfill_unavailable
    failing_db = _FakeDataBridgesClient(raise_exc=RuntimeError("DataBridges 503 outage"))
    failing_runtime = _compose_mb_runtime(
        tmp_path / "failing_rt", engine=engine, repo=repo, databridges=failing_db
    )
    with pytest.raises(ContractError) as unavail_err:
        mb_service.validate_scope(
            failing_runtime,
            ValidateScopeCommand(
                request_id=uuid4(),
                country="Sudan",
                time_period="2026-03",
                primary_basket_version_id=active_primary_id,
            ),
            current_month=CURRENT_MONTH,
        )
    assert unavail_err.value.status == 503
    assert unavail_err.value.error.code == "price_backfill_unavailable"
    assert isinstance(unavail_err.value.__cause__, ReportPriceBackfillUnavailable)

    # 5. Future month -> 422 future_time_period; Disabled second basket -> 503 second_basket_disabled
    with pytest.raises(ContractError) as future_err:
        mb_service.validate_scope(
            runtime,
            ValidateScopeCommand(request_id=uuid4(), country="Sudan", time_period="2026-05"),
            current_month=CURRENT_MONTH,
        )
    assert future_err.value.status == 422
    assert future_err.value.error.code == "future_time_period"

    with pytest.raises(ContractError) as sec_disabled_err:
        mb_service.validate_scope(
            runtime,
            ValidateScopeCommand(
                request_id=uuid4(),
                country="Sudan",
                time_period="2026-02",
                secondary_basket_version_id="explicit-sec-id",
            ),
            current_month=CURRENT_MONTH,
            environ={"MARKET_MONITOR_SECOND_BASKET_ENABLED": "false"},
        )
    assert sec_disabled_err.value.status == 503
    assert sec_disabled_err.value.error.code == "second_basket_disabled"


def test_fx_usability_switches_from_static_official_to_unofficial_or_te_fallback(
    tmp_path: Path,
) -> None:
    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path, include_five_year_history=False, multi_currency_noise=True
    )
    months_13 = _month_dates_ending(2026, 3, 13)
    # Official FX pegged at 1.0 SDG/USD -> implied MEB > 100,000 USD (scale-inconsistent!)
    # Unofficial FX rises realistically from 1800 -> 2400 SDG/USD -> selected!
    fx_rows = []
    for idx, m_date in enumerate(months_13):
        fx_rows.append(
            {
                "date": m_date.isoformat(),
                "currency_code": "SDG",
                "value": 1.0,
                "is_official": True,
                "rate_type": "Official",
            }
        )
        fx_rows.append(
            {
                "date": m_date.isoformat(),
                "currency_code": "SDG",
                "value": 1800.0 + idx * 50.0,
                "is_official": False,
                "rate_type": "Parallel",
            }
        )

    runtime = _compose_mb_runtime(
        tmp_path,
        engine=engine,
        repo=repo,
        databridges=_FakeDataBridgesClient(fx_rows=fx_rows),
    )
    mb_service.save_country_basket(
        runtime,
        "Sudan",
        "primary",
        {
            "basket_name": "MEB",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 90.0},
                {"commodity_id": 102, "weight_quantity": 15.0},
            ],
        },
    )
    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            commodity_list=("Sugar",),
            enabled_modules=("exchange_rate",),
        ),
        current_month=CURRENT_MONTH,
    )
    fx_eval = next(e for e in preview.module_evaluations if e.module_id == "exchange_rate")
    assert fx_eval.status == "eligible"
    assert fx_eval.source == "DataBridges (unofficial)"
    # Multi-currency USD noise row was excluded with a structured warning
    assert any(w.code == "multiple_currencies_excluded" for w in preview.warnings)


# ---------------------------------------------------------------------------
# 4. Deterministic Analysis, Anti-Comparison Policy, Facts, Figures & Tables
# ---------------------------------------------------------------------------


def test_deterministic_analysis_dual_basket_anti_comparison_localization_and_tables(
    tmp_path: Path,
) -> None:
    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path,
        country_iso3="COL",
        country_name="Colombia",
        currency_code="COP",
        currency_name="Colombian Peso",
        include_modules=True,
        include_five_year_history=True,
    )
    months_13 = _month_dates_ending(2026, 3, 13)
    fx_rows = [
        {
            "date": m_date.isoformat(),
            "currency_code": "COP",
            "value": 3900.0 + idx * 55.0,
            "is_official": True,
            "rate_type": "Official",
        }
        for idx, m_date in enumerate(months_13)
    ]
    runtime = _compose_mb_runtime(
        tmp_path,
        engine=engine,
        repo=repo,
        databridges=_FakeDataBridgesClient(fx_rows=fx_rows),
    )

    # Primary national basket (Sorghum 101 + Beans 102)
    mb_service.save_country_basket(
        runtime,
        "Colombia",
        "primary",
        {
            "basket_name": "Canasta Basica Nacional",
            "short_description": "Canasta nacional de referencia.",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 25.5},
                {"commodity_id": 102, "weight_quantity": 10.0},
            ],
        },
    )
    # Secondary selected_regions basket including Meat (beef) 202 + Sugar 104
    mb_service.save_country_basket(
        runtime,
        "Colombia",
        "secondary",
        {
            "basket_name": "Canasta Regional Norte",
            "short_description": "Canasta focalizada en dos departamentos.",
            "scope_type": "selected_regions",
            "regions": ["Khartoum", "Kassala"],
            "items": [
                {"commodity_id": 104, "weight_quantity": 8.25},
                {"commodity_id": 202, "weight_quantity": 4.0},
            ],
        },
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Colombia",
            time_period="2026-03",
            language="auto",
            include_secondary_basket=True,
            additional_commodity_ids=(103,),
            enabled_modules=(
                "exchange_rate",
                "fuel_energy",
                "livestock_animal_products",
                "labour_market",
            ),
        ),
        current_month=CURRENT_MONTH,
    )
    assert preview.resolved_language == "es"
    assert preview.secondary_basket_included is True
    assert preview.eligible_modules == (
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
        "labour_market",
    )

    sess_id = session_uuid(uuid4(), preview.validation_id)
    bundle = mb_service.prepare_deterministic_artifacts(
        runtime,
        preview.validation_id,
        session_id=sess_id,
    )
    profile = bundle.profile

    # Anti-comparison invariants (national primary vs selected_regions secondary)
    policy = profile.basket_context.comparison_policy
    assert policy.direct_absolute_cost_comparison_allowed is False
    assert policy.never_merge_add_or_average_baskets is True
    assert policy.cost_share_is_composition_not_causal is True
    assert policy.effective_geography_matches is False
    assert policy.mom.faster_slower_allowed is False
    assert policy.yoy.faster_slower_allowed is False
    assert policy.mom.joint_direction_allowed is True
    # MB-2.2: small MoM moves within +/-1.0% classify as 'stable' (aligned with stable_mom_band_pct)
    assert policy.mom.shared_direction == "stable"

    # Component cost share is explicitly tagged non-causal
    assert all(
        c.interpretation == "cost_composition_only_not_causal_driver"
        for c in profile.basket_context.primary.components
    )
    assert (
        "not causal driver"
        in profile.analytical_facts["fact.basket.primary.top_cost_share"].rendered_text
    )

    # 5-year historical comparison & regional rankings
    assert profile.basket_context.primary.five_year_comparison.available is True
    assert profile.basket_context.primary.five_year_comparison.sample_count == 5
    rankings = profile.basket_context.primary.regional_rankings
    assert rankings is not None
    assert rankings.maximum_regions == ("South Darfur",)
    assert rankings.minimum_regions == ("Khartoum",)
    assert profile.analytical_facts["fact.region.primary.maximum"].member_ids == ("South Darfur",)
    assert profile.analytical_facts["fact.region.primary.minimum"].member_ids == ("Khartoum",)

    # Optional module basket relevance invariants
    assert profile.modules["exchange_rate"].basket_relevance.named_basket_mentions_allowed is False
    assert profile.modules["fuel_energy"].basket_relevance.named_basket_mentions_allowed is False
    # Secondary basket contains Meat (beef) (202) -> livestock module links to secondary basket only!
    live_rel = profile.modules["livestock_animal_products"].basket_relevance
    assert live_rel.named_basket_mentions_allowed is True
    assert [link["role"] for link in live_rel.basket_links] == ["secondary"]
    # Labour purchasing power is tied strictly to primary staple Sorghum; secondary_purchasing_power_allowed is False
    lab_rel = profile.modules["labour_market"].basket_relevance
    assert lab_rel.secondary_purchasing_power_allowed is False
    assert lab_rel.primary_staple_link is not None
    assert lab_rel.primary_staple_link["staple_name"] == "Sorghum"

    # Spanish localized basket definitions table & arrow KPIs
    b_table = bundle.basket_definitions_table
    assert b_table.language == "es"
    assert b_table.headers["basket"] == "Canasta / rol"
    assert b_table.headers["scope"] == "Ámbito"
    assert len(b_table.rows) == 2
    assert "25,5 KG Sorghum" in b_table.rows[0].display["composition"]
    assert any("↑" in kpi.mom_display and " %" in kpi.mom_display for kpi in profile.formatted_kpis)

    # Planned ReviewUnits & FigureJobs (including exchange_rate_trend)
    validate_unit_plan(bundle.planned_units)
    assert [u.kind for u in bundle.planned_units] == [
        "commodity_analysis",
        "regional_highlights",
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
        "labour_market",
        "market_overview",
        "highlights",
    ]
    fig_ids = {job.figure_id for job in bundle.figure_jobs if job.status == "ready_to_render"}
    assert {
        "food_basket_trend_primary",
        "food_basket_trend_secondary",
        "regional_comparison_primary",
        "regional_comparison_secondary",
        "exchange_rate_trend",
        "fuel_prices",
        "livestock_animal_products",
        "labour_market",
    }.issubset(fig_ids)

    # All 5 downloadable raw tables persisted & verified in ArtifactStore
    names = [item.name for item in bundle.raw_table_downloads]
    assert names == [
        "market_bulletin_price_data.csv",
        "market_bulletin_price_data.json",
        "basket_series_national.csv",
        "basket_series_regional.csv",
        "commodity_statistics.csv",
    ]
    for item in bundle.raw_table_downloads:
        raw_bytes = runtime.artifacts.read_verified(item.artifact)
        assert len(raw_bytes) == item.artifact.size
        if item.mime_type == "text/csv":
            decoded = raw_bytes.decode("utf-8-sig")
            reader = list(csv.reader(io.StringIO(decoded)))
            assert len(reader) >= 2
        else:
            parsed = json.loads(raw_bytes.decode("utf-8"))
            assert parsed["analytical_constraints_sha256"] == profile.analytical_constraints_sha256

    # Hash determinism under input price-row permutation
    _, frozen_dataset = mb_service.load_frozen_market_dataset(runtime, preview.validation_id)
    permuted_dataset = frozen_dataset.model_copy(
        update={
            "report_price_rows": tuple(reversed(frozen_dataset.report_price_rows)),
            "history_price_rows": tuple(reversed(frozen_dataset.history_price_rows)),
        }
    )
    permuted_profile = build_market_bulletin_analysis(permuted_dataset)
    assert permuted_profile.analytical_constraints_sha256 == profile.analytical_constraints_sha256


def test_trajectory_regimes_regional_ties_terminology_and_missing_modules(
    tmp_path: Path,
) -> None:
    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path,
        country_iso3="ECU",
        country_name="Ecuador",
        currency_code="USD",
        currency_name="US Dollar",
        include_modules=False,
        include_five_year_history=False,
    )
    runtime = _compose_mb_runtime(tmp_path, engine=engine, repo=repo)
    mb_service.save_country_basket(
        runtime,
        "Ecuador",
        "primary",
        {
            "basket_name": "MEB",
            "scope_type": "national",
            "items": [{"commodity_id": 101, "weight_quantity": 50.0}],
        },
    )
    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Ecuador",
            time_period="2026-03",
            language="en",
            commodity_list=("Beans", "Vegetable Oil", "Sugar"),
            enabled_modules=("exchange_rate", "fuel_energy", "livestock_animal_products", "labour_market"),
        ),
        current_month=CURRENT_MONTH,
    )
    # All 4 requested optional modules gracefully become not_applicable with explicit reasons
    assert preview.eligible_modules == ()
    assert all(ev.status == "not_applicable" and ev.limitation for ev in preview.module_evaluations)

    _, dataset = mb_service.load_frozen_market_dataset(runtime, preview.validation_id)

    # Construct synthetic price rows exercising:
    # - Regional tie between Kassala and Khartoum (identical target-month cost)
    # - Volatile trajectory (2 commodities surging +60% MoM -> hyperinflation, 2 falling -25% MoM)
    rewritten_rows = []
    for row in dataset.report_price_rows:
        price = row.price
        # Equalize regional prices for Sorghum (101) in Khartoum & Kassala on 2026-03-01 to create an exact tie
        if row.commodity_id == 101 and row.price_date == date(2026, 3, 1):
            price = 1000.0 if row.admin1_name in {"Khartoum", "Kassala"} else 1400.0
        elif row.commodity_id == 101 and row.price_date == date(2026, 2, 1):
            price = 1000.0
        elif row.commodity_id in {102, 103} and row.price_date == date(2026, 3, 1):
            price = 3200.0
        elif row.commodity_id in {102, 103} and row.price_date == date(2026, 2, 1):
            price = 1800.0  # +77.8% MoM -> hyperinflation!
        elif row.commodity_id == 104 and row.price_date == date(2026, 3, 1):
            price = 900.0
        elif row.commodity_id == 104 and row.price_date == date(2026, 2, 1):
            price = 1400.0  # -35.7% MoM
        rewritten_rows.append(row.model_copy(update={"price": price}))

    volatile_dataset = dataset.model_copy(update={"report_price_rows": tuple(rewritten_rows)})
    volatile_profile = build_market_bulletin_analysis(
        volatile_dataset, config=MBAnalysisConfig()
    )
    assert volatile_profile.overall_trajectory == "volatile"
    # MB-3.1: single-commodity spikes never authorize 'hyperinflation' (basket-only),
    # though individual commodities still receive high/severe inflation flags and anomaly checks.
    assert volatile_profile.terminology_authorizations["any_hyperinflation_allowed"] is False
    assert volatile_profile.terminology_authorizations["hyperinflation_commodities"] == []
    assert "Beans" in volatile_profile.terminology_authorizations["high_inflation_commodities"]
    assert {w.commodity_name for w in volatile_profile.anomaly_warnings} >= {
        "Beans",
        "Vegetable Oil",
    }
    rankings = volatile_profile.basket_context.primary.regional_rankings
    assert rankings is not None
    assert rankings.minimum_regions == ("Kassala", "Khartoum")

    # Unit plan with 0 eligible optional modules has exactly the 4 core units
    units = plan_review_units(volatile_profile)
    assert len(units) == 4
    assert [u.kind for u in units] == [
        "commodity_analysis",
        "regional_highlights",
        "market_overview",
        "highlights",
    ]

    # Figure jobs mark requested-but-ineligible optional module charts as not_applicable with reasons
    _jobs, prepared_figs = build_figure_jobs(volatile_profile, volatile_dataset)
    na_figs = {f.figure_id: f for f in prepared_figs if f.status == "not_applicable"}
    assert {"exchange_rate_trend", "fuel_prices", "livestock_animal_products", "labour_market"}.issubset(
        na_figs.keys()
    )
    assert all(fig.reason for fig in na_figs.values())

    # French localization check on basket_definitions_table
    fr_dataset = volatile_dataset.model_copy(
        update={"scope": volatile_dataset.scope.model_copy(update={"language": "fr", "locale": "fr_FR"})}
    )
    fr_profile = build_market_bulletin_analysis(fr_dataset)
    fr_table = build_basket_definitions_table(fr_profile)
    assert fr_table.headers["basket"] == "Panier / rôle"
    assert fr_table.headers["scope"] == "Portée"


def test_optional_modules_strictly_exclude_foreign_currency_rows(
    tmp_path: Path,
) -> None:
    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path,
        country_iso3="SDN",
        country_name="Sudan",
        currency_code="SDG",
        currency_name="Sudanese Pound",
        include_modules=True,
        include_five_year_history=False,
    )
    # Rewrite all Fuel (diesel) (201) rows to foreign currency:
    # half with explicit currency_code='USD', half with blank currency_code and currency_name='US Dollar'.
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE cached_price_monthly
                SET currency_id = 99,
                    currency_code = CASE WHEN market_id = 1 THEN NULL ELSE 'USD' END,
                    currency_name = 'US Dollar',
                    price = 1.45
                WHERE commodity_id = 201
                """
            )
        )

    runtime = _compose_mb_runtime(tmp_path, engine=engine, repo=repo)
    mb_service.save_country_basket(
        runtime,
        "Sudan",
        "primary",
        {
            "basket_name": "MEB",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 90.0},
                {"commodity_id": 102, "weight_quantity": 15.0},
            ],
        },
    )

    # Case A: fuel_energy requested alone -> USD rows must NOT survive or be mislabeled as SDG/Litre
    preview_fuel_only = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            enabled_modules=("fuel_energy",),
        ),
        current_month=CURRENT_MONTH,
    )
    assert "fuel_energy" not in preview_fuel_only.eligible_modules
    fuel_eval_only = next(
        ev for ev in preview_fuel_only.module_evaluations if ev.module_id == "fuel_energy"
    )
    assert fuel_eval_only.status == "not_applicable"
    assert fuel_eval_only.limitation

    bundle_only = mb_service.prepare_deterministic_artifacts(
        runtime, preview_fuel_only.validation_id
    )
    assert bundle_only.profile.modules["fuel_energy"].status == "not_applicable"
    assert bundle_only.profile.modules["fuel_energy"].payload == {}

    # Case B: fuel_energy (USD-only) requested alongside labour_market (SDG) -> zero scope-vs-profile drift
    preview_mixed = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            enabled_modules=("fuel_energy", "labour_market"),
        ),
        current_month=CURRENT_MONTH,
    )
    assert preview_mixed.eligible_modules == ("labour_market",)
    fuel_eval_mixed = next(
        ev for ev in preview_mixed.module_evaluations if ev.module_id == "fuel_energy"
    )
    assert fuel_eval_mixed.status == "not_applicable"

    bundle_mixed = mb_service.prepare_deterministic_artifacts(
        runtime, preview_mixed.validation_id
    )
    assert bundle_mixed.profile.modules["fuel_energy"].status == "not_applicable"
    assert bundle_mixed.profile.modules["labour_market"].status == "eligible"

    csv_item = next(
        item
        for item in bundle_mixed.raw_table_downloads
        if item.name == "market_bulletin_price_data.csv"
    )
    csv_text = runtime.artifacts.read_verified(csv_item.artifact).decode("utf-8-sig")
    csv_rows = list(csv.DictReader(io.StringIO(csv_text)))
    csv_commodity_ids = {int(r["commodity_id"]) for r in csv_rows}
    assert 201 not in csv_commodity_ids  # both USD and blank-code 'US Dollar' fuel rows excluded
    assert 204 in csv_commodity_ids  # SDG labour rows retained
    assert {r["currency_code"] for r in csv_rows} == {"SDG"}


def test_fx_fallback_post_report_end_rows_rejected_with_rounded_pivot_parity(
    tmp_path: Path,
) -> None:
    engine, repo, _ = _seed_sqlite_price_cache(
        tmp_path,
        country_iso3="SDN",
        country_name="Sudan",
        currency_code="SDG",
        currency_name="Sudanese Pound",
        include_modules=False,
        include_five_year_history=False,
    )
    # Introduce fractional prices across markets so national pivot .round(2) parity is exercised
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE cached_price_monthly
                SET price = price + 0.337
                WHERE market_id = 1
                """
            )
        )

    class _FutureOnlyFxFallback:
        def fetch_historical_fx(
            self,
            currency_code: str,
            start_date: date | str,
            end_date: date | str,
            *,
            budget_deadline: float | None = None,
        ) -> dict[str, Any]:
            # Only post-report_end (after 2026-03-31) rows returned
            return {
                "available": True,
                "configured": True,
                "symbol": f"USD{currency_code}:CUR",
                "source": "TradingEconomics fallback",
                "rows": [
                    {"date": "2026-04-02", "close": 2150.0},
                    {"date": "2026-04-10", "close": 2180.0},
                ],
                "error": None,
                "timed_out": False,
            }

    runtime = _compose_mb_runtime(
        tmp_path,
        engine=engine,
        repo=repo,
        databridges=_FakeDataBridgesClient(fx_rows=[]),
        fx_fallback=_FutureOnlyFxFallback(),
    )
    mb_service.save_country_basket(
        runtime,
        "Sudan",
        "primary",
        {
            "basket_name": "MEB",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 90.0},
                {"commodity_id": 102, "weight_quantity": 15.0},
            ],
        },
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            enabled_modules=("exchange_rate",),
        ),
        current_month=CURRENT_MONTH,
    )
    assert "exchange_rate" not in preview.eligible_modules
    fx_eval = next(
        ev for ev in preview.module_evaluations if ev.module_id == "exchange_rate"
    )
    assert fx_eval.status == "not_applicable"
    assert fx_eval.reason_code == "no_usable_fx_series"

    _, frozen_dataset = mb_service.load_frozen_market_dataset(
        runtime, preview.validation_id
    )
    profile = build_market_bulletin_analysis(frozen_dataset)
    assert profile.modules["exchange_rate"].status == "not_applicable"
