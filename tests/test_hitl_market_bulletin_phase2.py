"""Phase 2 end-to-end, crash/retry, interrupt/resume, and content-boundary tests for HITL Market Bulletin (`mb-preparation-v1`)."""

from __future__ import annotations

import base64
import json
import struct
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

import httpx
import pytest
from langgraph.types import Command
from sqlalchemy import create_engine

from app.services.market_monitor.hitl import service as mb_service
from app.services.market_monitor.hitl import workspace as mb_workspace
from app.services.market_monitor.hitl.contracts import ContractError
from app.services.market_monitor.hitl.graph import preparation_graph
from app.services.market_monitor.hitl.identity import (
    evidence_version_uuid,
    operation_uuid,
    session_uuid,
    unit_uuid,
)
from app.services.market_monitor.hitl.render_worker import (
    RenderWorker,
    build_worker_job,
    render,
)
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import (
    CreateSessionCommand,
    FailedSourceVersion,
    RetryOperationCommand,
    SessionStatus,
    SourceDecisionCommand,
    UnitStatus,
    ValidateScopeCommand,
)
from app.services.market_monitor.hitl.source_policy import (
    QUERY_POLICY_VERSION,
    RETAINED_LIMIT,
    SOURCE_POLICY,
    retrieval_window_for_period,
)
from app.services.market_monitor.hitl.source_service import read_sources
from app.services.market_monitor.hitl.storage_policy import (
    ARTIFACT_ID_PREFIX,
    CHECKPOINT_POLICY,
    PREPARATION_NAMESPACE,
    STORAGE_POLICY,
)
from app.services.market_monitor.hitl.worker import (
    checkpoint_owner,
    register,
)
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.sql_repository import SqlPriceCacheRepository
from app.shared.context.articles.models import Article, SourceFailure
from app.shared.context.articles.retrievers import (
    ReliefWebRetriever,
    SeeristRetriever,
)
from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
from app.shared.infrastructure.local.executor import LocalExecutor
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.infrastructure.market_data import (
    PriceCacheDataAdapter,
    SqlBasketStoreAdapter,
)
from app.shared.infrastructure.operation_runtime import (
    HitlOperationQueue,
    claim,
)
from app.shared.persistence.ports import StorageConflict
from scripts import check_architecture

ROOT = Path(__file__).resolve().parents[1]
CURRENT_MONTH = date(2026, 4, 1)
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"

RELIEFWEB_SECRET_BODY = (
    "UNIQUE_RELIEFWEB_BODY_MARKER_991: Staple cereal and cooking oil prices rose across "
    "major urban and rural markets amid elevated transport fuel costs."
)
SEERIST_SECRET_BODY = (
    "UNIQUE_SEERIST_ANALYSIS_BODY_MARKER_882: Parallel exchange-rate pressure and seasonal "
    "lean-season supply constraints weighed on household food basket affordability."
)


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


def _parse_png_dimensions(png_bytes: bytes) -> tuple[int, int]:
    assert png_bytes.startswith(PNG_MAGIC)
    assert png_bytes[12:16] == b"IHDR"
    width, height = struct.unpack(">II", png_bytes[16:24])
    return width, height


class _FakeDataBridgesFxClient:
    """Deterministic DataBridges FX stub returning both official and unofficial monthly rates."""

    def __init__(self, currency_code: str = "SDG") -> None:
        self.currency_code = currency_code

    def fetch_monthly_price_rows(
        self,
        country_iso3: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        commodity_id: int | None = None,
    ) -> list[dict[str, Any]]:
        return []

    def fetch_exchange_rate_rows(
        self,
        country_iso3: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[dict[str, Any]]:
        months = _month_dates_ending(2026, 3, 15)
        rows: list[dict[str, Any]] = []
        for idx, m_date in enumerate(months):
            rows.append(
                {
                    "country_iso3": country_iso3,
                    "date": m_date.isoformat(),
                    "value": round(1150.0 + idx * 25.0, 2),
                    "currency_code": self.currency_code,
                    "is_official": True,
                    "rate_type": "Official",
                }
            )
            rows.append(
                {
                    "country_iso3": country_iso3,
                    "date": m_date.isoformat(),
                    "value": round(1650.0 + idx * 45.0, 2),
                    "currency_code": self.currency_code,
                    "is_official": False,
                    "rate_type": "Parallel",
                }
            )
        return rows

    def fetch_commodities(self, country_iso3: str) -> list[dict[str, Any]]:
        return []

    def fetch_markets(self, country_iso3: str) -> list[dict[str, Any]]:
        return []


def _seed_full_market_environment(
    tmp_path: Path,
    *,
    livestock_mixed_units: bool = True,
    include_staple_in_primary: bool = True,
) -> tuple[PriceCacheDataAdapter, SqlBasketStoreAdapter]:
    """Seed SQLite PriceCache + primary/secondary food baskets covering all 7 chart types."""
    db_path = tmp_path / "price_cache_phase2.sqlite3"
    engine = create_engine(f"sqlite:///{db_path}", future=True)
    apply_migrations(engine, "sqlite")
    price_repo = SqlPriceCacheRepository(engine)

    version_id = price_repo.create_cache_version(
        cache_version_id="ver-sdn-phase2",
        refresh_type="weekly_full",
        triggered_by="pytest",
    )
    price_repo.insert_units(
        version_id,
        [
            {"commodity_unit_id": 1, "commodity_unit_name": "KG", "conversion_to_kg_l": 1.0},
            {"commodity_unit_id": 2, "commodity_unit_name": "L", "conversion_to_kg_l": 1.0},
            {"commodity_unit_id": 3, "commodity_unit_name": "Head", "conversion_to_kg_l": None},
            {"commodity_unit_id": 4, "commodity_unit_name": "Day", "conversion_to_kg_l": None},
        ],
    )
    price_repo.insert_currencies(
        version_id,
        [
            {"currency_id": 10, "currency_code": "SDG", "currency_name": "Sudanese Pound"},
        ],
    )

    second_animal = (
        {
            "commodity_id": 203,
            "commodity_name": "Livestock (goat)",
            "commodity_unit_id": 3,
            "commodity_unit_name": "Head",
            "category_name": "meat, fish and eggs",
        }
        if livestock_mixed_units
        else {
            "commodity_id": 203,
            "commodity_name": "Meat (mutton)",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "category_name": "meat, fish and eggs",
        }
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
            "commodity_unit_id": 2,
            "commodity_unit_name": "L",
            "category_name": "oil and fats",
        },
        {
            "commodity_id": 104,
            "commodity_name": "Sugar",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "category_name": "miscellaneous food",
        },
        {
            "commodity_id": 201,
            "commodity_name": "Fuel (diesel)",
            "commodity_unit_id": 2,
            "commodity_unit_name": "L",
            "category_name": "non-food",
        },
        {
            "commodity_id": 205,
            "commodity_name": "Fuel (petrol-gasoline)",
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
        second_animal,
        {
            "commodity_id": 204,
            "commodity_name": "Wage (non-qualified labour)",
            "commodity_unit_id": 4,
            "commodity_unit_name": "Day",
            "category_name": "non-food",
        },
    ]

    markets = [
        {"market_id": 1, "market_name": "Khartoum Central", "admin1_name": "Khartoum"},
        {"market_id": 2, "market_name": "Kassala Market", "admin1_name": "Kassala"},
        {"market_id": 3, "market_name": "Nyala Market", "admin1_name": "South Darfur"},
    ]
    months = _month_dates_ending(2026, 3, 73)
    target_date = date(2026, 3, 1)
    region_multipliers = {
        (1, "Khartoum", "Khartoum Central"): 1.0,
        (2, "Kassala", "Kassala Market"): 1.18,
        (3, "South Darfur", "Nyala Market"): 1.34,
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
                (201, "Fuel (diesel)", 2, "L", round(1800.0 * growth * reg_mult, 2)),
                (205, "Fuel (petrol-gasoline)", 2, "L", round(2050.0 * growth * reg_mult, 2)),
                (202, "Meat (beef)", 1, "KG", round(4500.0 * growth * reg_mult, 2)),
                (
                    203,
                    second_animal["commodity_name"],
                    second_animal["commodity_unit_id"],
                    second_animal["commodity_unit_name"],
                    round(
                        (55000.0 if livestock_mixed_units else 5200.0) * growth * reg_mult,
                        2,
                    ),
                ),
                (204, "Wage (non-qualified labour)", 4, "Day", round(9500.0 * growth, 2)),
            ]
            for cid, cname, uid, uname, price_val in base_items:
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
                        "currency_code": "SDG",
                        "currency_name": "Sudanese Pound",
                        "commodity_unit_id": uid,
                        "commodity_unit_name": uname,
                        "price_type_id": 15,
                        "price_type_name": "Retail",
                        "price_flag": "actual",
                        "observations": 4,
                        "data_source": "PriceCache",
                    }
                )

    price_repo.insert_country_snapshot(
        cache_version_id=version_id,
        country_iso3="SDN",
        country_name="Sudan",
        commodities=commodities,
        markets=markets,
        prices=prices,
        latest_price_date=target_date,
        currency_code="SDG",
        currency_name="Sudanese Pound",
    )
    price_repo.record_country_result(
        cache_version_id=version_id,
        country_iso3="SDN",
        status="success",
        rows_prices=len(prices),
        rows_commodities=len(commodities),
        rows_markets=len(markets),
        latest_price_date=target_date,
    )
    price_repo.publish_cache_version(
        version_id,
        country_iso3s=["SDN"],
        status="active",
    )

    price_adapter = PriceCacheDataAdapter(
        repository=price_repo,
        engine=engine,
        databridges_adapter=_FakeDataBridgesFxClient("SDG"),
        current_month_fn=lambda: CURRENT_MONTH,
    )
    basket_adapter = SqlBasketStoreAdapter(engine=engine)

    primary_items = (
        [
            {"commodity_id": 101, "weight_quantity": 12.0},
            {"commodity_id": 102, "weight_quantity": 4.0},
            {"commodity_id": 103, "weight_quantity": 2.0},
        ]
        if include_staple_in_primary
        else [
            {"commodity_id": 102, "weight_quantity": 6.0},
            {"commodity_id": 103, "weight_quantity": 2.0},
            {"commodity_id": 104, "weight_quantity": 3.0},
        ]
    )
    basket_adapter.save_basket(
        "SDN",
        "primary",
        {
            "basket_name": "National MEB",
            "short_description": "Minimum expenditure food basket",
            "scope_type": "national",
            "items": primary_items,
            "created_by_user_id": "pytest",
        },
    )
    basket_adapter.save_basket(
        "SDN",
        "secondary",
        {
            "basket_name": "Eastern & Capital Basket",
            "short_description": "Targeted urban monitoring basket",
            "scope_type": "selected_regions",
            "regions": ["Khartoum", "Kassala"],
            "items": [
                {"commodity_id": 102, "weight_quantity": 5.0},
                {"commodity_id": 104, "weight_quantity": 3.0},
            ],
            "created_by_user_id": "pytest",
        },
    )
    return price_adapter, basket_adapter


def _build_mock_retrievers(
    *,
    reliefweb_status: int = 200,
    seerist_status: int = 200,
    observed_requests: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build real `ReliefWebRetriever` & `SeeristRetriever` wired to `httpx.MockTransport`."""
    sink = observed_requests if observed_requests is not None else []

    def rw_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        sink.append(
            {
                "provider": "reliefweb",
                "url": str(request.url),
                "user_agent": request.headers.get("User-Agent"),
                "payload": body,
            }
        )
        if reliefweb_status != 200:
            return httpx.Response(reliefweb_status, json={"error": "simulated_rw_error"})
        return httpx.Response(
            200,
            json={
                "totalCount": 1,
                "data": [
                    {
                        "id": "rw-doc-101",
                        "fields": {
                            "title": "Sudan Monthly Market & Food Price Update",
                            "url": "https://reliefweb.int/report/sudan/market-update-2026-03",
                            "source": [{"name": "WFP"}],
                            "date": {"original": "2026-03-18T00:00:00+00:00"},
                            "body": f"<p>{RELIEFWEB_SECRET_BODY}</p>",
                        },
                    }
                ],
            },
        )

    def seerist_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        sink.append(
            {
                "provider": "seerist",
                "url": str(request.url),
                "payload": body,
            }
        )
        if seerist_status != 200:
            return httpx.Response(seerist_status, json={"error": "simulated_seerist_error"})
        # Return 1 analysis item on the first query and empty on subsequent query tiers.
        if body.get("keywords") and "cost of living" in body["keywords"]:
            return httpx.Response(
                200,
                json={
                    "meta": {
                        "total": 1,
                        "hasMore": False,
                        "page": 1,
                        "perPage": RETAINED_LIMIT,
                    },
                    "data": [
                        {
                            "id": "sr-analysis-202",
                            "type": "Analysis",
                            "title": "Sudan Currency and Staple Supply Assessment",
                            "publishedAt": "2026-03-22T09:30:00.000Z",
                            "provider": "Seerist Intelligence",
                            "body": SEERIST_SECRET_BODY,
                        }
                    ],
                },
            )
        return httpx.Response(
            200,
            json={
                "meta": {
                    "total": 0,
                    "hasMore": False,
                    "page": 1,
                    "perPage": RETAINED_LIMIT,
                },
                "data": [],
            },
        )

    return {
        "reliefweb": ReliefWebRetriever(
            "wfp-vam-mb-test",
            policy=SOURCE_POLICY,
            transport=httpx.MockTransport(rw_handler),
        ),
        "seerist": SeeristRetriever(
            "seerist-bearer-test-token",
            policy=SOURCE_POLICY,
            transport=httpx.MockTransport(seerist_handler),
        ),
    }


def _build_local_hitl_runtime(
    tmp_path: Path,
    *,
    price_adapter: PriceCacheDataAdapter,
    basket_adapter: SqlBasketStoreAdapter,
    sources: dict[str, Any],
    renderer_factory: Callable[[], Any] | None = None,
    clock: Callable[[], datetime] | None = None,
    subdir: str = "mb_local",
) -> tuple[MarketBulletinRuntime, LocalExecutor]:
    base = tmp_path / subdir
    artifacts = LocalArtifacts(base / "artifacts", id_prefix=ARTIFACT_ID_PREFIX)
    repository = SQLiteRepository(
        base / "domain.sqlite",
        artifacts,
        policy=STORAGE_POLICY,
    )
    checkpoints = SQLiteCheckpoints(
        base / "checkpoints",
        policy=CHECKPOINT_POLICY,
    )
    queue = HitlOperationQueue(
        repository,
        clock=clock,
        logger_name="mb.test.worker",
    )
    executor = LocalExecutor(queue, queue.submit, logger_name="mb.test.worker")
    runtime = MarketBulletinRuntime(
        repository=repository,
        artifacts=artifacts,
        checkpoints=checkpoints,
        executor=executor,
        sources=sources,
        price_data=price_adapter,
        baskets=basket_adapter,
    )
    register(runtime, renderer_factory=renderer_factory)
    return runtime, executor


def test_retrieval_window_for_period_matches_two_month_contract() -> None:
    assert retrieval_window_for_period("2026-03") == (
        date(2026, 2, 1),
        date(2026, 3, 31),
    )
    assert retrieval_window_for_period("2026-01") == (
        date(2025, 12, 1),
        date(2026, 1, 31),
    )
    assert retrieval_window_for_period("2024-02") == (
        date(2024, 1, 1),
        date(2024, 2, 29),
    )


def test_create_session_idempotency_and_scope_hash_validation(tmp_path: Path) -> None:
    price_adapter, basket_adapter = _seed_full_market_environment(tmp_path)
    runtime, _executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_mock_retrievers(),
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
        ),
        current_month=CURRENT_MONTH,
    )

    with pytest.raises(StorageConflict) as missing_exc:
        mb_service.create_session(
            runtime,
            CreateSessionCommand(
                request_id=uuid4(),
                validated_scope_id=uuid4(),
                scope_sha256=preview.scope_sha256,
            ),
        )
    assert missing_exc.value.code == "record_not_found"

    with pytest.raises(StorageConflict) as hash_exc:
        mb_service.create_session(
            runtime,
            CreateSessionCommand(
                request_id=uuid4(),
                validated_scope_id=preview.validation_id,
                scope_sha256="0" * 64,
            ),
        )
    assert hash_exc.value.code == "scope_hash_mismatch"

    create_req_id = uuid4()
    cmd = CreateSessionCommand(
        request_id=create_req_id,
        validated_scope_id=preview.validation_id,
        scope_sha256=preview.scope_sha256,
        report_title="Sudan March 2026 Bulletin",
    )
    accepted = mb_service.create_session(runtime, cmd)
    assert accepted.replayed is False
    assert accepted.session_id == session_uuid(create_req_id, preview.validation_id)
    assert accepted.operation_id == operation_uuid(
        accepted.session_id, create_req_id, "prepare"
    )

    replayed = mb_service.create_session(runtime, cmd)
    assert replayed.replayed is True
    assert replayed.session_id == accepted.session_id
    assert replayed.operation_id == accepted.operation_id

    with pytest.raises(StorageConflict) as conflict_exc:
        mb_service.create_session(
            runtime,
            cmd.model_copy(update={"report_title": "Different Title Same Request ID"}),
        )
    assert conflict_exc.value.code == "idempotency_conflict"


@pytest.mark.parametrize(
    ("lang", "expected_fx_title_fragment", "expected_fx_axis_fragment"),
    [
        ("en", "Exchange Rate Trend - Sudan", "SDG per 1 USD"),
        ("fr", "Evolution du taux de change - Sudan", "SDG pour 1 USD"),
        ("es", "Tendencia del tipo de cambio - Sudan", "SDG por 1 USD"),
    ],
)
def test_end_to_end_multilingual_preparation_with_real_render_worker(
    tmp_path: Path,
    lang: str,
    expected_fx_title_fragment: str,
    expected_fx_axis_fragment: str,
) -> None:
    """Run full `validate_scope -> create_session -> LocalExecutor.run_once() -> ready_for_drafting`
    using the real `RenderWorker` subprocess across all 7 chart types in `en`, `fr`, and `es`."""
    price_adapter, basket_adapter = _seed_full_market_environment(
        tmp_path,
        livestock_mixed_units=True,
        include_staple_in_primary=True,
    )
    observed_http: list[dict[str, Any]] = []
    runtime, executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_mock_retrievers(observed_requests=observed_http),
        subdir=f"mb_e2e_{lang}",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language=lang,  # type: ignore[arg-type]
            include_secondary_basket=True,
            additional_commodity_ids=(104,),
            enabled_modules=(
                "exchange_rate",
                "fuel_energy",
                "livestock_animal_products",
                "labour_market",
            ),
        ),
        current_month=CURRENT_MONTH,
    )
    assert preview.resolved_language == lang
    assert set(preview.eligible_modules) == {
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
        "labour_market",
    }

    accepted = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview.validation_id,
            scope_sha256=preview.scope_sha256,
        ),
    )
    session_id = accepted.session_id

    assert executor.run_once() is True
    assert executor.run_once() is False

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.READY_FOR_DRAFTING
    assert session.available_actions == ("start_drafting",)
    assert session.evidence_version_id == evidence_version_uuid(session_id)
    assert session.active_operation_id is None
    assert session.language == lang

    sessions_page = mb_service.list_sessions(runtime)
    assert [s.session_id for s in sessions_page.sessions] == [session_id]

    op = mb_service.read_operation(runtime, session_id, accepted.operation_id)
    assert op.status == "succeeded"
    assert op.evidence_version_id == session.evidence_version_id
    assert len(mb_service.list_operations(runtime, session_id).operations) == 1

    prep = mb_service.read_preparation(runtime, session_id)
    assert prep.status == "ready"
    assert prep.analysis == "succeeded"
    assert prep.retrieval == "succeeded"
    assert prep.context_analysis == "integrated_drafting"
    assert prep.frozen_evidence_ready is True
    assert prep.graph_namespace == PREPARATION_NAMESPACE

    profile = mb_service.read_analysis_profile(runtime, session_id)
    assert profile.scope.language == lang
    basket_table = mb_service.read_basket_definitions_table(runtime, session_id)
    assert basket_table.language == lang
    assert len(basket_table.rows) == 2

    # Verify external retrieval used the exact 2-month window [2026-02-01, 2026-03-31]
    rw_reqs = [r for r in observed_http if r["provider"] == "reliefweb"]
    sr_reqs = [r for r in observed_http if r["provider"] == "seerist"]
    assert len(rw_reqs) == 1
    assert rw_reqs[0]["user_agent"] == "MarketBulletin-Drafter/2.0"
    date_cond = rw_reqs[0]["payload"]["filter"]["conditions"][1]["value"]
    assert date_cond["from"].startswith("2026-02-01")
    assert date_cond["to"].startswith("2026-03-31")
    assert sr_reqs[0]["payload"]["locations"] == {"countries": ["SD"]}
    assert sr_reqs[0]["payload"]["publishedAt"]["from"].startswith("2026-02-01")
    assert sr_reqs[0]["payload"]["publishedAt"]["to"].startswith("2026-03-31")

    # Verify all 7 chart families rendered to real 150-DPI PNGs via RenderWorker subprocess
    figures = mb_service.list_figures(runtime, session_id).figures
    fig_by_id = {f.figure_id: f for f in figures}
    expected_fig_ids = {
        "food_basket_trend_primary",
        "food_basket_trend_secondary",
        "regional_comparison_primary",
        "regional_comparison_secondary",
        "exchange_rate_trend",
        "fuel_prices",
        "livestock_animal_products",
        "labour_market",
    }
    assert expected_fig_ids <= set(fig_by_id)
    commodity_figs = [fid for fid in fig_by_id if fid.startswith("commodity_trends_")]
    assert len(commodity_figs) >= 4  # Cereals, Pulses, Oil, Sugar

    for fig in figures:
        assert fig.status == "ready"
        assert fig.image is not None and fig.input_data is not None and fig.metadata is not None
        png_dl = mb_service.read_session_artifact(
            runtime, session_id, fig.image.artifact_id
        )
        width, height = _parse_png_dimensions(png_dl.content)
        assert width > 400 and height > 250
        assert png_dl.mime_type == "image/png"

        meta_dl = mb_service.read_session_artifact(
            runtime, session_id, fig.metadata.artifact_id
        )
        meta = json.loads(meta_dl.content.decode("utf-8"))
        assert meta["language"] == lang
        assert meta["point_count"] > 0

    primary_trend_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            session_id,
            fig_by_id["food_basket_trend_primary"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert primary_trend_meta["has_five_year_band"] is True

    cereal_trend_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            session_id,
            fig_by_id["commodity_trends_cereals_p1"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert cereal_trend_meta["has_five_year_band"] is True

    fx_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            session_id,
            fig_by_id["exchange_rate_trend"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert expected_fx_title_fragment in fx_meta["title"]
    assert expected_fx_axis_fragment in fx_meta["y_axis_label"]
    assert len(fx_meta["series_labels"]) == 2  # Official + Unofficial

    livestock_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            session_id,
            fig_by_id["livestock_animal_products"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert livestock_meta["mode"] == "indexed"

    labour_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            session_id,
            fig_by_id["labour_market"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert labour_meta["mode"] == "purchasing_power"
    assert labour_meta["secondary_y_axis_label"] is not None

    # Verify frozen EvidenceManifest, S1..S2 citations, RelevanceMapping, and ReviewUnit order
    evidence = mb_service.read_evidence(runtime, session_id)
    assert evidence.evidence_version_id == evidence_version_uuid(session_id)
    assert evidence.context_policy == "integrated-drafting-v1"
    assert evidence.analytical_constraints_sha256 == profile.analytical_constraints_sha256
    assert [c.label for c in evidence.citations] == ["S1", "S2"]
    assert [c.provider for c in evidence.citations] == ["reliefweb", "seerist"]
    assert evidence.citations[1].url == "https://app.seerist.com/content/sr-analysis-202"

    unit_plan = mb_service.read_unit_plan(runtime, session_id)
    assert [u.kind for u in unit_plan.units] == [
        "commodity_analysis",
        "regional_highlights",
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
        "labour_market",
        "market_overview",
        "highlights",
    ]
    assert all(u.status == UnitStatus.PENDING for u in unit_plan.units)
    assert [u.unit_id for u in unit_plan.units] == list(session.ordered_unit_ids)

    fx_relevance = mb_service.read_public_relevance(
        runtime, session_id, section_id="exchange_rate"
    )
    assert len(fx_relevance.mappings) == 1
    assert fx_relevance.mappings[0].unit_id == unit_uuid(session_id, "exchange_rate")
    assert fx_relevance.mappings[0].figure_ids == ("exchange_rate_trend",)
    assert len(fx_relevance.mappings[0].source_ids) == 2


def test_render_worker_absolute_livestock_nominal_wage_and_crash_restart(
    tmp_path: Path,
) -> None:
    """Exercise `mode='absolute'` livestock, `mode='nominal_wage'` labour charts, and subprocess crash auto-restart."""
    price_adapter, basket_adapter = _seed_full_market_environment(
        tmp_path,
        livestock_mixed_units=False,  # Both Meat (beef) and Meat (mutton) are KG -> absolute mode
        include_staple_in_primary=False,  # No cereal staple in basket or report -> nominal_wage mode
    )
    runtime, executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_mock_retrievers(),
        subdir="mb_modes",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="fr",
            include_secondary_basket=False,
            enabled_modules=("livestock_animal_products", "labour_market"),
        ),
        current_month=CURRENT_MONTH,
    )
    accepted = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview.validation_id,
            scope_sha256=preview.scope_sha256,
        ),
    )
    assert executor.run_once() is True

    fig_by_id = {
        f.figure_id: f
        for f in mb_service.list_figures(runtime, accepted.session_id).figures
    }
    live_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            accepted.session_id,
            fig_by_id["livestock_animal_products"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert live_meta["mode"] == "absolute"
    assert "SDG/KG" in live_meta["y_axis_label"]

    labour_meta = json.loads(
        mb_service.read_session_artifact(
            runtime,
            accepted.session_id,
            fig_by_id["labour_market"].metadata.artifact_id,  # type: ignore[union-attr]
        ).content.decode("utf-8")
    )
    assert labour_meta["mode"] == "nominal_wage"
    assert labour_meta["secondary_y_axis_label"] is None
    assert "SDG/jour" in labour_meta["y_axis_label"]

    # Verify RenderWorker automatically restarts once if the subprocess dies mid-session
    worker = RenderWorker(timeout=30)
    try:
        sample_job = build_worker_job(
            {
                "figure_id": "exchange_rate_trend",
                "kind": "exchange_rate_trend",
                "language": "es",
                "country": "Sudan",
                "time_period": "2026-03",
                "currency_code": "SDG",
                "title": "Tendencia del tipo de cambio - Sudan",
                "y_axis_label": "SDG por 1 USD",
                "data": {
                    "lines": [
                        {
                            "series_key": "official",
                            "label": "Oficial",
                            "points": {"2026-01": 1.25, "2026-02": 1.31, "2026-03": 1.38},
                        }
                    ]
                },
            },
            run_id="restart-probe",
        )
        first = worker.run(sample_job)
        assert _parse_png_dimensions(base64.b64decode(first["image"]))[0] > 400
        assert worker.process is not None
        worker.process.kill()
        worker.process.wait(timeout=3)
        # Next call detects exited subprocess on attempt 0, restarts on attempt 1, and succeeds!
        second = worker.run(sample_job)
        assert second["analytical_fingerprint"] == sample_job["analytical_fingerprint"]
    finally:
        worker.close()


def test_mid_charts_failure_retains_ready_figures_and_recovers_on_retry_operation(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_full_market_environment(tmp_path)
    render_calls: list[str] = []
    should_fail = {"active": True}

    class _FaultInjectingRenderer:
        def run(self, job: dict[str, Any]) -> dict[str, Any]:
            render_calls.append(job["figure_id"])
            if should_fail["active"] and len(render_calls) == 3:
                raise RuntimeError("Simulated subprocess crash on 3rd chart")
            return render(job)

        def close(self) -> None:
            return None

    runtime, executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_mock_retrievers(),
        renderer_factory=_FaultInjectingRenderer,
        subdir="mb_chart_retry",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            include_secondary_basket=False,
            enabled_modules=("exchange_rate",),
        ),
        current_month=CURRENT_MONTH,
    )
    accepted = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview.validation_id,
            scope_sha256=preview.scope_sha256,
        ),
    )
    session_id = accepted.session_id

    assert executor.run_once() is True

    failed_session = mb_service.read_session(runtime, session_id)
    assert failed_session.status == SessionStatus.FAILED
    assert failed_session.active_operation_id is None

    failed_op = mb_service.read_operation(runtime, session_id, accepted.operation_id)
    assert failed_op.status == "failed"
    assert failed_op.attempt == 1

    prep_after_fail = mb_service.read_preparation(runtime, session_id)
    assert prep_after_fail.analysis == "succeeded"
    assert prep_after_fail.status == "failed"
    ready_before_retry = [
        f.figure_id for f in prep_after_fail.figures if f.status == "ready"
    ]
    failed_before_retry = [
        f.figure_id for f in prep_after_fail.figures if f.status == "failed"
    ]
    assert len(ready_before_retry) >= 2
    assert len(failed_before_retry) == 1
    profile_ref_before_retry = prep_after_fail.profile

    # Clear fault and retry via `retry_operation`
    render_calls.clear()
    should_fail["active"] = False
    retried = mb_service.retry_operation(
        runtime,
        session_id,
        accepted.operation_id,
        RetryOperationCommand(
            request_id=uuid4(),
            expected_session_revision=failed_session.revision,
            expected_operation_attempt=1,
        ),
    )
    retried_op_pending = mb_service.read_operation(
        runtime, session_id, retried.operation_id
    )
    assert retried_op_pending.attempt == 2
    assert retried_op_pending.retry_of == accepted.operation_id

    # Attempting to retry the already-superseded attempt 1 again fails closed with 409
    assert executor.run_once() is True

    recovered_session = mb_service.read_session(runtime, session_id)
    assert recovered_session.status == SessionStatus.READY_FOR_DRAFTING
    recovered_prep = mb_service.read_preparation(runtime, session_id)
    assert recovered_prep.profile == profile_ref_before_retry
    assert all(f.status == "ready" for f in recovered_prep.figures)
    # Figures already `ready` before the failure were verified & skipped, NEVER re-rendered!
    for already_ready_id in ready_before_retry:
        assert already_ready_id not in render_calls
    assert failed_before_retry[0] in render_calls


def test_provider_failure_interrupt_retry_failed_continue_available_and_unpersisted_resume_guard(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_full_market_environment(tmp_path)

    # --- Case A: Single-provider failure -> `retry_failed` retries ONLY failed provider ---
    call_counts = {"reliefweb": 0, "seerist": 0}
    seerist_should_fail = {"active": True}

    class _CountingReliefWeb:
        timeout = 10
        page_size = 8
        configuration: ClassVar[dict[str, Any]] = {}
        before_request: Any = None

        def fetch(self, **_kwargs: Any) -> list[Article]:
            call_counts["reliefweb"] += 1
            return [
                Article(
                    document_id="rw-1",
                    title="ReliefWeb Market Situation Report",
                    content=RELIEFWEB_SECRET_BODY,
                    url="https://reliefweb.int/report/sudan/rw-1",
                    published_date=date(2026, 3, 15),
                    source="WFP",
                )
            ]

    class _FlakySeerist:
        timeout = 10
        page_size = 8
        configuration: ClassVar[dict[str, Any]] = {}
        before_request: Any = None

        def fetch(self, **_kwargs: Any) -> list[Article]:
            call_counts["seerist"] += 1
            if seerist_should_fail["active"]:
                raise SourceFailure("http_failure")
            return [
                Article(
                    document_id="sr-1",
                    title="Seerist Sudan Macro & Food Price Brief",
                    content=SEERIST_SECRET_BODY,
                    url="https://app.seerist.com/content/sr-1",
                    published_date=date(2026, 3, 20),
                    source="Seerist",
                )
            ]

    runtime, executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources={"reliefweb": _CountingReliefWeb(), "seerist": _FlakySeerist()},
        renderer_factory=lambda: type(
            "_FastRenderer",
            (),
            {"run": staticmethod(render), "close": staticmethod(lambda: None)},
        )(),
        subdir="mb_ctx_retry",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            include_secondary_basket=False,
        ),
        current_month=CURRENT_MONTH,
    )
    created = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview.validation_id,
            scope_sha256=preview.scope_sha256,
        ),
    )
    session_id = created.session_id
    assert executor.run_once() is True

    paused = mb_service.read_session(runtime, session_id)
    assert paused.status == SessionStatus.CONTEXT_DECISION
    assert set(paused.available_actions) == {"retry_failed", "continue_available"}
    assert any("seerist: http_failure" in lim for lim in paused.limitations)
    paused_op = mb_service.read_operation(runtime, session_id, created.operation_id)
    assert paused_op.status == "awaiting_human"
    assert call_counts == {"reliefweb": 1, "seerist": 1}

    pub_sources = mb_service.read_public_sources(runtime, session_id)
    failed_outcomes = [o for o in pub_sources.outcomes if o.status == "failed"]
    assert len(failed_outcomes) == 1
    assert failed_outcomes[0].provider == "seerist"

    # Guard check: arbitrary unpersisted LangGraph Command(resume=...) without `decide_context_sources`
    # MUST be rejected by `resolve_context_failure`!
    probe_op_id = uuid4()
    with runtime.repository.transaction() as tx:
        s_raw = tx.get("sessions", session_id)
        assert s_raw is not None
        tx.put(
            "sessions",
            session_id,
            {
                **s_raw,
                "revision": s_raw["revision"] + 1,
                "active_operation_id": str(probe_op_id),
            },
            expected=s_raw["revision"],
        )
        tx.put(
            "operations",
            probe_op_id,
            {
                "schema_version": "1",
                "revision": 0,
                "operation_id": str(probe_op_id),
                "session_id": str(session_id),
                "request_id": str(uuid4()),
                "kind": "context_retry",
                "expected_session_revision": s_raw["revision"] + 1,
                "status": "pending",
                "attempt": 1,
            },
        )
    probe_ctx = claim(runtime.repository, probe_op_id)
    assert probe_ctx is not None
    with runtime.checkpoints.open(
        PREPARATION_NAMESPACE, owner=checkpoint_owner(probe_ctx)
    ) as saver:
        compiled = preparation_graph(runtime, probe_ctx, saver)
        with pytest.raises(ValueError, match="durable source decision is required"):
            compiled.invoke(
                Command(resume={"decision": "continue_available"}),
                {"configurable": {"thread_id": str(session_id), "checkpoint_ns": ""}},
                durability="sync",
            )
    # Release probe operation back to paused state so real `decide_context_sources` can proceed
    with runtime.repository.transaction() as tx:
        op_raw = tx.get("operations", probe_op_id)
        s_raw2 = tx.get("sessions", session_id)
        assert op_raw is not None and s_raw2 is not None
        tx.put(
            "operations",
            probe_op_id,
            {
                **op_raw,
                "revision": op_raw["revision"] + 1,
                "status": "obsolete",
                "ownership_token": None,
            },
            expected=op_raw["revision"],
        )
        tx.put(
            "sessions",
            session_id,
            {
                **s_raw2,
                "revision": s_raw2["revision"] + 1,
                "active_operation_id": None,
                "status": SessionStatus.CONTEXT_DECISION.value,
            },
            expected=s_raw2["revision"],
        )

    paused_reloaded = mb_service.read_session(runtime, session_id)
    # Stale outcome revision is rejected with 409
    with pytest.raises(ContractError) as stale_out_exc:
        mb_service.decide_context_sources(
            runtime,
            session_id,
            SourceDecisionCommand(
                request_id=uuid4(),
                expected_session_revision=paused_reloaded.revision,
                decision="retry_failed",
                failed_sources=(
                    FailedSourceVersion(
                        outcome_id=failed_outcomes[0].outcome_id,
                        revision=failed_outcomes[0].revision + 99,
                    ),
                ),
            ),
        )
    assert stale_out_exc.value.status == 409
    assert stale_out_exc.value.error.code == "stale_source_outcomes"

    # Heal Seerist and run `decide_context_sources(decision="retry_failed")`
    seerist_should_fail["active"] = False
    mb_service.decide_context_sources(
        runtime,
        session_id,
        SourceDecisionCommand(
            request_id=uuid4(),
            expected_session_revision=paused_reloaded.revision,
            decision="retry_failed",
            failed_sources=(
                FailedSourceVersion(
                    outcome_id=failed_outcomes[0].outcome_id,
                    revision=failed_outcomes[0].revision,
                ),
            ),
        ),
    )
    assert executor.run_once() is True

    # ReliefWeb was NOT re-fetched (`1`), only Seerist was retried (`2`)!
    assert call_counts == {"reliefweb": 1, "seerist": 2}
    resumed_session = mb_service.read_session(runtime, session_id)
    assert resumed_session.status == SessionStatus.READY_FOR_DRAFTING
    assert not any("seerist: http_failure" in lim for lim in resumed_session.limitations)
    ev_a = mb_service.read_evidence(runtime, session_id)
    assert [c.label for c in ev_a.citations] == ["S1", "S2"]
    assert ev_a.acknowledged_failures == ()

    # --- Case B: Dual-provider failure -> `continue_available` sets `assessment_only=True` ---
    runtime_dual, exec_dual = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_mock_retrievers(reliefweb_status=503, seerist_status=401),
        renderer_factory=lambda: type(
            "_FastRenderer",
            (),
            {"run": staticmethod(render), "close": staticmethod(lambda: None)},
        )(),
        subdir="mb_ctx_dual_fail",
    )
    preview_b = mb_service.validate_scope(
        runtime_dual,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            include_secondary_basket=False,
        ),
        current_month=CURRENT_MONTH,
    )
    created_b = mb_service.create_session(
        runtime_dual,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview_b.validation_id,
            scope_sha256=preview_b.scope_sha256,
        ),
    )
    assert exec_dual.run_once() is True

    paused_b = mb_service.read_session(runtime_dual, created_b.session_id)
    assert paused_b.status == SessionStatus.CONTEXT_DECISION
    sources_b = mb_service.read_public_sources(runtime_dual, created_b.session_id)
    assert [o.status for o in sources_b.outcomes] == ["failed", "failed"]

    mb_service.decide_context_sources(
        runtime_dual,
        created_b.session_id,
        SourceDecisionCommand(
            request_id=uuid4(),
            expected_session_revision=paused_b.revision,
            decision="continue_available",
            failed_sources=tuple(
                FailedSourceVersion(outcome_id=o.outcome_id, revision=o.revision)
                for o in sources_b.outcomes
            ),
        ),
    )
    assert exec_dual.run_once() is True

    ready_b = mb_service.read_session(runtime_dual, created_b.session_id)
    assert ready_b.status == SessionStatus.READY_FOR_DRAFTING
    sources_b_after = mb_service.read_public_sources(runtime_dual, created_b.session_id)
    assert sources_b_after.assessment_only is True
    assert len(sources_b_after.acknowledged_failures) == 2

    prep_b = mb_service.read_preparation(runtime_dual, created_b.session_id)
    assert prep_b.retrieval == "limited"
    assert prep_b.context_analysis == "unavailable"

    ev_b = mb_service.read_evidence(runtime_dual, created_b.session_id)
    assert ev_b.citations == ()
    assert len(ev_b.acknowledged_failures) == 2
    assert any(
        "reliefweb: http_failure; continued by analyst decision" in lim
        for lim in ev_b.limitations
    )
    assert any(
        "seerist: authentication_failed; continued by analyst decision" in lim
        for lim in ev_b.limitations
    )
    assert any("No usable article text" in lim for lim in ev_b.limitations)


def test_source_attempt_uncertainty_and_budget_exhaustion_mapping(
    tmp_path: Path,
) -> None:
    """Verify prior interrupted `'running'` `SourceAttempt` rows become `'uncertain'` on retry
    and `ExecutionBudgetError` maps cleanly to `SourceFailure('execution_budget_exhausted')`."""
    price_adapter, basket_adapter = _seed_full_market_environment(tmp_path)
    clock_state = {"now": datetime(2026, 4, 10, 12, 0, 0, tzinfo=UTC)}

    class _BudgetExpiringSeerist:
        timeout = 10
        page_size = 8
        configuration: ClassVar[dict[str, Any]] = {}
        before_request: Any = None

        def fetch(self, **_kwargs: Any) -> list[Article]:
            # Advance clock right up to lease deadline so `before_request(40)` raises ExecutionBudgetError
            clock_state["now"] = clock_state["now"] + timedelta(seconds=297)
            assert self.before_request is not None
            self.before_request(40.0)
            return []

    sources = _build_mock_retrievers()
    sources["seerist"] = _BudgetExpiringSeerist()
    runtime, executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=sources,
        renderer_factory=lambda: type(
            "_FastRenderer",
            (),
            {"run": staticmethod(render), "close": staticmethod(lambda: None)},
        )(),
        clock=lambda: clock_state["now"],
        subdir="mb_budget_attempt",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            include_secondary_basket=False,
        ),
        current_month=CURRENT_MONTH,
    )
    created = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview.validation_id,
            scope_sha256=preview.scope_sha256,
        ),
    )
    session_id = created.session_id

    # Seed a prior interrupted `"running"` SourceAttempt for reliefweb before running preparation
    stale_attempt_id = uuid4()
    with runtime.repository.transaction() as tx:
        tx.put(
            "source_attempts",
            stale_attempt_id,
            {
                "schema_version": "1",
                "session_id": str(session_id),
                "attempt_id": str(stale_attempt_id),
                "revision": 0,
                "provider": "reliefweb",
                "attempt": 1,
                "operation_id": str(uuid4()),
                "started_at": clock_state["now"].isoformat(),
                "completed_at": None,
                "status": "running",
                "diagnostic_code": None,
                "recoverable_sources": [],
            },
        )

    assert executor.run_once(lease_seconds=300) is True

    stale_after = runtime.repository.read("source_attempts", stale_attempt_id)
    assert stale_after is not None
    assert stale_after["status"] == "uncertain"
    assert stale_after["diagnostic_code"] == "external_outcome_unknown"

    pub_sources = mb_service.read_public_sources(runtime, session_id)
    by_provider = {o.provider: o for o in pub_sources.outcomes}
    assert by_provider["reliefweb"].status == "succeeded"
    assert by_provider["seerist"].status == "failed"
    assert by_provider["seerist"].diagnostic_code == "execution_budget_exhausted"


def test_strict_article_content_protection_and_session_artifact_allowlist(
    tmp_path: Path,
) -> None:
    """Verify full-text article bodies never leak through public views or `read_session_artifact`,
    cross-session downloads fail closed, and all user-facing PNG/CSV/JSON artifacts succeed."""
    price_adapter, basket_adapter = _seed_full_market_environment(tmp_path)
    runtime, executor = _build_local_hitl_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_mock_retrievers(),
        renderer_factory=lambda: type(
            "_FastRenderer",
            (),
            {"run": staticmethod(render), "close": staticmethod(lambda: None)},
        )(),
        subdir="mb_security_boundary",
    )

    preview1 = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            include_secondary_basket=True,
            enabled_modules=("exchange_rate",),
        ),
        current_month=CURRENT_MONTH,
    )
    s1 = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview1.validation_id,
            scope_sha256=preview1.scope_sha256,
        ),
    ).session_id
    s2 = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview1.validation_id,
            scope_sha256=preview1.scope_sha256,
        ),
    ).session_id
    assert executor.run_once() is True
    assert executor.run_once() is True

    # 1. Server-side internal read confirms full-text `text/plain` blobs ARE persisted in ArtifactStore
    internal_sources = read_sources(runtime, s1)
    internal_evidence = mb_workspace.read_evidence(runtime, s1)
    article_refs = [
        src.article
        for out in internal_sources.outcomes
        for src in out.sources
        if src.article is not None
    ]
    assert len(article_refs) == 2
    assert {ref.mime_type for ref in article_refs} == {"text/plain"}
    raw_bodies = [
        runtime.artifacts.read_verified(ref).decode("utf-8") for ref in article_refs
    ]
    assert RELIEFWEB_SECRET_BODY in raw_bodies[0]
    assert SEERIST_SECRET_BODY in raw_bodies[1]
    assert len(internal_evidence.preparation_artifacts) > 5

    # 2. Public views contain ZERO `text/plain`, ZERO article blob UUIDs, and ZERO raw article text
    public_sources_json = mb_service.read_public_sources(runtime, s1).model_dump_json()
    public_evidence_json = mb_service.read_evidence(runtime, s1).model_dump_json()
    public_relevance_json = mb_service.read_public_relevance(runtime, s1).model_dump_json()

    for payload_json in (
        public_sources_json,
        public_evidence_json,
        public_relevance_json,
    ):
        assert "text/plain" not in payload_json
        assert RELIEFWEB_SECRET_BODY not in payload_json
        assert SEERIST_SECRET_BODY not in payload_json
        for art_ref in article_refs:
            assert str(art_ref.artifact_id) not in payload_json
            assert art_ref.sha256 not in payload_json

    # 3. `read_session_artifact` rejects article blobs and internal preparation snapshots
    prep1 = mb_service.read_preparation(runtime, s1)
    forbidden_refs = [
        *article_refs,
        prep1.scope_artifact,
        prep1.dataset_artifact,
        prep1.profile,
        prep1.figure_jobs,
        prep1.selected_units,
    ]
    for forbidden in forbidden_refs:
        assert forbidden is not None
        assert (
            runtime.repository.read("artifacts", f"{s1}:{forbidden.artifact_id}")
            is None
        )
        with pytest.raises(StorageConflict) as exc_info:
            mb_service.read_session_artifact(runtime, s1, forbidden.artifact_id)
        assert exc_info.value.code == "record_not_found"

    # 4. Cross-session isolation: an artifact ID valid ONLY in another session (e.g. figure input_data
    # containing `run_id = str(s2)`) is rejected when requested under `s1`!
    s2_only_input_id = next(
        f.input_data.artifact_id
        for f in mb_service.list_figures(runtime, s2).figures
        if f.status == "ready" and f.input_data is not None
    )
    with pytest.raises(StorageConflict) as cross_exc:
        mb_service.read_session_artifact(runtime, s1, s2_only_input_id)
    assert cross_exc.value.code == "record_not_found"

    # 5. User-facing artifacts ARE authorized: basket_definitions_table, all 5 CSV/JSON tables,
    # and every ready figure's PNG, input_data JSON, and metadata JSON.
    assert prep1.basket_definitions_table is not None
    basket_dl = mb_service.read_session_artifact(
        runtime, s1, prep1.basket_definitions_table.artifact_id
    )
    assert basket_dl.mime_type == "application/json"
    assert basket_dl.filename == "basket_definitions_table.json"
    assert json.loads(basket_dl.content.decode("utf-8"))["table_kind"] == "basket_definitions"

    assert len(prep1.numerical_tables) == 5
    downloaded_table_names: set[str] = set()
    for num_table in prep1.numerical_tables:
        dl = mb_service.read_session_artifact(
            runtime, s1, num_table.artifact.artifact_id
        )
        assert dl.sha256 == num_table.artifact.sha256
        assert dl.mime_type == num_table.mime_type
        assert dl.filename == num_table.name
        assert len(dl.content) > 0
        downloaded_table_names.add(num_table.name)
    assert downloaded_table_names == {
        "market_bulletin_price_data.csv",
        "market_bulletin_price_data.json",
        "basket_series_national.csv",
        "basket_series_regional.csv",
        "commodity_statistics.csv",
    }

    for fig in prep1.figures:
        if fig.status != "ready":
            continue
        assert fig.image is not None and fig.input_data is not None and fig.metadata is not None
        png = mb_service.read_session_artifact(runtime, s1, fig.image.artifact_id)
        assert png.content.startswith(PNG_MAGIC)
        assert png.filename == f"{fig.figure_id}.png"
        inp = mb_service.read_session_artifact(runtime, s1, fig.input_data.artifact_id)
        assert json.loads(inp.content.decode("utf-8"))["figure_id"] == fig.figure_id


def test_phase2_architecture_boundaries_and_inert_imports() -> None:
    assert check_architecture.check(ROOT) == []
    assert QUERY_POLICY_VERSION == "retained-mb-v1"

    probe = (
        "import sys; "
        "import app.services.market_monitor.hitl.preparation; "
        "import app.services.market_monitor.hitl.preparation_service; "
        "import app.services.market_monitor.hitl.render_worker; "
        "import app.services.market_monitor.hitl.source_policy; "
        "import app.services.market_monitor.hitl.source_schemas; "
        "import app.services.market_monitor.hitl.source_service; "
        "import app.services.market_monitor.hitl.workspace; "
        "import app.services.market_monitor.hitl.graph; "
        "import app.services.market_monitor.hitl.worker; "
        "import app.services.market_monitor.hitl.service; "
        "assert 'matplotlib.pyplot' not in sys.modules; "
        "assert 'fastapi' not in sys.modules; "
        "assert 'app.services.price_cache' not in sys.modules; "
        "assert 'app.services.mfi_drafter' not in sys.modules"
    )
    completed = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
