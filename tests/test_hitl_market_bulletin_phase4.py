"""Phase 4 tests for HITL Market Bulletin (deterministic report assembly, multilingual DOCX export, `/api/v1/market-bulletin/*` HTTP sub-app, and OpenAPI/TS contracts)."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import zipfile
from datetime import date
from io import BytesIO
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4
from xml.etree import ElementTree as ET

import httpx
import pytest
from docx import Document as WordDocument
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine

import main
from app.hitl_runtime import market_bulletin_service_spec, registered_hitl_specs
from app.mfi_host import configure_optional_hitl_service, configure_optional_mfi
from app.services.market_monitor.hitl import service as mb_service
from app.services.market_monitor.hitl.contracts import ContractError
from app.services.market_monitor.hitl.drafting import DraftOutput
from app.services.market_monitor.hitl.http import (
    MarketBulletinHttpConfig,
    create_market_bulletin_app,
    mount_market_bulletin,
)
from app.services.market_monitor.hitl.model_contracts import MODEL_PROFILES
from app.services.market_monitor.hitl.render_worker import render as render_chart_job
from app.services.market_monitor.hitl.report_docx import render_report_docx
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import (
    Command,
    ConfirmUnitCommand,
    CreateSessionCommand,
    ExportRequestCommand,
    FailedSourceVersion,
    ReopenUnitCommand,
    ReportLanguage,
    RetryOperationCommand,
    SaveDraftCommand,
    SessionStatus,
    SourceDecisionCommand,
    StartDraftCommand,
    ValidateScopeCommand,
)
from app.services.market_monitor.hitl.source_policy import (
    RETAINED_LIMIT,
    SOURCE_POLICY,
)
from app.services.market_monitor.hitl.storage_policy import (
    ARTIFACT_ID_PREFIX,
    CHECKPOINT_POLICY,
    STORAGE_POLICY,
)
from app.services.market_monitor.hitl.worker import register
from app.services.market_monitor.i18n import format_month_label, t
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.sql_repository import SqlPriceCacheRepository
from app.shared.context.articles.retrievers import (
    ReliefWebRetriever,
    SeeristRetriever,
)
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Heading,
    ListBlock,
    ListItem,
    Paragraph,
    Text,
)
from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
from app.shared.infrastructure.local.executor import LocalExecutor
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.infrastructure.market_data import (
    PriceCacheDataAdapter,
    SqlBasketStoreAdapter,
)
from app.shared.infrastructure.operation_runtime import HitlOperationQueue
from app.shared.llm.structured_types import ModelResponse, StructuredRequest
from scripts import check_architecture

ROOT = Path(__file__).resolve().parents[1]
CURRENT_MONTH = date(2026, 4, 1)

W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
NS = {"w": W_NS}

RELIEFWEB_BODY_1 = (
    "RELIEFWEB_PRIVATE_ARTICLE_401: Elevated diesel transport rates and lean-season "
    "supply tightness increased sorghum and vegetable oil prices across monitored markets."
)
SEERIST_BODY_2 = (
    "SEERIST_PRIVATE_ARTICLE_402: Parallel exchange-rate depreciation and import corridor "
    "delays weighed on staple food affordability across urban centers."
)
SEERIST_UNCITED_BODY_3 = (
    "SEERIST_PRIVATE_ARTICLE_403: Uncited background maritime port congestion bulletin "
    "that must never appear in assembled References."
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


class _FakeDataBridgesClient:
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


def _seed_market_environment(
    tmp_path: Path,
    *,
    include_wage_data: bool = False,
) -> tuple[PriceCacheDataAdapter, SqlBasketStoreAdapter]:
    db_path = tmp_path / "price_cache_phase4.sqlite3"
    engine = create_engine(f"sqlite:///{db_path}", future=True)
    apply_migrations(engine, "sqlite")
    price_repo = SqlPriceCacheRepository(engine)

    version_id = price_repo.create_cache_version(
        cache_version_id="ver-sdn-phase4",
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
            "commodity_id": 202,
            "commodity_name": "Meat (beef)",
            "commodity_unit_id": 1,
            "commodity_unit_name": "KG",
            "category_name": "meat, fish and eggs",
        },
    ]
    if include_wage_data:
        commodities.append(
            {
                "commodity_id": 204,
                "commodity_name": "Wage (non-qualified labour)",
                "commodity_unit_id": 4,
                "commodity_unit_name": "Day",
                "category_name": "non-food",
            }
        )

    markets = [
        {"market_id": 1, "market_name": "Khartoum Central", "admin1_name": "Khartoum"},
        {"market_id": 2, "market_name": "Kassala Market", "admin1_name": "Kassala"},
        {"market_id": 3, "market_name": "Nyala Market", "admin1_name": "South Darfur"},
    ]
    months = _month_dates_ending(2026, 3, 25)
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
            base_items: list[tuple[int, str, int, str, float]] = [
                (101, "Sorghum", 1, "KG", round(900.0 * growth * reg_mult, 2)),
                (102, "Beans", 1, "KG", round(1400.0 * growth * reg_mult, 2)),
                (103, "Vegetable Oil", 2, "L", round(2200.0 * growth * reg_mult, 2)),
                (104, "Sugar", 1, "KG", round(1600.0 * growth * reg_mult, 2)),
                (201, "Fuel (diesel)", 2, "L", round(1800.0 * growth * reg_mult, 2)),
                (202, "Meat (beef)", 1, "KG", round(4500.0 * growth * reg_mult, 2)),
            ]
            if include_wage_data:
                base_items.append(
                    (204, "Wage (non-qualified labour)", 4, "Day", round(9500.0 * growth, 2))
                )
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
        databridges_adapter=_FakeDataBridgesClient("SDG"),
        current_month_fn=lambda: CURRENT_MONTH,
    )
    basket_adapter = SqlBasketStoreAdapter(engine=engine)
    basket_adapter.save_basket(
        "SDN",
        "primary",
        {
            "basket_name": "National MEB",
            "short_description": "Minimum expenditure food basket",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 12.0},
                {"commodity_id": 102, "weight_quantity": 4.0},
                {"commodity_id": 103, "weight_quantity": 2.0},
            ],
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


def _chart_renderer_factory(*, real_matplotlib: bool = False) -> Any:
    tiny_png = (
        b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
        b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0"
        b"\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
    )

    class _Renderer:
        def run(self, job: dict[str, Any]) -> dict[str, Any]:
            if real_matplotlib:
                return render_chart_job(job)
            return {
                "run_id": job["run_id"],
                "figure_id": job["figure_id"],
                "analytical_fingerprint": job["analytical_fingerprint"],
                "image": base64.b64encode(tiny_png).decode("ascii"),
                "metadata": {
                    "figure_id": job["figure_id"],
                    "language": job.get("language", "en"),
                    "title": job.get("title"),
                    "renderer": "stub-fast-png",
                },
            }

        def close(self) -> None:
            return None

    return _Renderer()


def _build_retrievers(
    *,
    seerist_status: int = 200,
    include_third_uncited_seerist: bool = True,
    include_second_uncited_rw: bool = False,
) -> dict[str, Any]:
    def rw_handler(request: httpx.Request) -> httpx.Response:
        items = [
            {
                "id": "rw-doc-401",
                "fields": {
                    "title": "Sudan Monthly Market Situation Report",
                    "url": "https://reliefweb.int/report/sudan/market-situation-2026-03",
                    "source": [{"name": "WFP"}],
                    "date": {"original": "2026-03-18T00:00:00+00:00"},
                    "body": f"<p>{RELIEFWEB_BODY_1}</p>",
                },
            }
        ]
        if include_second_uncited_rw:
            items.append(
                {
                    "id": "rw-doc-404",
                    "fields": {
                        "title": "Sudan Cited Logistics Corridor Note",
                        "url": "https://reliefweb.int/report/sudan/logistics-note-2026-03",
                        "source": [{"name": "LOGCLUSTER"}],
                        "date": {"original": "2026-03-14T00:00:00+00:00"},
                        "body": "<p>RELIEFWEB_404: Secondary cited logistics note.</p>",
                    },
                }
            )
            items.append(
                {
                    "id": "rw-doc-405",
                    "fields": {
                        "title": "Sudan Uncited Background Weather Note",
                        "url": "https://reliefweb.int/report/sudan/weather-note-2026-03",
                        "source": [{"name": "FAO"}],
                        "date": {"original": "2026-03-10T00:00:00+00:00"},
                        "body": "<p>UNCITED_RELIEFWEB_405: Seasonal dry conditions persisted.</p>",
                    },
                }
            )
        return httpx.Response(200, json={"totalCount": len(items), "data": items})

    def seerist_handler(request: httpx.Request) -> httpx.Response:
        if seerist_status != 200:
            return httpx.Response(seerist_status, json={"error": "seerist_unavailable"})
        body = json.loads(request.content.decode("utf-8"))
        if body.get("keywords") and "cost of living" in body["keywords"]:
            data = [
                {
                    "id": "sr-analysis-402",
                    "type": "Analysis",
                    "title": "Sudan Currency and Staple Supply Assessment",
                    "publishedAt": "2026-03-22T09:30:00.000Z",
                    "provider": "Seerist Intelligence",
                    "body": SEERIST_BODY_2,
                }
            ]
            if include_third_uncited_seerist:
                data.append(
                    {
                        "id": "sr-analysis-403",
                        "type": "Analysis",
                        "title": "Sudan Uncited Maritime Port Congestion Brief",
                        "publishedAt": "2026-03-25T11:00:00.000Z",
                        "provider": "Seerist Maritime",
                        "body": SEERIST_UNCITED_BODY_3,
                    }
                )
            return httpx.Response(
                200,
                json={
                    "meta": {
                        "total": len(data),
                        "hasMore": False,
                        "page": 1,
                        "perPage": RETAINED_LIMIT,
                    },
                    "data": data,
                },
            )
        return httpx.Response(
            200,
            json={
                "meta": {"total": 0, "hasMore": False, "page": 1, "perPage": RETAINED_LIMIT},
                "data": [],
            },
        )

    return {
        "reliefweb": ReliefWebRetriever(
            "wfp-vam-mb-phase4-test",
            policy=SOURCE_POLICY,
            transport=httpx.MockTransport(rw_handler),
        ),
        "seerist": SeeristRetriever(
            "seerist-bearer-phase4-token",
            policy=SOURCE_POLICY,
            transport=httpx.MockTransport(seerist_handler),
        ),
    }


class RichMultilingualModelProvider:
    """Deterministic `ModelProvider` citing S1 & S2 (never S3) and emitting lists across multiple sections."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def describe(self, request: StructuredRequest) -> dict[str, Any]:
        assert request.profile in MODEL_PROFILES
        return {
            "api_backend": "gemini_developer",
            "api_version": "v1",
            "profile": request.profile,
            "provider_version": "phase4-controlled-v1",
            "model_id": "phase4-mb-model",
            "temperature": 0.1,
            "max_output_tokens": request.max_output_tokens,
            "timeout_seconds": request.timeout_seconds,
            "sdk_attempts": 1,
        }

    def count_tokens(self, request: StructuredRequest) -> int:
        return max(1, len(request.input_text) // 4)

    def generate(self, request: StructuredRequest) -> ModelResponse:
        payload = json.loads(request.input_text)
        call_idx = len(self.calls) + 1
        self.calls.append({"index": call_idx, "profile": request.profile, "payload": payload})
        doc = self._build_document(payload, call_idx)
        raw = DraftOutput(
            unit_id=UUID(payload["unit"]["unit_id"]),
            analytical_constraints_sha256=payload["analytical_constraints_sha256"],
            document=doc,
        ).model_dump_json()
        return ModelResponse(
            text=raw,
            input_tokens=220,
            output_tokens=140,
            finish_reason="STOP",
            raw_finish_reason="STOP",
            latency_ms=10,
        )

    @staticmethod
    def _build_document(payload: dict[str, Any], call_idx: int) -> CanonicalDocument:
        kind = payload["unit"]["kind"]
        title = payload["unit"]["title"]
        lang = payload["language"]
        citations_by_label = {c["label"]: UUID(c["source_id"]) for c in payload.get("citations") or []}
        rewrite_info = payload.get("rewrite_input")

        lead_label = {
            "en": "Key analytical finding",
            "fr": "Constat analytique principal",
            "es": "Hallazgo analitico clave",
        }[lang]

        inlines: list[Text | Citation] = [
            Text(text=f"{lead_label} ({kind}, #{call_idx}): ", marks=("bold",)),
            Text(text="National MEB stood at 1234.5 SDG (+4.2%) in 2026-03. "),
            Text(
                text="WFP DataBridges Portal",
                href="https://databridges.vam.wfp.org",
                marks=("italic",),
            ),
        ]
        # Cite S1 on commodity_analysis / highlights, and S2 (Seerist) when available on exchange_rate / market_overview; never cite S3!
        if kind in {"commodity_analysis", "regional_highlights", "highlights"} and "S1" in citations_by_label:
            inlines.extend([Text(text=" "), Citation(source_id=citations_by_label["S1"])])
        if kind in {"exchange_rate", "market_overview", "highlights"} and "S2" in citations_by_label:
            inlines.extend([Text(text=" "), Citation(source_id=citations_by_label["S2"])])
        elif "S1" in citations_by_label and not any(isinstance(x, Citation) for x in inlines):
            inlines.extend([Text(text=" "), Citation(source_id=citations_by_label["S1"])])

        if rewrite_info is not None:
            inlines.append(Text(text=f" Rewrite note: {rewrite_info['comment']}."))

        blocks: list[Any] = []
        # Exercise leading-heading deduplication on commodity_analysis
        if kind == "commodity_analysis":
            blocks.append(Heading(level=2, content=(Text(text=title),)))
        blocks.append(Paragraph(content=tuple(inlines)))

        # Emit lists in multiple sections (highlights, commodity_analysis, exchange_rate) to verify non-colliding list_id / numId in DOCX!
        if kind in {"highlights", "commodity_analysis", "exchange_rate"}:
            blocks.append(
                ListBlock(
                    ordered=(kind == "commodity_analysis"),
                    items=(
                        ListItem(content=(Text(text=f"{kind} list item A"),)),
                        ListItem(content=(Text(text=f"{kind} list item B"),)),
                    ),
                )
            )
        return CanonicalDocument(blocks=tuple(blocks))


def _build_runtime(
    tmp_path: Path,
    *,
    price_adapter: PriceCacheDataAdapter,
    basket_adapter: SqlBasketStoreAdapter,
    sources: dict[str, Any],
    model: Any,
    subdir: str = "mb_phase4",
    real_matplotlib: bool = False,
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
    queue = HitlOperationQueue(repository, logger_name="mb.test.worker")
    executor = LocalExecutor(queue, queue.submit, logger_name="mb.test.worker")
    runtime = MarketBulletinRuntime(
        repository=repository,
        artifacts=artifacts,
        checkpoints=checkpoints,
        executor=executor,
        sources=sources,
        price_data=price_adapter,
        baskets=basket_adapter,
        fx_fallback=None,
        model=model,
    )
    register(runtime, renderer_factory=lambda: _chart_renderer_factory(real_matplotlib=real_matplotlib))
    return runtime, executor


def _drain_worker(executor: LocalExecutor, max_steps: int = 40) -> int:
    steps = 0
    while steps < max_steps and executor.run_once():
        steps += 1
    return steps


def _confirm_all_active_units(
    runtime: MarketBulletinRuntime,
    executor: LocalExecutor,
    session_id: UUID,
) -> None:
    for _ in range(15):
        _drain_worker(executor)
        session = mb_service.read_session(runtime, session_id)
        if session.status == SessionStatus.QUEUE_COMPLETE:
            assert session.active_unit_id is None
            return
        assert session.active_unit_id is not None, f"Unexpected idle status: {session.status}"
        detail = mb_service.read_unit(runtime, session_id, session.active_unit_id)
        assert detail.working_revision is not None
        assert detail.review_id is not None
        mb_service.confirm_unit(
            runtime,
            session_id,
            detail.unit.unit_id,
            ConfirmUnitCommand(
                request_id=uuid4(),
                expected_session_revision=session.revision,
                expected_unit_revision=detail.unit.revision,
                expected_review_id=detail.review_id,
                expected_evidence_version_id=detail.unit.evidence_version_id,
                dependencies=detail.unit.dependencies,
                document=detail.working_revision.document,
                comment=detail.unit.working_comment,
            ),
        )
    raise AssertionError("Review queue did not reach review_complete within 15 steps")


@pytest.mark.parametrize("language", ["en", "fr", "es"])
def test_multilingual_report_assembly_and_docx_fidelity(
    tmp_path: Path,
    language: ReportLanguage,
) -> None:
    """Verify deterministic `en`/`fr`/`es` report assembly, figure interleaving (`exchange_rate_trend`), citation filtering, and OOXML `.docx` fidelity."""
    price_adapter, basket_adapter = _seed_market_environment(
        tmp_path, include_wage_data=False
    )
    model = RichMultilingualModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(
            seerist_status=200, include_third_uncited_seerist=True
        ),
        model=model,
        subdir=f"mb_multilingual_{language}",
        real_matplotlib=(language == "fr"),
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language=language,
            include_secondary_basket=True,
            enabled_modules=(
                "exchange_rate",
                "fuel_energy",
                "livestock_animal_products",
                "labour_market",
            ),
        ),
    )
    assert preview.resolved_language == language
    assert preview.secondary_basket_included is True
    assert preview.eligible_modules == (
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
    )
    labour_eval = next(
        m for m in preview.module_evaluations if m.module_id == "labour_market"
    )
    assert labour_eval.status == "not_applicable"

    created = mb_service.create_session(
        runtime,
        CreateSessionCommand(
            request_id=uuid4(),
            validated_scope_id=preview.validation_id,
            scope_sha256=preview.scope_sha256,
        ),
    )
    session_id = created.session_id
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.READY_FOR_DRAFTING

    evidence = mb_service.read_evidence(runtime, session_id)
    assert [c.label for c in evidence.citations] == ["S1", "S2", "S3"]
    assert evidence.citations[0].provider == "reliefweb"
    assert evidence.citations[1].provider == "seerist"
    assert evidence.citations[2].provider == "seerist"

    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
        ),
    )
    _confirm_all_active_units(runtime, executor, session_id)

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.QUEUE_COMPLETE

    accepted_assemble = mb_service.assemble_report(
        runtime,
        session_id,
        Command(request_id=uuid4(), expected_session_revision=session.revision),
    )
    _drain_worker(executor)
    assemble_op = mb_service.read_operation(
        runtime, session_id, accepted_assemble.operation_id
    )
    assert assemble_op.status == "succeeded"

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.COMPLETED
    assert session.current_report_snapshot_id is not None
    snapshot_id = session.current_report_snapshot_id

    report_preview = mb_service.get_report_preview(runtime, session_id, snapshot_id)
    doc = report_preview.document
    assert doc.language == language
    assert doc.block_version == "mb-report-blocks-v1"
    assert doc.template_version == "mb-report-template-v1"
    assert doc.renderer_version == "mb-docx-v1"

    expected_period = (
        "2026-03" if language == "en" else format_month_label("2026-03", language)
    )
    assert doc.title == f"{t(language, 'report.title')} - Sudan - {expected_period}"

    # Verify exact ReportTitle sequence and leading-heading deduplication on Commodity Analysis
    titles = [b.text for b in doc.blocks if b.kind == "title"]
    expected_titles = [
        t(language, "section.HIGHLIGHTS"),
        t(language, "section.BASKET_DEFINITIONS"),
        t(language, "section.MARKET_OVERVIEW"),
        # Commodity Analysis had an explicit Heading(level=2, text=unit.title) in CanonicalDocument,
        # so ReportTitle must NOT be duplicated!
        t(language, "section.REGIONAL_HIGHLIGHTS"),
        t(language, "module.exchange_rate"),
        t(language, "module.fuel_energy"),
        t(language, "module.livestock_animal_products"),
        t(language, "section.METHODOLOGY_AND_LIMITATIONS"),
        t(language, "section.REFERENCES"),
    ]
    assert titles == expected_titles
    assert titles.count(t(language, "section.COMMODITY_ANALYSIS")) == 0

    # Verify exact block ordering across sections, table, and figures (including exchange_rate_trend!)
    figure_ids_in_order = [b.figure_id for b in doc.blocks if b.kind == "figure"]
    assert figure_ids_in_order[:2] == [
        "food_basket_trend_primary",
        "food_basket_trend_secondary",
    ]
    assert any(fid.startswith("commodity_trends_") for fid in figure_ids_in_order)
    assert "regional_comparison_primary" in figure_ids_in_order
    assert "regional_comparison_secondary" in figure_ids_in_order
    assert "exchange_rate_trend" in figure_ids_in_order
    assert "fuel_prices" in figure_ids_in_order
    assert "livestock_animal_products" in figure_ids_in_order
    assert "labour_market" not in figure_ids_in_order
    assert len(figure_ids_in_order) == len(set(figure_ids_in_order))

    # Verify exchange_rate_trend appears immediately after the exchange_rate section and before fuel_energy!
    fx_title_idx = next(
        idx
        for idx, b in enumerate(doc.blocks)
        if b.kind == "title" and b.text == t(language, "module.exchange_rate")
    )
    fuel_title_idx = next(
        idx
        for idx, b in enumerate(doc.blocks)
        if b.kind == "title" and b.text == t(language, "module.fuel_energy")
    )
    fx_fig_idx = next(
        idx
        for idx, b in enumerate(doc.blocks)
        if b.kind == "figure" and b.figure_id == "exchange_rate_trend"
    )
    assert fx_title_idx < fx_fig_idx < fuel_title_idx

    # Verify Basket Definitions table immediately follows BASKET_DEFINITIONS title
    basket_title_idx = next(
        idx
        for idx, b in enumerate(doc.blocks)
        if b.kind == "title" and b.text == t(language, "section.BASKET_DEFINITIONS")
    )
    table_block = doc.blocks[basket_title_idx + 1]
    assert table_block.kind == "table"
    assert [c.key for c in table_block.columns] == [
        "basket",
        "description",
        "scope",
        "composition",
    ]
    assert [c.label for c in table_block.columns] == [
        t(language, "basket.table.header.basket"),
        t(language, "basket.table.header.description"),
        t(language, "basket.table.header.scope"),
        t(language, "basket.table.header.composition"),
    ]
    assert len(table_block.rows) == 2
    assert doc.blocks[basket_title_idx + 2].kind == "figure"
    assert doc.blocks[basket_title_idx + 2].figure_id == "food_basket_trend_primary"
    assert doc.blocks[basket_title_idx + 3].kind == "figure"
    assert doc.blocks[basket_title_idx + 3].figure_id == "food_basket_trend_secondary"

    # Verify global list_id uniqueness across Highlights, Commodity Analysis, and Exchange Rate
    list_ids = [
        b.block.list_id
        for b in doc.blocks
        if b.kind == "rich_text" and b.block.list_id is not None
    ]
    # 3 distinct lists x 2 items each -> list_ids [1, 1, 2, 2, 3, 3]
    assert list_ids == [1, 1, 2, 2, 3, 3]

    # Verify Methodology & Limitations contains localized methodology + unavailable labour_market limitation
    notes = [b for b in doc.blocks if b.kind == "note"]
    assert any(
        n.role == "methodology"
        and "WFP DataBridges / PriceCache" in n.text
        and expected_period in n.text
        for n in notes
    )
    expected_labour_limitation = t(language, "warning.skip_labour_missing")
    assert any(
        n.role == "limitation" and expected_labour_limitation in n.text
        for n in notes
    )

    # Verify References contain ONLY cited S1 & S2 (with preserved labels) and omit uncited S3
    references = [b.source for b in doc.blocks if b.kind == "reference"]
    assert [r.label for r in references] == ["S1", "S2"]

    # Export DOCX via worker and verify OOXML structure
    accepted_export = mb_service.export_report(
        runtime,
        session_id,
        ExportRequestCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            report_snapshot_id=snapshot_id,
        ),
    )
    _drain_worker(executor)
    export_op = mb_service.read_operation(
        runtime, session_id, accepted_export.operation_id
    )
    assert export_op.status == "succeeded"

    status = mb_service.get_reports(runtime, session_id)
    assert status.current_snapshot_id == snapshot_id
    assert len(status.outputs) == 1
    assert len(status.outputs[0].exports) == 1
    export_rec = status.outputs[0].exports[0]
    assert export_rec.filename == f"market-bulletin-v1-{snapshot_id}.docx"

    downloaded = mb_service.download_report(
        runtime, session_id, export_rec.export_id
    )
    assert hashlib.sha256(downloaded.content).hexdigest() == downloaded.sha256

    word = WordDocument(BytesIO(downloaded.content))
    assert word.core_properties.author == "Market Bulletin Drafter"
    assert word.core_properties.title == doc.title
    assert word.core_properties.identifier == str(snapshot_id)
    assert word.core_properties.version == "mb-docx-v1"
    assert word.core_properties.keywords == f"export:{export_rec.export_id}"

    # Verify 4-column BASKET_DEFINITIONS table without duplicate adjacent bold title paragraph
    assert len(word.tables) == 1
    w_table = word.tables[0]
    assert len(w_table.columns) == 4
    assert len(w_table.rows) == 3  # header + primary + secondary
    assert [cell.text for cell in w_table.rows[0].cells] == [
        t(language, "basket.table.header.basket"),
        t(language, "basket.table.header.description"),
        t(language, "basket.table.header.scope"),
        t(language, "basket.table.header.composition"),
    ]
    para_texts = [p.text for p in word.paragraphs if p.text.strip()]
    assert para_texts[0] == doc.title
    assert para_texts.count(t(language, "section.BASKET_DEFINITIONS")) == 1

    # Verify ReliefWeb (YYYY) vs Seerist (YYYY-MM-DD) reference formatting and absence of uncited S3
    joined_text = "\n".join(para_texts)
    assert "[S1] Sudan Monthly Market Situation Report — WFP (2026)" in joined_text
    assert (
        "[S2] Sudan Currency and Staple Supply Assessment — Seerist / Seerist Intelligence (2026-03-22)"
        in joined_text
    )
    assert "Maritime Port Congestion" not in joined_text
    assert "[S3]" not in joined_text

    # Inspect raw OOXML (word/document.xml, word/numbering.xml, word/_rels/document.xml.rels)
    with zipfile.ZipFile(BytesIO(downloaded.content)) as archive:
        doc_xml = ET.fromstring(archive.read("word/document.xml"))
        num_xml = ET.fromstring(archive.read("word/numbering.xml"))
        rels_xml = ET.fromstring(archive.read("word/_rels/document.xml.rels"))

    # Embedded PNG image relationships & inline shapes (python-docx deduplicates identical PNG blobs in _rels)
    assert len(word.inline_shapes) == len(figure_ids_in_order)
    image_rels = [
        rel
        for rel in rels_xml
        if rel.attrib.get("Type", "").endswith("/image")
    ]
    if language == "fr":
        assert len(image_rels) == len(figure_ids_in_order)
    else:
        assert len(image_rels) >= 1

    # Distinct non-colliding numIds in numbering.xml & document.xml (1001, 1002, 1003)
    used_num_ids = sorted(
        {
            el.attrib[f"{{{W_NS}}}val"]
            for el in doc_xml.findall(".//w:numPr/w:numId", NS)
        }
    )
    assert used_num_ids == ["1001", "1002", "1003"]
    defined_num_ids = {
        el.attrib[f"{{{W_NS}}}numId"] for el in num_xml.findall(".//w:num", NS)
    }
    assert {"1001", "1002", "1003"} <= defined_num_ids

    # Internal citation hyperlink w:anchor="source_<hex>" matches w:bookmarkStart w:name="source_<hex>"
    anchors = {
        el.attrib[f"{{{W_NS}}}anchor"]
        for el in doc_xml.findall(".//w:hyperlink", NS)
        if f"{{{W_NS}}}anchor" in el.attrib
    }
    bookmarks = {
        el.attrib[f"{{{W_NS}}}name"]
        for el in doc_xml.findall(".//w:bookmarkStart", NS)
        if f"{{{W_NS}}}name" in el.attrib
    }
    expected_bookmarks = {f"source_{r.source_id.hex}" for r in references}
    assert anchors == expected_bookmarks
    assert bookmarks == expected_bookmarks


@pytest.mark.parametrize("language", ["en", "fr", "es"])
def test_acknowledged_source_failure_renders_localized_limitation_in_report_and_docx(
    tmp_path: Path,
    language: ReportLanguage,
) -> None:
    """Verify `continue_available` acknowledged provider failure produces a localized limitation note in `en`/`fr`/`es`."""
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    model = RichMultilingualModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(
            seerist_status=503,
            include_second_uncited_rw=True,
        ),
        model=model,
        subdir=f"mb_ack_fail_{language}",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language=language,
            include_secondary_basket=False,
            enabled_modules=("exchange_rate",),
        ),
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
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.CONTEXT_DECISION
    sources_view = mb_service.read_public_sources(runtime, session_id)
    failed = [
        FailedSourceVersion(outcome_id=o.outcome_id, revision=o.revision)
        for o in sources_view.outcomes
        if o.status == "failed"
    ]
    assert len(failed) == 1

    mb_service.decide_context_sources(
        runtime,
        session_id,
        SourceDecisionCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            decision="continue_available",
            failed_sources=tuple(failed),
        ),
    )
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.READY_FOR_DRAFTING

    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
        ),
    )
    _confirm_all_active_units(runtime, executor, session_id)

    session = mb_service.read_session(runtime, session_id)
    mb_service.assemble_report(
        runtime,
        session_id,
        Command(request_id=uuid4(), expected_session_revision=session.revision),
    )
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    assert session.current_report_snapshot_id is not None
    rep_preview = mb_service.get_report_preview(
        runtime, session_id, session.current_report_snapshot_id
    )
    limitation_texts = [
        b.text
        for b in rep_preview.document.blocks
        if b.kind == "note" and b.role == "limitation"
    ]
    expected_prefix = {
        "en": "External context retrieval for Seerist failed",
        "fr": "La recuperation du contexte externe pour Seerist a echoue",
        "es": "La recuperacion de contexto externo para Seerist fallo",
    }[language]
    assert any(expected_prefix in text for text in limitation_texts), limitation_texts
    # Uncited third ReliefWeb document (S3) is omitted while cited S1 & S2 are preserved
    refs = [b.source for b in rep_preview.document.blocks if b.kind == "reference"]
    assert [r.label for r in refs] == ["S1", "S2"]

    docx_bytes = render_report_docx(rep_preview.document, runtime.artifacts, "ack-test")
    parsed_docx = WordDocument(BytesIO(docx_bytes))
    assert any(expected_prefix in p.text for p in parsed_docx.paragraphs)


def test_snapshot_versioning_reopen_superseding_and_output_retry_guards(
    tmp_path: Path,
) -> None:
    """Verify v1 -> reopen (`obsolete` fencing) -> `409 review_incomplete` retry guard -> edit & re-confirm -> v2 assembly (`current` vs historical) -> `409 report_already_accepted`."""
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    model = RichMultilingualModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=model,
        subdir="mb_versioning",
    )

    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            include_secondary_basket=True,
            enabled_modules=("exchange_rate",),
        ),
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
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
        ),
    )
    _confirm_all_active_units(runtime, executor, session_id)

    # Assemble v1 and export v1
    session = mb_service.read_session(runtime, session_id)
    mb_service.assemble_report(
        runtime,
        session_id,
        Command(request_id=uuid4(), expected_session_revision=session.revision),
    )
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.COMPLETED
    v1_snapshot_id = session.current_report_snapshot_id
    assert v1_snapshot_id is not None

    # Duplicate assembly of identical confirmations rejected with 409 report_already_accepted
    with pytest.raises(ContractError) as dup_err:
        mb_service.assemble_report(
            runtime,
            session_id,
            Command(request_id=uuid4(), expected_session_revision=session.revision),
        )
    assert dup_err.value.status == 409
    assert dup_err.value.error.code == "report_already_accepted"

    mb_service.export_report(
        runtime,
        session_id,
        ExportRequestCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            report_snapshot_id=v1_snapshot_id,
        ),
    )
    _drain_worker(executor)
    v1_reports = mb_service.get_reports(runtime, session_id)
    assert v1_reports.outputs[0].current is True
    v1_export_id = v1_reports.outputs[0].exports[0].export_id

    # Enqueue a second export (do NOT drain worker yet!) and reopen commodity_analysis
    session = mb_service.read_session(runtime, session_id)
    pending_export = mb_service.export_report(
        runtime,
        session_id,
        ExportRequestCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            report_snapshot_id=v1_snapshot_id,
        ),
    )
    session = mb_service.read_session(runtime, session_id)
    assert session.active_operation_id == pending_export.operation_id

    unit_plan = mb_service.read_unit_plan(runtime, session_id)
    commodity_unit = next(u for u in unit_plan.units if u.kind == "commodity_analysis")
    assert commodity_unit.confirmed_revision_id is not None

    mb_service.reopen_unit(
        runtime,
        session_id,
        commodity_unit.unit_id,
        ReopenUnitCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_unit_revision=commodity_unit.revision,
            confirmed_revision_id=commodity_unit.confirmed_revision_id,
            expected_evidence_version_id=commodity_unit.evidence_version_id,
            dependencies=commodity_unit.dependencies,
        ),
    )
    _drain_worker(executor)

    # Active export was superseded as obsolete ("report_reopened")
    fenced_op = mb_service.read_operation(
        runtime, session_id, pending_export.operation_id
    )
    assert fenced_op.status == "obsolete"
    assert fenced_op.failure_class == "report_reopened"

    # Retrying obsolete output op while review is active is rejected with 409 review_incomplete
    session = mb_service.read_session(runtime, session_id)
    assert session.active_unit_id == commodity_unit.unit_id
    with pytest.raises(ContractError) as retry_err:
        mb_service.retry_operation(
            runtime,
            session_id,
            pending_export.operation_id,
            RetryOperationCommand(
                request_id=uuid4(),
                expected_session_revision=session.revision,
                expected_operation_attempt=1,
            ),
        )
    assert retry_err.value.status == 409
    assert retry_err.value.error.code == "review_incomplete"

    # v1 export remains downloadable even while a section is reopened
    still_valid_dl = mb_service.download_report(runtime, session_id, v1_export_id)
    assert len(still_valid_dl.content) > 1000

    # Edit commodity_analysis prose and confirm -> invalidates market_overview & refreshes highlights
    comm_detail = mb_service.read_unit(runtime, session_id, commodity_unit.unit_id)
    assert comm_detail.working_revision is not None
    assert comm_detail.review_id is not None
    edited_doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(
                        text="Analyst updated commodity narrative: sorghum prices stabilized in Kassala while vegetable oil rose."
                    ),
                )
            ),
        )
    )
    saved = mb_service.save_draft(
        runtime,
        session_id,
        commodity_unit.unit_id,
        SaveDraftCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_unit_revision=comm_detail.unit.revision,
            expected_review_id=comm_detail.review_id,
            document=edited_doc,
        ),
    )
    mb_service.confirm_unit(
        runtime,
        session_id,
        commodity_unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=saved.session_revision,
            expected_unit_revision=saved.unit_revision,
            expected_review_id=comm_detail.review_id,
            expected_evidence_version_id=comm_detail.unit.evidence_version_id,
            dependencies=comm_detail.unit.dependencies,
            document=edited_doc,
        ),
    )
    _confirm_all_active_units(runtime, executor, session_id)

    # v1 is now historical (current == False) and session is eligible for v2 assembly
    pre_v2_status = mb_service.get_reports(runtime, session_id)
    assert pre_v2_status.eligible is True
    assert pre_v2_status.outputs[0].inputs.snapshot_id == v1_snapshot_id
    assert pre_v2_status.outputs[0].current is False

    # Enqueue v2 assemble (without draining), reopen regional_highlights -> fences v2 assemble as obsolete,
    # then re-confirm regional_highlights with IDENTICAL content and retry the obsolete v2 assemble!
    session = mb_service.read_session(runtime, session_id)
    v2_assemble = mb_service.assemble_report(
        runtime,
        session_id,
        Command(request_id=uuid4(), expected_session_revision=session.revision),
    )
    session = mb_service.read_session(runtime, session_id)
    regional_unit = next(
        u
        for u in mb_service.read_unit_plan(runtime, session_id).units
        if u.kind == "regional_highlights"
    )
    assert regional_unit.confirmed_revision_id is not None
    mb_service.reopen_unit(
        runtime,
        session_id,
        regional_unit.unit_id,
        ReopenUnitCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_unit_revision=regional_unit.revision,
            confirmed_revision_id=regional_unit.confirmed_revision_id,
            expected_evidence_version_id=regional_unit.evidence_version_id,
            dependencies=regional_unit.dependencies,
        ),
    )
    _drain_worker(executor)
    assert (
        mb_service.read_operation(runtime, session_id, v2_assemble.operation_id).status
        == "obsolete"
    )

    # Re-confirm regional_highlights with unchanged content -> no downstream invalidation
    session = mb_service.read_session(runtime, session_id)
    reg_detail = mb_service.read_unit(runtime, session_id, regional_unit.unit_id)
    assert reg_detail.working_revision is not None
    assert reg_detail.review_id is not None
    mb_service.confirm_unit(
        runtime,
        session_id,
        regional_unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_unit_revision=reg_detail.unit.revision,
            expected_review_id=reg_detail.review_id,
            expected_evidence_version_id=reg_detail.unit.evidence_version_id,
            dependencies=reg_detail.unit.dependencies,
            document=reg_detail.working_revision.document,
        ),
    )
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.QUEUE_COMPLETE
    retry_view = mb_service.get_reports(runtime, session_id)
    # Re-confirming regional_highlights minted a fresh ConfirmationEvent, so the session is eligible
    # for a new current assembly AND also exposes the obsolete v2_assemble in retry_operations
    assert retry_view.eligible is True
    assert any(
        op.operation_id == v2_assemble.operation_id
        for op in retry_view.retry_operations
    )

    # Retrying the obsolete v2_assemble builds historical snapshot v2 cleanly while restoring review_complete
    retried_v2 = mb_service.retry_operation(
        runtime,
        session_id,
        v2_assemble.operation_id,
        RetryOperationCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_operation_attempt=1,
        ),
    )
    _drain_worker(executor)
    assert (
        mb_service.read_operation(runtime, session_id, retried_v2.operation_id).status
        == "succeeded"
    )
    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.QUEUE_COMPLETE

    # Now assemble v3 from the latest confirmation events -> becomes current (current=True)
    v3_assemble = mb_service.assemble_report(
        runtime,
        session_id,
        Command(request_id=uuid4(), expected_session_revision=session.revision),
    )
    _drain_worker(executor)
    assert (
        mb_service.read_operation(runtime, session_id, v3_assemble.operation_id).status
        == "succeeded"
    )

    final_reports = mb_service.get_reports(runtime, session_id)
    by_version = {o.inputs.report_version: o for o in final_reports.outputs}
    assert sorted(by_version) == [1, 2, 3]
    assert by_version[1].current is False
    assert by_version[2].current is False
    assert by_version[3].current is True
    assert final_reports.current_snapshot_id == by_version[3].inputs.snapshot_id


def test_http_sub_app_and_unified_host_gateway_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify full `/api/v1/market-bulletin/*` HTTP workflow, artifact allowlist boundary, sanitized 422s, and unified host gateway isolation."""
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)

    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    model = RichMultilingualModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=model,
        subdir="mb_http",
    )

    origin = "http://127.0.0.1:5173"
    sub_app = create_market_bulletin_app(
        runtime,
        MarketBulletinHttpConfig(runtime_mode="local", frontend_origin=origin),
    )
    host = FastAPI()
    mount_market_bulletin(host, sub_app, path="/api/v1")

    with TestClient(host) as client:
        # Health endpoints
        assert client.get("/api/v1/health").status_code == 200
        assert client.get("/api/v1/market-bulletin/health").status_code == 200

        # Catalog & Basket endpoints + CORS preflight allowing DELETE
        preflight = client.options(
            "/api/v1/market-bulletin/countries/Sudan/baskets/secondary",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "DELETE",
                "Access-Control-Request-Headers": "Content-Type, Authorization, X-Request-ID",
            },
        )
        assert preflight.status_code == 200
        assert "DELETE" in preflight.headers["access-control-allow-methods"]
        assert "Authorization" in preflight.headers["access-control-allow-headers"]

        assert client.get("/api/v1/market-bulletin/cache/status").status_code == 200
        countries_res = client.get("/api/v1/market-bulletin/countries")
        assert countries_res.status_code == 200
        assert countries_res.json()["countries"][0]["iso3"] == "SDN"

        assert (
            client.get("/api/v1/market-bulletin/countries/Sudan/metadata").status_code
            == 200
        )
        assert (
            client.get(
                "/api/v1/market-bulletin/countries/Sudan/commodities"
            ).status_code
            == 200
        )
        assert (
            client.get("/api/v1/market-bulletin/countries/Sudan/baskets").status_code
            == 200
        )

        # Archive secondary via DELETE then re-create via POST and check history
        del_res = client.delete(
            "/api/v1/market-bulletin/countries/Sudan/baskets/secondary"
        )
        assert del_res.status_code == 200
        assert del_res.json()["has_secondary"] is False
        assert del_res.json()["archived_secondary"] is not None

        save_sec = client.post(
            "/api/v1/market-bulletin/countries/Sudan/baskets/secondary",
            json={
                "basket_name": "Urban Secondary v2",
                "short_description": "Re-published urban basket",
                "scope_type": "selected_regions",
                "regions": ["Khartoum", "Kassala"],
                "items": [
                    {"commodity_id": 102, "weight_quantity": 5.0},
                    {"commodity_id": 104, "weight_quantity": 3.0},
                ],
                "created_by_user_id": "analyst",
            },
        )
        assert save_sec.status_code == 200
        assert save_sec.json()["has_secondary"] is True

        hist_res = client.get(
            "/api/v1/market-bulletin/countries/Sudan/baskets/secondary/history"
        )
        assert hist_res.status_code == 200
        assert len(hist_res.json()["versions"]) >= 2

        rep_months = client.post(
            "/api/v1/market-bulletin/countries/Sudan/reportable-months",
            json={"include_secondary_basket": True},
        )
        assert rep_months.status_code == 200
        assert "2026-03" in rep_months.json()["reportable_months"]

        ref_months = client.post(
            "/api/v1/market-bulletin/countries/Sudan/reportable-months/refresh",
            json={"include_secondary_basket": True},
        )
        assert ref_months.status_code == 200

        # Validate scope & create session
        val_res = client.post(
            "/api/v1/market-bulletin/validate-scope",
            json={
                "request_id": str(uuid4()),
                "country": "Sudan",
                "time_period": "2026-03",
                "language": "en",
                "include_secondary_basket": True,
                "enabled_modules": ["exchange_rate"],
            },
        )
        assert val_res.status_code == 200
        val_body = val_res.json()

        create_res = client.post(
            "/api/v1/market-bulletin/sessions",
            json={
                "request_id": str(uuid4()),
                "validated_scope_id": val_body["validation_id"],
                "scope_sha256": val_body["scope_sha256"],
            },
        )
        assert create_res.status_code == 202
        session_id = create_res.json()["session_id"]
        _drain_worker(executor)

        # Session & Preparation reads
        assert client.get("/api/v1/market-bulletin/sessions").status_code == 200
        sess_body = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}"
        ).json()
        assert sess_body["status"] == "ready_for_drafting"

        prep_body = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/preparation"
        ).json()
        assert prep_body["frozen_evidence_ready"] is True
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/analysis"
            ).status_code
            == 200
        )
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/basket-table"
            ).status_code
            == 200
        )
        figs_body = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/figures"
        ).json()
        assert len(figs_body["figures"]) >= 4
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/sources"
            ).status_code
            == 200
        )
        ev_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/evidence"
        )
        assert ev_res.status_code == 200
        assert RELIEFWEB_BODY_1 not in ev_res.text
        assert SEERIST_BODY_2 not in ev_res.text

        plan_body = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/unit-plan"
        ).json()
        assert len(plan_body["units"]) == 5
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/evidence/relevance"
            ).status_code
            == 200
        )

        # Sanitized 422 check: private canary prose must NEVER be echoed back
        canary = "TOP_SECRET_PRIVATE_CANARY_88412"
        bad_res = client.post(
            "/api/v1/market-bulletin/sessions",
            json={
                "request_id": "not-a-uuid",
                "validated_scope_id": val_body["validation_id"],
                "scope_sha256": val_body["scope_sha256"],
                "report_title": canary * 20,
            },
        )
        assert bad_res.status_code == 422
        assert bad_res.json()["error"]["code"] == "validation_error"
        assert canary not in bad_res.text

        # Start drafting and complete review over HTTP
        start_res = client.post(
            f"/api/v1/market-bulletin/sessions/{session_id}/drafting/start",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_body["revision"],
            },
        )
        assert start_res.status_code == 202

        for step in range(10):
            _drain_worker(executor)
            cur_sess = client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}"
            ).json()
            if cur_sess["status"] == "review_complete":
                break
            uid = cur_sess["active_unit_id"]
            assert uid is not None
            u_detail = client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/units/{uid}"
            ).json()

            if step == 0:
                # Exercise PUT /draft and sanitized 422 on blank rewrite comment
                bad_rw = client.post(
                    f"/api/v1/market-bulletin/sessions/{session_id}/units/{uid}/rewrite",
                    json={
                        "request_id": str(uuid4()),
                        "expected_session_revision": cur_sess["revision"],
                        "expected_unit_revision": u_detail["unit"]["revision"],
                        "expected_review_id": u_detail["review_id"],
                        "expected_evidence_version_id": u_detail["unit"][
                            "evidence_version_id"
                        ],
                        "dependencies": u_detail["unit"]["dependencies"],
                        "document": {
                            "schema_version": "1",
                            "blocks": [
                                {
                                    "type": "paragraph",
                                    "content": [{"type": "text", "text": canary}],
                                }
                            ],
                        },
                        "comment": "   ",
                    },
                )
                assert bad_rw.status_code == 422
                assert canary not in bad_rw.text

                put_res = client.put(
                    f"/api/v1/market-bulletin/sessions/{session_id}/units/{uid}/draft",
                    json={
                        "request_id": str(uuid4()),
                        "expected_session_revision": cur_sess["revision"],
                        "expected_unit_revision": u_detail["unit"]["revision"],
                        "expected_review_id": u_detail["review_id"],
                        "document": u_detail["working_revision"]["document"],
                        "comment": "Checked commodity numbers",
                    },
                )
                assert put_res.status_code == 200
                cur_sess = client.get(
                    f"/api/v1/market-bulletin/sessions/{session_id}"
                ).json()
                u_detail = client.get(
                    f"/api/v1/market-bulletin/sessions/{session_id}/units/{uid}"
                ).json()

            conf_res = client.post(
                f"/api/v1/market-bulletin/sessions/{session_id}/units/{uid}/confirm",
                json={
                    "request_id": str(uuid4()),
                    "expected_session_revision": cur_sess["revision"],
                    "expected_unit_revision": u_detail["unit"]["revision"],
                    "expected_review_id": u_detail["review_id"],
                    "expected_evidence_version_id": u_detail["unit"][
                        "evidence_version_id"
                    ],
                    "dependencies": u_detail["unit"]["dependencies"],
                    "document": u_detail["working_revision"]["document"],
                },
            )
            assert conf_res.status_code == 200

        ops_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/operations"
        )
        assert ops_res.status_code == 200
        first_op_id = ops_res.json()["operations"][0]["operation_id"]
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/operations/{first_op_id}"
            ).status_code
            == 200
        )

        # Assemble & preview report + export & download DOCX over HTTP
        cur_sess = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}"
        ).json()
        asm_res = client.post(
            f"/api/v1/market-bulletin/sessions/{session_id}/reports/assemble",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": cur_sess["revision"],
            },
        )
        assert asm_res.status_code == 202
        _drain_worker(executor)

        reports_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/reports"
        )
        assert reports_res.status_code == 200
        snap_id = reports_res.json()["current_snapshot_id"]
        assert snap_id is not None

        prev_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/reports/{snap_id}"
        )
        assert prev_res.status_code == 200
        prev_alias = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/reports/{snap_id}/preview"
        )
        assert prev_alias.status_code == 200
        assert prev_alias.json() == prev_res.json()

        cur_sess = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}"
        ).json()
        exp_res = client.post(
            f"/api/v1/market-bulletin/sessions/{session_id}/exports",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": cur_sess["revision"],
                "report_snapshot_id": snap_id,
                "format": "docx",
            },
        )
        assert exp_res.status_code == 202
        _drain_worker(executor)

        reports_after = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/reports"
        ).json()
        export_entry = reports_after["outputs"][0]["exports"][0]
        export_id = export_entry["export_id"]
        export_artifact_id = export_entry["artifact"]["artifact_id"]

        dl_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/exports/{export_id}/download"
        )
        assert dl_res.status_code == 200
        assert dl_res.headers["x-content-type-options"] == "nosniff"
        assert (
            dl_res.headers["x-content-sha256"]
            == hashlib.sha256(dl_res.content).hexdigest()
        )
        assert export_entry["filename"] in dl_res.headers["content-disposition"]

        # Verify /artifacts/{artifact_id} serves allowlisted PNG, CSV, and DOCX with security headers
        ready_fig = next(
            f for f in figs_body["figures"] if f["status"] == "ready"
        )
        png_art_id = ready_fig["image"]["artifact_id"]
        png_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/artifacts/{png_art_id}"
        )
        assert png_res.status_code == 200
        assert png_res.headers["x-content-type-options"] == "nosniff"
        assert "attachment;" in png_res.headers["content-disposition"]

        docx_art_res = client.get(
            f"/api/v1/market-bulletin/sessions/{session_id}/artifacts/{export_artifact_id}"
        )
        assert docx_art_res.status_code == 200
        assert docx_art_res.content == dl_res.content

        # Verify server-only article, prompt, revision, and report_blocks artifacts return 404!
        raw_evidence = runtime.repository.read(
            "evidence", sess_body["evidence_version_id"]
        )
        assert raw_evidence is not None
        article_art_ids = [
            src["article"]["artifact_id"]
            for out in raw_evidence["source_outcomes"]
            for src in out["sources"]
            if src.get("article")
        ]
        assert article_art_ids
        for forbidden_id in article_art_ids:
            assert (
                client.get(
                    f"/api/v1/market-bulletin/sessions/{session_id}/artifacts/{forbidden_id}"
                ).status_code
                == 404
            )

        raw_snap = runtime.repository.read("report_snapshots", snap_id)
        assert raw_snap is not None
        report_blocks_art_id = raw_snap["report_blocks"]["artifact_id"]
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/artifacts/{report_blocks_art_id}"
            ).status_code
            == 404
        )

        first_uid = plan_body["units"][0]["unit_id"]
        raw_unit = runtime.repository.read("units", first_uid)
        assert raw_unit is not None
        raw_rev = runtime.repository.read(
            "revisions", raw_unit["confirmed_revision_id"]
        )
        assert raw_rev is not None and raw_rev.get("document_artifact")
        assert (
            client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}/artifacts/{raw_rev['document_artifact']['artifact_id']}"
            ).status_code
            == 404
        )

    # Verify unified main.app gateway isolation (default disabled vs MB_ENABLED=true)
    monkeypatch.delenv("MB_ENABLED", raising=False)
    monkeypatch.delenv("MFI_ENABLED", raising=False)
    with TestClient(main.app) as root_client:
        cat = root_client.get("/").json()
        assert {s["id"] for s in cat["services"]} == {
            "market-monitor",
            "mfi-drafter",
            "seasonal-outlook",
        }
        mb_off = root_client.get("/api/v1/market-bulletin/sessions")
        assert mb_off.status_code == 503
        assert mb_off.json()["error"]["code"] == "market_bulletin_unavailable"

        mfi_off = root_client.get("/api/v1/mfi/sessions")
        assert mfi_off.status_code == 503
        assert mfi_off.json()["error"]["code"] == "mfi_unavailable"

    local_store = tmp_path / "unified_host_store"
    host_env = {
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(local_store),
        "FRONTEND_ORIGIN": origin,
        "MFI_ENABLED": "false",
        "MB_ENABLED": "true",
        "MFI_MODEL_PROVIDER": "",
    }
    isolated_host = FastAPI()
    configure_optional_mfi(isolated_host, host_env)
    configure_optional_hitl_service(
        isolated_host, market_bulletin_service_spec(), host_env, is_default=False
    )
    with TestClient(isolated_host) as enabled_client:
        mb_on = enabled_client.get("/api/v1/market-bulletin/sessions")
        assert mb_on.status_code == 200
        assert mb_on.json()["sessions"] == []
        assert (local_store / "market_bulletin" / "domain.sqlite").is_file()
        assert not (local_store / "domain.sqlite").exists()
        assert enabled_client.get("/api/v1/mfi/sessions").status_code == 503


def test_openapi_typescript_sync_inert_imports_and_architecture_guards(
    tmp_path: Path,
) -> None:
    """Verify offline OpenAPI check, TypeScript declaration sync, architecture boundaries, and inert imports."""
    assert check_architecture.check(ROOT) == []

    specs = registered_hitl_specs()
    assert list(specs.keys())[:2] == ["mfi", "market_bulletin"]
    assert specs["market_bulletin"].local_subdir == "market_bulletin"
    assert specs["market_bulletin"].allowed_http_methods == (
        "GET",
        "POST",
        "PUT",
        "DELETE",
    )

    export_check = subprocess.run(
        [sys.executable, str(ROOT / "scripts/export_contracts.py"), "--check"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )
    assert export_check.returncode == 0, export_check.stderr

    node_bin = shutil.which("node")
    if node_bin:
        ts_check = subprocess.run(
            [node_bin, "scripts/check-contracts.mjs"],
            cwd=ROOT / "frontend",
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        assert ts_check.returncode == 0, ts_check.stderr

    inert_script = """
import socket, sqlite3, threading
from pathlib import Path
from unittest.mock import patch
import dotenv

def forbidden(*args, **kwargs):
    raise AssertionError('Import triggered side effect')

with patch.object(Path, 'mkdir', forbidden), \
     patch.object(sqlite3, 'connect', forbidden), \
     patch.object(threading.Thread, 'start', forbidden), \
     patch.object(socket, 'getaddrinfo', forbidden), \
     patch.object(dotenv, 'load_dotenv', forbidden):
    from app.services.market_monitor.hitl import (
        report_models,
        report_docx,
        report_service,
        http,
    )
    from app.services.market_monitor.hitl.nodes import assemble_report
    from app.hitl_runtime import market_bulletin_service_spec
    spec = market_bulletin_service_spec()
    assert spec.service_id == 'market_bulletin'
"""
    inert_res = subprocess.run(
        [sys.executable, "-c", inert_script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(ROOT), "PYTHON_DOTENV_DISABLED": "1"},
        timeout=30,
        check=False,
    )
    assert inert_res.returncode == 0, inert_res.stderr
    assert list(tmp_path.iterdir()) == []


def test_failed_assemble_retry_required_and_corrupted_staged_export_job_renewal(
    tmp_path: Path,
) -> None:
    """Verify `assembly_retry_required` blocking reason and `report_job_id` renewal when staged export bytes are missing."""
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    model = RichMultilingualModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=model,
        subdir="mb_output_recovery",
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
    _drain_worker(executor)

    session = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
        ),
    )
    _confirm_all_active_units(runtime, executor, session_id)

    # Inject a transient failure on the first assemble handler execution
    real_assemble_handler = executor.handlers["assemble"]

    def failing_once(_ctx: Any) -> str:
        raise RuntimeError("transient_assembly_fault")

    executor.handlers["assemble"] = failing_once
    session = mb_service.read_session(runtime, session_id)
    asm_acc = mb_service.assemble_report(
        runtime,
        session_id,
        Command(request_id=uuid4(), expected_session_revision=session.revision),
    )
    _drain_worker(executor)
    executor.handlers["assemble"] = real_assemble_handler

    failed_asm = mb_service.read_operation(runtime, session_id, asm_acc.operation_id)
    assert failed_asm.status == "failed"
    status_after_fail = mb_service.get_reports(runtime, session_id)
    assert status_after_fail.eligible is False
    assert status_after_fail.blocking_reason == "assembly_retry_required"
    assert [op.operation_id for op in status_after_fail.retry_operations] == [
        asm_acc.operation_id
    ]

    session = mb_service.read_session(runtime, session_id)
    retried_asm = mb_service.retry_operation(
        runtime,
        session_id,
        asm_acc.operation_id,
        RetryOperationCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_operation_attempt=1,
        ),
    )
    _drain_worker(executor)
    assert (
        mb_service.read_operation(runtime, session_id, retried_asm.operation_id).status
        == "succeeded"
    )
    session = mb_service.read_session(runtime, session_id)
    assert session.status == SessionStatus.COMPLETED
    snapshot_id = session.current_report_snapshot_id
    assert snapshot_id is not None

    # Simulate a crash after staging `report_export_bytes` where the underlying blob is missing on disk
    real_export_handler = executor.handlers["export"]

    def crash_after_staging(ctx: Any) -> str:
        op_raw = runtime.repository.read("operations", ctx.operation_id)
        assert op_raw is not None
        temp_ref = runtime.artifacts.put_immutable(b"corruptable-docx-bytes", "application/vnd.openxmlformats-officedocument.wordprocessingml.document")
        ctx.publish(
            lambda tx, _op, _sess: tx.put(
                "report_export_bytes",
                op_raw["report_job_id"],
                {
                    "schema_version": "1",
                    "export_id": op_raw["report_job_id"],
                    "session_id": str(session_id),
                    "snapshot_id": str(snapshot_id),
                    "operation_id": str(ctx.operation_id),
                    "artifact": temp_ref.model_dump(mode="json"),
                    "filename": f"market-bulletin-v1-{snapshot_id}.docx",
                    "created_at": "2026-04-01T00:00:00Z",
                },
                immutable=True,
            )
        )
        # Remove the blob file to simulate storage corruption/unreadable staged artifact
        assert isinstance(runtime.artifacts, LocalArtifacts)
        runtime.artifacts.path(temp_ref.artifact_id).unlink()
        raise RuntimeError("export_crash_after_staging")

    executor.handlers["export"] = crash_after_staging
    exp_acc = mb_service.export_report(
        runtime,
        session_id,
        ExportRequestCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            report_snapshot_id=snapshot_id,
        ),
    )
    _drain_worker(executor)
    executor.handlers["export"] = real_export_handler

    old_exp = mb_service.read_operation(runtime, session_id, exp_acc.operation_id)
    assert old_exp.status == "failed"

    session = mb_service.read_session(runtime, session_id)
    retried_exp = mb_service.retry_operation(
        runtime,
        session_id,
        exp_acc.operation_id,
        RetryOperationCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_operation_attempt=1,
        ),
    )
    renewed_op = mb_service.read_operation(
        runtime, session_id, retried_exp.operation_id
    )
    # Staged artifact failed verification, so report_job_id was renewed to retried_exp.operation_id!
    assert renewed_op.report_job_id == retried_exp.operation_id
    assert renewed_op.report_job_id != old_exp.report_job_id

    _drain_worker(executor)
    assert (
        mb_service.read_operation(runtime, session_id, retried_exp.operation_id).status
        == "succeeded"
    )
    reports_final = mb_service.get_reports(runtime, session_id)
    assert len(reports_final.outputs[0].exports) == 1

