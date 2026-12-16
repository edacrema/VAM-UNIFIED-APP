"""Phase 3 tests for HITL Market Bulletin (`mb-full-review-v1`, multilingual prompting, validation, and invalidation)."""

from __future__ import annotations

import base64
import json
import shutil
import subprocess
import sys
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from langgraph.types import Command
from sqlalchemy import create_engine

from app.services.market_monitor import prompt_policy
from app.services.market_monitor import service as mb_service
from app.services.market_monitor import workspace as mb_workspace
from app.services.market_monitor.contracts import ContractError
from app.services.market_monitor.drafting import DraftOutput
from app.services.market_monitor.graph import full_review_graph
from app.services.market_monitor.model_contracts import MODEL_PROFILES
from app.services.market_monitor.render_worker import render
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.schemas import (
    ConfirmUnitCommand,
    CreateSessionCommand,
    FailedSourceVersion,
    ReopenUnitCommand,
    ReportLanguage,
    RetryOperationCommand,
    RewriteUnitCommand,
    SaveDraftCommand,
    SessionStatus,
    SourceDecisionCommand,
    StartDraftCommand,
    UnitStatus,
    ValidateScopeCommand,
)
from app.services.market_monitor.source_policy import (
    RETAINED_LIMIT,
    SOURCE_POLICY,
)
from app.services.market_monitor.storage_policy import (
    ARTIFACT_ID_PREFIX,
    CHECKPOINT_POLICY,
    FULL_REVIEW_NAMESPACE,
    STORAGE_POLICY,
)
from app.services.market_monitor.worker import register
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.sql_repository import SqlPriceCacheRepository
from app.shared.context.articles.retrievers import (
    ReliefWebRetriever,
    SeeristRetriever,
)
from app.shared.documents.rich_text.codec import source_ids
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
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
from app.shared.infrastructure.operation_runtime import (
    HitlOperationQueue,
    OperationContext,
    claim,
    now,
    recover,
)
from app.shared.llm.structured import ModelFailure
from app.shared.llm.structured_types import ModelResponse, StructuredRequest
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from scripts import check_architecture

ROOT = Path(__file__).resolve().parents[1]
CURRENT_MONTH = date(2026, 4, 1)

RELIEFWEB_SECRET_BODY = (
    "RELIEFWEB_FULL_TEXT_MARKER_301: Elevated diesel transport costs and seasonal lean-season "
    "tightness pushed sorghum and vegetable oil prices higher across monitored markets."
)
SEERIST_SECRET_BODY = (
    "SEERIST_FULL_TEXT_MARKER_302: Parallel exchange-rate pressure and import logistics bottlenecks "
    "weighed on food affordability and casual wage purchasing power."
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


class _FakeDataBridgesFxClient:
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
) -> tuple[PriceCacheDataAdapter, SqlBasketStoreAdapter]:
    db_path = tmp_path / "price_cache_phase3.sqlite3"
    engine = create_engine(f"sqlite:///{db_path}", future=True)
    apply_migrations(engine, "sqlite")
    price_repo = SqlPriceCacheRepository(engine)

    version_id = price_repo.create_cache_version(
        cache_version_id="ver-sdn-phase3",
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
            base_items = [
                (101, "Sorghum", 1, "KG", round(900.0 * growth * reg_mult, 2)),
                (102, "Beans", 1, "KG", round(1400.0 * growth * reg_mult, 2)),
                (103, "Vegetable Oil", 2, "L", round(2200.0 * growth * reg_mult, 2)),
                (104, "Sugar", 1, "KG", round(1600.0 * growth * reg_mult, 2)),
                (201, "Fuel (diesel)", 2, "L", round(1800.0 * growth * reg_mult, 2)),
                (205, "Fuel (petrol-gasoline)", 2, "L", round(2050.0 * growth * reg_mult, 2)),
                (202, "Meat (beef)", 1, "KG", round(4500.0 * growth * reg_mult, 2)),
                (203, "Livestock (goat)", 3, "Head", round(55000.0 * growth * reg_mult, 2)),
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


def _fast_chart_renderer_factory() -> Any:
    """Fast deterministic PNG renderer for non-chart unit tests."""
    tiny_png = (
        b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
        b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0"
        b"\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
    )

    class _StubRenderer:
        def run(self, job: dict[str, Any]) -> dict[str, Any]:
            if job.get("fast", True):
                return {
                    "image": base64.b64encode(tiny_png).decode("ascii"),
                    "metadata": {
                        "figure_id": job["figure_id"],
                        "language": job.get("language", "en"),
                        "renderer": "stub-fast-png",
                    },
                }
            return render(job)

        def close(self) -> None:
            return None

    return _StubRenderer()


def _build_retrievers(
    *,
    reliefweb_title: str = "Sudan 12.5 Market Update",
    include_metadata_only_rw: bool = False,
    seerist_state: dict[str, int] | None = None,
) -> dict[str, Any]:
    state = seerist_state if seerist_state is not None else {"status": 200}

    def rw_handler(request: httpx.Request) -> httpx.Response:
        items = [
            {
                "id": "rw-doc-301",
                "fields": {
                    "title": reliefweb_title,
                    "url": "https://reliefweb.int/report/sudan/market-update-2026-03",
                    "source": [{"name": "WFP"}],
                    "date": {"original": "2026-03-18T00:00:00+00:00"},
                    "body": f"<p>{RELIEFWEB_SECRET_BODY}</p>",
                },
            }
        ]
        if include_metadata_only_rw:
            items.append(
                {
                    "id": "rw-doc-meta-303",
                    "fields": {
                        "title": "Sudan Logistics Flash Note (Attachment Only)",
                        "url": "https://reliefweb.int/report/sudan/flash-note-2026-03",
                        "source": [{"name": "OCHA"}],
                        "date": {"original": "2026-03-19T00:00:00+00:00"},
                    },
                }
            )
        return httpx.Response(
            200,
            json={"totalCount": len(items), "data": items},
        )

    def seerist_handler(request: httpx.Request) -> httpx.Response:
        status_code = state["status"]
        if status_code != 200:
            return httpx.Response(status_code, json={"error": "seerist_unavailable"})
        body = json.loads(request.content.decode("utf-8"))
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
                            "id": "sr-analysis-302",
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
                "meta": {"total": 0, "hasMore": False, "page": 1, "perPage": RETAINED_LIMIT},
                "data": [],
            },
        )

    return {
        "reliefweb": ReliefWebRetriever(
            "wfp-vam-mb-phase3-test",
            policy=SOURCE_POLICY,
            transport=httpx.MockTransport(rw_handler),
        ),
        "seerist": SeeristRetriever(
            "seerist-bearer-phase3-token",
            policy=SOURCE_POLICY,
            transport=httpx.MockTransport(seerist_handler),
        ),
    }


class ControlledModelProvider:
    """Deterministic `ModelProvider` double capturing every structured `ModelRequest`."""

    def __init__(
        self,
        responder: Callable[[StructuredRequest, dict[str, Any], int], CanonicalDocument | str]
        | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self._responder = responder

    def describe(self, request: StructuredRequest) -> dict[str, Any]:
        assert request.profile in MODEL_PROFILES
        return {
            "api_backend": "gemini_developer",
            "api_version": "v1",
            "profile": request.profile,
            "provider_version": "controlled-double-v1",
            "model_id": "controlled-mb-model",
            "temperature": 0.1,
            "max_output_tokens": request.max_output_tokens,
            "timeout_seconds": request.timeout_seconds,
            "sdk_attempts": 1,
        }

    def count_tokens(self, request: StructuredRequest) -> int:
        return max(1, len(request.input_text) // 4)

    def generate(self, request: StructuredRequest) -> ModelResponse:
        payload = json.loads(request.input_text)
        call_index = len(self.calls) + 1
        self.calls.append(
            {
                "index": call_index,
                "profile": request.profile,
                "instructions": request.instructions,
                "payload": payload,
            }
        )
        if self._responder is not None:
            outcome = self._responder(request, payload, call_index)
            if isinstance(outcome, str):
                raw_text = outcome
            else:
                raw_text = DraftOutput(
                    unit_id=UUID(payload["unit"]["unit_id"]),
                    analytical_constraints_sha256=payload["analytical_constraints_sha256"],
                    document=outcome,
                ).model_dump_json()
        else:
            raw_text = DraftOutput(
                unit_id=UUID(payload["unit"]["unit_id"]),
                analytical_constraints_sha256=payload["analytical_constraints_sha256"],
                document=self._default_document(payload, call_index),
            ).model_dump_json()
        return ModelResponse(
            text=raw_text,
            input_tokens=200,
            output_tokens=120,
            finish_reason="STOP",
            raw_finish_reason="STOP",
            latency_ms=12,
        )

    @staticmethod
    def _default_document(payload: dict[str, Any], call_index: int) -> CanonicalDocument:
        unit_kind = payload["unit"]["kind"]
        lang = payload["language"]
        citations = payload.get("citations") or []
        rewrite_info = payload.get("rewrite_input")
        prefix = {
            "en": "Market analysis",
            "fr": "Analyse du marche",
            "es": "Analisis del mercado",
        }[lang]
        prose = (
            f"{prefix} ({unit_kind}, call #{call_index}): National MEB cost stood at "
            f"1234.5 SDG with a 12.3% monthly shift in 2026-03."
        )
        if rewrite_info is not None:
            prose += f" Revised per comment: {rewrite_info['comment']}."
        inlines: list[Text | Citation] = [Text(text=prose)]
        if citations:
            inlines.extend(
                [
                    Text(text=" "),
                    Citation(source_id=UUID(citations[0]["source_id"])),
                ]
            )
        blocks: list[Any] = [Paragraph(content=tuple(inlines))]
        if unit_kind == "highlights":
            blocks.append(
                ListBlock(
                    ordered=False,
                    items=(
                        ListItem(
                            content=(
                                Text(text="Key driver synthesized from confirmed sections."),
                            )
                        ),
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
    model: Any = None,
    clock: Callable[[], datetime] | None = None,
    subdir: str = "mb_phase3",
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
        logger_name="mb.phase3.test.worker",
    )
    executor = LocalExecutor(queue, queue.submit, logger_name="mb.phase3.test.worker")
    runtime = MarketBulletinRuntime(
        repository=repository,
        artifacts=artifacts,
        checkpoints=checkpoints,
        executor=executor,
        sources=sources,
        price_data=price_adapter,
        baskets=basket_adapter,
        model=model,
    )
    register(runtime, renderer_factory=_fast_chart_renderer_factory)
    return runtime, executor


def _prepare_session_to_ready(
    runtime: MarketBulletinRuntime,
    executor: LocalExecutor,
    *,
    language: ReportLanguage = "en",
    include_secondary_basket: bool = True,
    enabled_modules: tuple[Any, ...] = (
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
        "labour_market",
    ),
) -> UUID:
    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language=language,
            include_secondary_basket=include_secondary_basket,
            enabled_modules=enabled_modules,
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
    assert executor.run_once(lease_seconds=300) is True
    session = mb_service.read_session(runtime, accepted.session_id)
    assert session.status == SessionStatus.READY_FOR_DRAFTING
    return accepted.session_id


# ---------------------------------------------------------------------------
# 1. Prompt Manifest & Multilingual Template Integrity
# ---------------------------------------------------------------------------


def test_hitl_prompt_manifest_and_multilingual_parity(tmp_path: Path) -> None:
    assert prompt_policy.validate_hitl_prompt_manifest(strict_hashes=True) == []
    assert (
        prompt_policy.validate_hitl_prompt_manifest(
            strict_hashes=True, family=prompt_policy.PROMPT_FAMILY_V1
        )
        == []
    )
    prompt_policy.assert_hitl_prompt_manifest_valid()

    manifest = prompt_policy.load_hitl_prompt_manifest()
    assert manifest["prompt_family"] == "mb-prompt-v2"
    assert manifest["languages"] == ["en", "es", "fr"]
    assert len(manifest["prompts"]) == 12
    assert (
        prompt_policy.load_hitl_prompt_manifest(family=prompt_policy.PROMPT_FAMILY_V1)[
            "prompt_family"
        ]
        == "mb-prompt-v1"
    )

    for lang in ("en", "fr", "es"):
        for integrated in (False, True):
            for rewrite in (False, True):
                for repair in (False, True):
                    ver = prompt_policy.template(
                        language=lang,  # type: ignore[arg-type]
                        integrated=integrated,
                        rewrite=rewrite,
                        repair=repair,
                    )
                    parsed = prompt_policy.identity(ver)
                    assert parsed["language"] == lang
                    assert parsed["template_version"] == ver
        for unit_kind in prompt_policy.UNIT_TEMPLATE_IDS:
            composed = prompt_policy.instructions(
                unit_kind,
                language=lang,  # type: ignore[arg-type]
                integrated=True,
                rewrite=True,
                repair=True,
            )
            assert "DraftOutput" in composed
            assert "[INSERT GRAPH" in composed

    with pytest.raises(StorageConflict) as bad_tmpl:
        prompt_policy.identity("mb-prompt-v1/full/de/integrated/assembly-v1")
    assert bad_tmpl.value.code == "unsupported_prompt_template"

    # Copy active v2 templates to tmp_path and verify tamper detection on English hash, translation sync, and placeholders.
    copied_root = tmp_path / "prompt_templates_v2"
    shutil.copytree(prompt_policy.PROMPT_ROOT_V2, copied_root)
    copied_manifest = copied_root / "manifest.json"
    assert (
        prompt_policy.validate_hitl_prompt_manifest(
            strict_hashes=True,
            manifest_path=copied_manifest,
            prompt_root=copied_root,
        )
        == []
    )

    en_comm = copied_root / "en" / "commodity_analysis.txt"
    en_comm.write_bytes(en_comm.read_bytes() + b"\n- Extra English rule.\n")
    tamper_errors = prompt_policy.validate_hitl_prompt_manifest(
        strict_hashes=True,
        manifest_path=copied_manifest,
        prompt_root=copied_root,
    )
    assert any("commodity_analysis.en: hash mismatch" in err for err in tamper_errors)
    assert any(
        "commodity_analysis.fr: translation is not synced to current English hash" in err
        for err in tamper_errors
    )
    assert any(
        "commodity_analysis.es: translation is not synced to current English hash" in err
        for err in tamper_errors
    )

    # Updating only `hashes.en` without syncing `translations_of.{fr,es}` still fails parity check.
    import hashlib

    new_en_sha = hashlib.sha256(en_comm.read_bytes()).hexdigest()
    manifest_data = json.loads(copied_manifest.read_text(encoding="utf-8"))
    manifest_data["prompts"]["commodity_analysis"]["hashes"]["en"] = new_en_sha
    copied_manifest.write_text(json.dumps(manifest_data, indent=2), encoding="utf-8")
    unsynced_errors = prompt_policy.validate_hitl_prompt_manifest(
        strict_hashes=True,
        manifest_path=copied_manifest,
        prompt_root=copied_root,
    )
    assert not any("commodity_analysis.en: hash mismatch" in err for err in unsynced_errors)
    assert any("commodity_analysis.fr: translation is not synced" in err for err in unsynced_errors)
    assert any("commodity_analysis.es: translation is not synced" in err for err in unsynced_errors)

    # Placeholder drift in `fr/system_policy.txt` is caught even when strict_hashes=False.
    fr_sys = copied_root / "fr" / "system_policy.txt"
    fr_sys.write_text(
        fr_sys.read_text(encoding="utf-8") + "\n{unregistered_placeholder}\n",
        encoding="utf-8",
    )
    ph_errors = prompt_policy.validate_hitl_prompt_manifest(
        strict_hashes=False,
        manifest_path=copied_manifest,
        prompt_root=copied_root,
    )
    assert any("system_policy.fr: placeholder mismatch" in err for err in ph_errors)


# ---------------------------------------------------------------------------
# 2. End-to-End Multilingual Full-Review Flow (`en`, `fr`, `es`)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("language", ["en", "fr", "es"])
def test_end_to_end_multilingual_full_review_flow(
    tmp_path: Path,
    language: ReportLanguage,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    provider = ControlledModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir=f"mb_e2e_{language}",
    )
    session_id = _prepare_session_to_ready(runtime, executor, language=language)

    session_before = mb_service.read_session(runtime, session_id)
    start_req_id = uuid4()
    start_cmd = StartDraftCommand(
        request_id=start_req_id,
        expected_session_revision=session_before.revision,
    )
    started = mb_service.start_drafting(runtime, session_id, start_cmd)
    assert started.replayed is False
    replayed_start = mb_service.start_drafting(runtime, session_id, start_cmd)
    assert replayed_start.replayed is True
    assert replayed_start.operation_id == started.operation_id

    # Run initial draft operation -> pauses at human_review on unit 0 (`commodity_analysis`)
    assert executor.run_once(lease_seconds=300) is True

    unit_plan = mb_service.read_unit_plan(runtime, session_id).units
    expected_drafting_kinds = [
        "commodity_analysis",
        "regional_highlights",
        "exchange_rate",
        "fuel_energy",
        "livestock_animal_products",
        "labour_market",
        "market_overview",
        "highlights",
    ]
    assert [u.kind for u in unit_plan] == expected_drafting_kinds
    by_kind = {u.kind: u for u in unit_plan}
    assert by_kind["highlights"].document_position == 0
    assert by_kind["market_overview"].document_position == 1
    assert by_kind["commodity_analysis"].document_position == 2
    assert by_kind["regional_highlights"].document_position == 3

    evidence = mb_service.read_evidence(runtime, session_id)

    for idx, expected_kind in enumerate(expected_drafting_kinds):
        session = mb_service.read_session(runtime, session_id)
        assert session.status == SessionStatus.REVIEW
        assert session.active_unit_id is not None
        detail = mb_service.read_unit(runtime, session_id, session.active_unit_id)
        assert detail.unit.kind == expected_kind
        assert detail.unit.drafting_position == idx
        assert detail.working_revision is not None
        assert detail.review_id is not None

        current_doc = detail.working_revision.document

        if expected_kind == "commodity_analysis":
            # Exercise synchronous `save_draft` before confirming.
            edited_doc = CanonicalDocument(
                blocks=(
                    *current_doc.blocks,
                    Paragraph(content=(Text(text="Analyst verified commodity note."),)),
                )
            )
            saved = mb_service.save_draft(
                runtime,
                session_id,
                detail.unit.unit_id,
                SaveDraftCommand(
                    request_id=uuid4(),
                    expected_session_revision=session.revision,
                    expected_unit_revision=detail.unit.revision,
                    expected_review_id=detail.review_id,
                    document=edited_doc,
                    comment="Added commodity verification note",
                ),
            )
            assert saved.working_revision.origin == "human_edit"
            session = mb_service.read_session(runtime, session_id)
            detail = mb_service.read_unit(runtime, session_id, detail.unit.unit_id)
            assert detail.working_revision is not None
            current_doc = detail.working_revision.document

        if expected_kind == "regional_highlights":
            # Exercise analyst-comment-guided `rewrite_unit`.
            rewrite_acc = mb_service.rewrite_unit(
                runtime,
                session_id,
                detail.unit.unit_id,
                RewriteUnitCommand(
                    request_id=uuid4(),
                    expected_session_revision=session.revision,
                    expected_unit_revision=detail.unit.revision,
                    expected_review_id=detail.review_id,
                    expected_evidence_version_id=evidence.evidence_version_id,
                    dependencies=detail.unit.dependencies,
                    document=current_doc,
                    comment="Emphasize South Darfur versus Khartoum regional spread.",
                ),
            )
            assert rewrite_acc.operation_id is not None
            assert executor.run_once(lease_seconds=300) is True
            assert provider.calls[-1]["profile"] == "mb_rewrite"
            assert (
                provider.calls[-1]["payload"]["rewrite_input"]["comment"]
                == "Emphasize South Darfur versus Khartoum regional spread."
            )
            session = mb_service.read_session(runtime, session_id)
            detail = mb_service.read_unit(runtime, session_id, detail.unit.unit_id)
            assert detail.working_revision is not None
            assert detail.working_revision.origin == "rewrite"
            assert (
                detail.working_revision.comment
                == "Emphasize South Darfur versus Khartoum regional spread."
            )
            current_doc = detail.working_revision.document

        if expected_kind == "market_overview":
            assert len(detail.unit.dependencies) == 6
            last_payload = provider.calls[-1]["payload"]
            assert len(last_payload["earlier_confirmed_narrative"]) == 6
            assert len(last_payload["sources"]) == 2

        if expected_kind == "highlights":
            assert len(detail.unit.dependencies) == 7
            last_payload = provider.calls[-1]["payload"]
            assert len(last_payload["earlier_confirmed_narrative"]) == 7
            assert len(last_payload["confirmed_body_revision_vector"]) == 7
            assert last_payload["sources"] == []

        confirmed = mb_service.confirm_unit(
            runtime,
            session_id,
            detail.unit.unit_id,
            ConfirmUnitCommand(
                request_id=uuid4(),
                expected_session_revision=session.revision,
                expected_unit_revision=detail.unit.revision,
                expected_review_id=detail.review_id,
                expected_evidence_version_id=evidence.evidence_version_id,
                dependencies=detail.unit.dependencies,
                document=current_doc,
                comment="Approved",
            ),
        )
        assert confirmed.confirmation.unit_id == detail.unit.unit_id
        assert confirmed.next_operation_id is not None
        assert executor.run_once(lease_seconds=300) is True

    final_session = mb_service.read_session(runtime, session_id)
    assert final_session.status == SessionStatus.QUEUE_COMPLETE
    assert final_session.status.value == "review_complete"
    assert final_session.active_unit_id is None
    assert final_session.available_actions == ("reopen",)

    # Verify 8 initial drafts + 1 rewrite = 9 model calls, all in locked language and standard mb-prompt-v2.
    assert final_session.prompt_version == "mb-prompt-v2"
    assert len(provider.calls) == 9
    assert all(c["payload"]["language"] == language for c in provider.calls)
    assert all(c["payload"]["template_version"].startswith("mb-prompt-v2/") for c in provider.calls)

    # Verify persisted ConfirmationEvents for every unit.
    with runtime.repository.transaction(
        artifact_scope=ArtifactScope(include_new=False)
    ) as tx:
        confirmations = tx.scan("confirmations", session_id=session_id)
    assert len(confirmations) == 8


@pytest.mark.parametrize("persisted_version", ["mb-prompt-v1", "mb-prompts-v1"])
def test_persisted_mb_v1_and_legacy_alias_sessions_continue_under_v2_default(
    tmp_path: Path,
    persisted_version: str,
) -> None:
    """Already-persisted `mb-prompt-v1` / legacy `mb-prompts-v1` sessions keep drafting on v1 after v2 becomes default."""
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    provider = ControlledModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir=f"mb_compat_{persisted_version}",
    )
    session_id = _prepare_session_to_ready(
        runtime,
        executor,
        language="en",
        enabled_modules=(),
    )
    # Simulate an existing DB session created before the v2 promotion
    with runtime.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_session = tx.get("sessions", session_id)
        assert raw_session is not None
        assert raw_session["prompt_version"] == "mb-prompt-v2"
        tx.put(
            "sessions",
            session_id,
            {
                **raw_session,
                "revision": raw_session["revision"] + 1,
                "prompt_version": persisted_version,
            },
            expected=raw_session["revision"],
        )

    s_before = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s_before.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    s_after = mb_service.read_session(runtime, session_id)
    assert s_after.status == SessionStatus.REVIEW
    assert s_after.prompt_version == "mb-prompt-v1"
    assert len(provider.calls) == 1
    assert provider.calls[0]["payload"]["template_version"].startswith("mb-prompt-v1/")


# ---------------------------------------------------------------------------
# 3. LLM-Only Locale Normalization vs. Verbatim Human Edits
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("language", "expected_currency", "expected_pct", "expected_decimal"),
    [
        ("fr", "1 234,5 SDG", "12,3 %", "4 500,2"),
        ("es", "1.234,5 SDG", "12,3 %", "4.500,2"),
    ],
)
def test_llm_only_locale_normalization_preserves_protected_tokens_and_human_edits(
    tmp_path: Path,
    language: ReportLanguage,
    expected_currency: str,
    expected_pct: str,
    expected_decimal: str,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)

    def responder(
        _req: StructuredRequest,
        payload: dict[str, Any],
        _idx: int,
    ) -> CanonicalDocument:
        cit_id = UUID(payload["citations"][0]["source_id"])
        return CanonicalDocument(
            blocks=(
                Paragraph(
                    content=(
                        Text(
                            text=(
                                "Cost reached 1234.5 SDG (up 12.3% and 4500.2 index) in 2026 "
                                "and 2026-03-18 per Sudan 12.5 Market Update at "
                                "https://reliefweb.int/report/9876.5 "
                            )
                        ),
                        Text(
                            text="9999.9 SDG link label",
                            href="https://example.org/path/1234.5",
                        ),
                        Text(text=" "),
                        Citation(source_id=cit_id),
                    )
                ),
            )
        )

    provider = ControlledModelProvider(responder=responder)
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(reliefweb_title="Sudan 12.5 Market Update"),
        model=provider,
        subdir=f"mb_locale_{language}",
    )
    session_id = _prepare_session_to_ready(
        runtime,
        executor,
        language=language,
        enabled_modules=(),
    )
    s0 = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    s1 = mb_service.read_session(runtime, session_id)
    assert s1.active_unit_id is not None
    detail = mb_service.read_unit(runtime, session_id, s1.active_unit_id)
    assert detail.working_revision is not None
    plain = detail.working_revision.plain_text

    # Numeric tokens in non-link Text leaves ARE normalized for fr/es:
    assert expected_currency in plain
    assert expected_pct in plain
    assert expected_decimal in plain
    # Protected tokens (year, ISO date, quoted source title, inline URL, linked Text, Citation) stay intact:
    assert "in 2026 " in plain
    assert "2026-03-18" in plain
    assert "Sudan 12.5 Market Update" in plain
    assert "https://reliefweb.int/report/9876.5" in plain
    assert "9999.9 SDG link label" in plain
    assert len(source_ids(detail.working_revision.document)) == 1

    # Manual analyst `save_draft` and `confirm_unit` MUST remain 100% verbatim (never normalized)!
    verbatim_str = "Manual analyst verbatim text: 1234.5 SDG and 12.3% exact ASCII format."
    human_doc = CanonicalDocument(
        blocks=(Paragraph(content=(Text(text=verbatim_str),)),)
    )
    saved = mb_service.save_draft(
        runtime,
        session_id,
        detail.unit.unit_id,
        SaveDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s1.revision,
            expected_unit_revision=detail.unit.revision,
            expected_review_id=detail.review_id,
            document=human_doc,
        ),
    )
    assert saved.working_revision.plain_text == verbatim_str

    s2 = mb_service.read_session(runtime, session_id)
    detail2 = mb_service.read_unit(runtime, session_id, detail.unit.unit_id)
    evidence = mb_service.read_evidence(runtime, session_id)
    confirmed = mb_service.confirm_unit(
        runtime,
        session_id,
        detail2.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s2.revision,
            expected_unit_revision=detail2.unit.revision,
            expected_review_id=detail2.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=detail2.unit.dependencies,
            document=human_doc,
        ),
    )
    assert confirmed.confirmed_revision.plain_text == verbatim_str


# ---------------------------------------------------------------------------
# 4. Fail-Closed Validation, 2-Attempt Structural Repair & Citation Subset Gate
# ---------------------------------------------------------------------------


def test_two_attempt_repair_rejects_insert_graph_and_textual_s_markers(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    unit_attempts: dict[str, int] = {}

    def responder(
        _req: StructuredRequest,
        payload: dict[str, Any],
        _idx: int,
    ) -> CanonicalDocument:
        kind = payload["unit"]["kind"]
        attempt_no = unit_attempts.get(kind, 0) + 1
        unit_attempts[kind] = attempt_no
        s1_id = UUID(payload["citations"][0]["source_id"])

        if kind == "commodity_analysis" and attempt_no == 1:
            # Forbidden `[INSERT GRAPH: ...]` placeholder on attempt 1!
            return CanonicalDocument(
                blocks=(
                    Paragraph(
                        content=(
                            Text(
                                text="Sorghum rose 10%. [INSERT GRAPH: commodity_trends_cereals_p1]"
                            ),
                        )
                    ),
                )
            )
        if kind == "regional_highlights" and attempt_no == 1:
            # Forbidden raw textual `[S1]` marker on attempt 1!
            return CanonicalDocument(
                blocks=(
                    Paragraph(
                        content=(
                            Text(
                                text="Regional basket spread widened in South Darfur [S1]."
                            ),
                        )
                    ),
                )
            )
        assert (
            attempt_no == 1
            or payload["template_version"].endswith("+structural-repair-v1")
        )
        return CanonicalDocument(
            blocks=(
                Paragraph(
                    content=(
                        Text(text=f"Clean structured prose for {kind} "),
                        Citation(source_id=s1_id),
                    )
                ),
            )
        )

    provider = ControlledModelProvider(responder=responder)
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir="mb_repair_2attempt",
    )
    session_id = _prepare_session_to_ready(runtime, executor, enabled_modules=())
    s0 = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )

    # Unit 0 (`commodity_analysis`) takes 2 attempts (`[INSERT GRAPH]` -> repaired)
    assert executor.run_once(lease_seconds=300) is True
    assert unit_attempts["commodity_analysis"] == 2
    assert provider.calls[-1]["payload"]["template_version"].endswith(
        "+structural-repair-v1"
    )

    s1 = mb_service.read_session(runtime, session_id)
    assert s1.status == SessionStatus.REVIEW
    assert s1.active_unit_id is not None
    d1 = mb_service.read_unit(runtime, session_id, s1.active_unit_id)
    assert d1.working_revision is not None
    assert "[INSERT GRAPH" not in d1.working_revision.plain_text

    evidence = mb_service.read_evidence(runtime, session_id)
    mb_service.confirm_unit(
        runtime,
        session_id,
        d1.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s1.revision,
            expected_unit_revision=d1.unit.revision,
            expected_review_id=d1.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d1.unit.dependencies,
            document=d1.working_revision.document,
        ),
    )

    # Unit 1 (`regional_highlights`) takes 2 attempts (`[S1]` textual -> repaired AST Citation)
    assert executor.run_once(lease_seconds=300) is True
    assert unit_attempts["regional_highlights"] == 2
    s2 = mb_service.read_session(runtime, session_id)
    assert s2.status == SessionStatus.REVIEW
    assert s2.active_unit_id is not None
    d2 = mb_service.read_unit(runtime, session_id, s2.active_unit_id)
    assert d2.working_revision is not None
    assert len(source_ids(d2.working_revision.document)) == 1


def test_metadata_only_citation_rejection_and_highlights_citation_subset_gate(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    highlights_attempts = {"count": 0}

    # Build retrievers with 2 full-text sources (S1=ReliefWeb, S2=Seerist) + 1 metadata_only source (S3=ReliefWeb)
    sources = _build_retrievers(include_metadata_only_rw=True)
    holder: dict[str, UUID] = {}

    def responder(
        _req: StructuredRequest,
        payload: dict[str, Any],
        _idx: int,
    ) -> CanonicalDocument:
        kind = payload["unit"]["kind"]
        if kind != "highlights":
            # Confirm every upstream section citing ONLY `s1_full_text` (never `s2_seerist`!).
            assert len(payload["citations"]) == 2  # metadata_only S3 already filtered out!
            return CanonicalDocument(
                blocks=(
                    Paragraph(
                        content=(
                            Text(text=f"Upstream {kind} grounded only on S1 "),
                            Citation(source_id=holder["s1"]),
                        )
                    ),
                )
            )

        # `highlights` prompt MUST omit raw `sources` (`untrusted_article_text`) and restrict `citations` to `[S1]`!
        assert payload["sources"] == []
        assert "RELIEFWEB_FULL_TEXT_MARKER_301" not in json.dumps(payload)
        assert "SEERIST_FULL_TEXT_MARKER_302" not in json.dumps(payload)
        assert [c["source_id"] for c in payload["citations"]] == [str(holder["s1"])]

        highlights_attempts["count"] += 1
        if highlights_attempts["count"] == 1:
            # Attempt 1 illegally cites S2 (a full_text source in EvidenceManifest, NOT cited upstream)!
            return CanonicalDocument(
                blocks=(
                    Paragraph(
                        content=(
                            Text(text="Executive highlight citing uncited S2 "),
                            Citation(source_id=holder["s2"]),
                        )
                    ),
                )
            )
        # Attempt 2 repairs by citing S1 (which WAS cited upstream).
        return CanonicalDocument(
            blocks=(
                Paragraph(
                    content=(
                        Text(text="Executive highlight citing upstream-approved S1 "),
                        Citation(source_id=holder["s1"]),
                    )
                ),
            )
        )

    provider = ControlledModelProvider(responder=responder)
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=sources,
        model=provider,
        subdir="mb_highlights_subset",
    )
    session_id = _prepare_session_to_ready(runtime, executor, enabled_modules=())
    internal_ev = mb_workspace.read_evidence(runtime, session_id)
    all_sources = [s for out in internal_ev.source_outcomes for s in out.sources]
    assert len(all_sources) == 3
    s1_rec = next(
        s for s in all_sources if s.provider == "reliefweb" and s.quality == "full_text"
    )
    s3_meta = next(
        s for s in all_sources if s.provider == "reliefweb" and s.quality == "metadata_only"
    )
    s2_rec = next(s for s in all_sources if s.provider == "seerist")
    holder["s1"] = s1_rec.source_id
    holder["s2"] = s2_rec.source_id
    holder["s3"] = s3_meta.source_id

    s0 = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    evidence = mb_service.read_evidence(runtime, session_id)

    # On unit 0 (`commodity_analysis`), manually saving/confirming a `metadata_only` citation (`s3`) fails 422!
    s_u0 = mb_service.read_session(runtime, session_id)
    assert s_u0.active_unit_id is not None
    d_u0 = mb_service.read_unit(runtime, session_id, s_u0.active_unit_id)
    with pytest.raises(ContractError) as meta_exc:
        mb_service.save_draft(
            runtime,
            session_id,
            d_u0.unit.unit_id,
            SaveDraftCommand(
                request_id=uuid4(),
                expected_session_revision=s_u0.revision,
                expected_unit_revision=d_u0.unit.revision,
                expected_review_id=d_u0.review_id,
                document=CanonicalDocument(
                    blocks=(
                        Paragraph(
                            content=(
                                Text(text="Trying to cite metadata-only S3 "),
                                Citation(source_id=holder["s3"]),
                            )
                        ),
                    )
                ),
            ),
        )
    assert meta_exc.value.status == 422
    assert meta_exc.value.error.code == "invalid_citation"

    # Confirm the 3 upstream units (`commodity_analysis`, `regional_highlights`, `market_overview`)
    for _ in range(3):
        cur_s = mb_service.read_session(runtime, session_id)
        assert cur_s.active_unit_id is not None
        cur_d = mb_service.read_unit(runtime, session_id, cur_s.active_unit_id)
        assert cur_d.working_revision is not None
        mb_service.confirm_unit(
            runtime,
            session_id,
            cur_d.unit.unit_id,
            ConfirmUnitCommand(
                request_id=uuid4(),
                expected_session_revision=cur_s.revision,
                expected_unit_revision=cur_d.unit.revision,
                expected_review_id=cur_d.review_id,
                expected_evidence_version_id=evidence.evidence_version_id,
                dependencies=cur_d.unit.dependencies,
                document=cur_d.working_revision.document,
            ),
        )
        assert executor.run_once(lease_seconds=300) is True

    # Now paused on `highlights`: verify attempt 1 citing S2 was rejected & repaired on attempt 2!
    assert highlights_attempts["count"] == 2
    s_hl = mb_service.read_session(runtime, session_id)
    assert s_hl.active_unit_id is not None
    d_hl = mb_service.read_unit(runtime, session_id, s_hl.active_unit_id)
    assert d_hl.unit.kind == "highlights"

    # Also verify `confirm_unit` on `highlights` rejects manual citation of S2 (`422 invalid_citation`)!
    with pytest.raises(ContractError) as s2_exc:
        mb_service.confirm_unit(
            runtime,
            session_id,
            d_hl.unit.unit_id,
            ConfirmUnitCommand(
                request_id=uuid4(),
                expected_session_revision=s_hl.revision,
                expected_unit_revision=d_hl.unit.revision,
                expected_review_id=d_hl.review_id,
                expected_evidence_version_id=evidence.evidence_version_id,
                dependencies=d_hl.unit.dependencies,
                document=CanonicalDocument(
                    blocks=(
                        Paragraph(
                            content=(
                                Text(text="Manual highlight citing S2 "),
                                Citation(source_id=holder["s2"]),
                            )
                        ),
                    )
                ),
            ),
        )
    assert s2_exc.value.status == 422
    assert s2_exc.value.error.code == "invalid_citation"

    # Confirming `highlights` with S1 (or zero citations) succeeds and reaches `review_complete`!
    assert d_hl.working_revision is not None
    mb_service.confirm_unit(
        runtime,
        session_id,
        d_hl.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_hl.revision,
            expected_unit_revision=d_hl.unit.revision,
            expected_review_id=d_hl.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_hl.unit.dependencies,
            document=d_hl.working_revision.document,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    assert mb_service.read_session(runtime, session_id).status == SessionStatus.QUEUE_COMPLETE


def test_non_retryable_model_failure_stops_at_one_attempt_and_recovers_on_retry_operation(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    fail_mode = {"fail": True}

    def responder(
        _req: StructuredRequest,
        payload: dict[str, Any],
        idx: int,
    ) -> CanonicalDocument:
        if fail_mode["fail"]:
            raise ModelFailure("model_authorization_failed", retryable=False)
        return ControlledModelProvider._default_document(payload, idx)

    provider = ControlledModelProvider(responder=responder)
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir="mb_non_retryable",
    )
    session_id = _prepare_session_to_ready(runtime, executor, enabled_modules=())
    s0 = mb_service.read_session(runtime, session_id)
    draft_acc = mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    # Must stop immediately after 1 attempt (never running attempt 2!).
    assert len(provider.calls) == 1
    failed_session = mb_service.read_session(runtime, session_id)
    assert failed_session.status == SessionStatus.FAILED
    failed_op = mb_service.read_operation(runtime, session_id, draft_acc.operation_id)
    assert failed_op.status == "failed"
    assert failed_op.failure_class == "model_authorization_failed"

    # Recover provider and retry operation -> advances cleanly to `awaiting_review`.
    fail_mode["fail"] = False
    retried = mb_service.retry_operation(
        runtime,
        session_id,
        draft_acc.operation_id,
        RetryOperationCommand(
            request_id=uuid4(),
            expected_session_revision=failed_session.revision,
            expected_operation_attempt=1,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    assert len(provider.calls) == 2
    recovered_session = mb_service.read_session(runtime, session_id)
    assert recovered_session.status == SessionStatus.REVIEW
    retried_op = mb_service.read_operation(runtime, session_id, retried.operation_id)
    assert retried_op.attempt == 2
    assert retried_op.status == "awaiting_human"


# ---------------------------------------------------------------------------
# 5. Persisted-Authority `human_review` Guard
# ---------------------------------------------------------------------------


def test_unpersisted_command_resume_on_human_review_raises_stale_review_resume(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    provider = ControlledModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir="mb_human_review_guard",
    )
    session_id = _prepare_session_to_ready(runtime, executor, enabled_modules=())
    s0 = mb_service.read_session(runtime, session_id)
    draft_acc = mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    paused = mb_service.read_session(runtime, session_id)
    assert paused.status == SessionStatus.REVIEW
    assert paused.active_unit_id is not None
    detail = mb_service.read_unit(runtime, session_id, paused.active_unit_id)
    assert detail.review_id is not None

    # Create a real running synthetic probe operation solely to open the fenced checkpointer,
    # WITHOUT persisting an accepted `"reviews"` confirmation!
    raw_op = runtime.repository.read("operations", draft_acc.operation_id)
    assert raw_op is not None
    fake_context = OperationContext(
        runtime.repository,
        raw_op,
        uuid4(),
    )
    # Open checkpointer without owner mutation fence to directly test the graph's `human_review` guard.
    with runtime.checkpoints.open(FULL_REVIEW_NAMESPACE) as saver:
        graph = full_review_graph(runtime, fake_context, saver)
        config = {
            "configurable": {
                "thread_id": str(session_id),
                "checkpoint_ns": "",
            }
        }
        with pytest.raises(StorageConflict) as resume_exc:
            graph.invoke(
                Command(
                    resume={
                        "schema_version": "1",
                        "action": "confirm",
                        "request_id": str(uuid4()),
                        "review_id": str(detail.review_id),
                        "unit_id": str(detail.unit.unit_id),
                    }
                ),
                config,
                durability="sync",
            )
        assert resume_exc.value.code == "stale_review_resume"

    # Unit and session remain untouched in `awaiting_review`.
    after_session = mb_service.read_session(runtime, session_id)
    assert after_session.status == SessionStatus.REVIEW
    after_unit = mb_service.read_unit(runtime, session_id, detail.unit.unit_id)
    assert after_unit.unit.status == UnitStatus.REVIEW
    assert after_unit.unit.confirmed_revision_id is None


# ---------------------------------------------------------------------------
# 6. Reopen, Content-Equivalence & Targeted Downstream Invalidation
# ---------------------------------------------------------------------------


def test_reopen_content_equivalence_and_targeted_downstream_invalidation(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    provider = ControlledModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir="mb_reopen_invalidation",
    )
    session_id = _prepare_session_to_ready(
        runtime,
        executor,
        enabled_modules=("exchange_rate", "fuel_energy"),
    )
    evidence = mb_service.read_evidence(runtime, session_id)

    s0 = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    # Confirm all 4 analytical units (`commodity_analysis`, `regional_highlights`, `exchange_rate`, `fuel_energy`)
    for _ in range(4):
        cur_s = mb_service.read_session(runtime, session_id)
        assert cur_s.active_unit_id is not None
        cur_d = mb_service.read_unit(runtime, session_id, cur_s.active_unit_id)
        assert cur_d.working_revision is not None
        mb_service.confirm_unit(
            runtime,
            session_id,
            cur_d.unit.unit_id,
            ConfirmUnitCommand(
                request_id=uuid4(),
                expected_session_revision=cur_s.revision,
                expected_unit_revision=cur_d.unit.revision,
                expected_review_id=cur_d.review_id,
                expected_evidence_version_id=evidence.evidence_version_id,
                dependencies=cur_d.unit.dependencies,
                document=cur_d.working_revision.document,
            ),
        )
        assert executor.run_once(lease_seconds=300) is True

    # Now paused on `market_overview` (5 LLM calls so far: 4 analytical + 1 market_overview).
    assert len(provider.calls) == 5
    s_ov = mb_service.read_session(runtime, session_id)
    assert s_ov.active_unit_id is not None
    d_ov = mb_service.read_unit(runtime, session_id, s_ov.active_unit_id)
    assert d_ov.unit.kind == "market_overview"

    plan_by_kind = {
        u.kind: u for u in mb_service.read_unit_plan(runtime, session_id).units
    }
    comm_unit = plan_by_kind["commodity_analysis"]
    comm_detail_before = mb_service.read_unit(runtime, session_id, comm_unit.unit_id)
    assert comm_detail_before.confirmed_revision is not None
    original_comm_confirmed_rev_id = comm_detail_before.confirmed_revision.revision_id

    # --- Part A: Mid-queue reopen with suspended edits + content-equivalence ---
    suspended_overview_doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(Text(text="Custom analyst suspended Market Overview draft."),)
            ),
        )
    )
    mb_service.reopen_unit(
        runtime,
        session_id,
        comm_unit.unit_id,
        ReopenUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_ov.revision,
            expected_unit_revision=comm_unit.revision,
            confirmed_revision_id=original_comm_confirmed_rev_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=comm_unit.dependencies,
            suspended_unit_id=d_ov.unit.unit_id,
            suspended_review=ConfirmUnitCommand(
                request_id=uuid4(),
                expected_session_revision=s_ov.revision,
                expected_unit_revision=d_ov.unit.revision,
                expected_review_id=d_ov.review_id,
                expected_evidence_version_id=evidence.evidence_version_id,
                dependencies=d_ov.unit.dependencies,
                document=suspended_overview_doc,
                comment="Suspended analyst comment on overview",
            ),
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    # Zero LLM calls during reopen!
    assert len(provider.calls) == 5

    s_reopened = mb_service.read_session(runtime, session_id)
    assert s_reopened.active_unit_id == comm_unit.unit_id
    d_comm_reopened = mb_service.read_unit(runtime, session_id, comm_unit.unit_id)
    assert d_comm_reopened.working_revision is not None
    assert d_comm_reopened.working_revision.origin == "reopen"

    # Re-confirm `commodity_analysis` with IDENTICAL `CanonicalDocument` (content-equivalence!).
    equiv_confirm = mb_service.confirm_unit(
        runtime,
        session_id,
        comm_unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_reopened.revision,
            expected_unit_revision=d_comm_reopened.unit.revision,
            expected_review_id=d_comm_reopened.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_comm_reopened.unit.dependencies,
            document=comm_detail_before.confirmed_revision.document,
        ),
    )
    assert equiv_confirm.confirmed_revision.revision_id == original_comm_confirmed_rev_id
    assert executor.run_once(lease_seconds=300) is True
    # Zero LLM calls returning back to `market_overview`!
    assert len(provider.calls) == 5

    s_back_ov = mb_service.read_session(runtime, session_id)
    assert s_back_ov.active_unit_id == d_ov.unit.unit_id
    d_ov_resumed = mb_service.read_unit(runtime, session_id, d_ov.unit.unit_id)
    assert d_ov_resumed.unit.status == UnitStatus.REVIEW
    assert d_ov_resumed.unit.invalidation_reasons == ()
    assert d_ov_resumed.working_revision is not None
    assert (
        d_ov_resumed.working_revision.plain_text
        == "Custom analyst suspended Market Overview draft."
    )
    assert d_ov_resumed.unit.working_comment == "Suspended analyst comment on overview"

    # Confirm `market_overview` (preserving custom analyst draft) and then `highlights` -> `review_complete`!
    mb_service.confirm_unit(
        runtime,
        session_id,
        d_ov_resumed.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_back_ov.revision,
            expected_unit_revision=d_ov_resumed.unit.revision,
            expected_review_id=d_ov_resumed.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_ov_resumed.unit.dependencies,
            document=d_ov_resumed.working_revision.document,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    assert len(provider.calls) == 6  # `highlights` initial draft

    s_hl = mb_service.read_session(runtime, session_id)
    assert s_hl.active_unit_id is not None
    d_hl = mb_service.read_unit(runtime, session_id, s_hl.active_unit_id)
    assert d_hl.unit.kind == "highlights"
    assert d_hl.working_revision is not None
    first_highlights_rev_id = d_hl.working_revision.revision_id

    mb_service.confirm_unit(
        runtime,
        session_id,
        d_hl.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_hl.revision,
            expected_unit_revision=d_hl.unit.revision,
            expected_review_id=d_hl.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_hl.unit.dependencies,
            document=d_hl.working_revision.document,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    s_complete = mb_service.read_session(runtime, session_id)
    assert s_complete.status == SessionStatus.QUEUE_COMPLETE

    # --- Part B: Post-completion reopen from `review_complete` & targeted downstream invalidation ---
    comm_latest = mb_service.read_unit(runtime, session_id, comm_unit.unit_id).unit
    assert comm_latest.confirmed_revision_id is not None
    mb_service.reopen_unit(
        runtime,
        session_id,
        comm_latest.unit_id,
        ReopenUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_complete.revision,
            expected_unit_revision=comm_latest.revision,
            confirmed_revision_id=comm_latest.confirmed_revision_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=comm_latest.dependencies,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    assert len(provider.calls) == 6  # Zero LLM calls during post-completion reopen!

    s_post_reopen = mb_service.read_session(runtime, session_id)
    assert s_post_reopen.active_unit_id == comm_latest.unit_id
    d_post_comm = mb_service.read_unit(runtime, session_id, comm_latest.unit_id)

    changed_comm_doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(
                        text="Materially updated Commodity Analysis prose emphasizing pulse stabilization."
                    ),
                )
            ),
        )
    )
    new_comm_confirm = mb_service.confirm_unit(
        runtime,
        session_id,
        comm_latest.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_post_reopen.revision,
            expected_unit_revision=d_post_comm.unit.revision,
            expected_review_id=d_post_comm.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_post_comm.unit.dependencies,
            document=changed_comm_doc,
        ),
    )
    new_comm_rev_id = new_comm_confirm.confirmed_revision.revision_id
    assert new_comm_rev_id != original_comm_confirmed_rev_id

    # Check immediate invalidation state BEFORE advancing worker:
    plan_after_change = {
        u.kind: u for u in mb_service.read_unit_plan(runtime, session_id).units
    }
    for untouched_kind in ("regional_highlights", "exchange_rate", "fuel_energy"):
        assert plan_after_change[untouched_kind].status == UnitStatus.CONFIRMED
        assert plan_after_change[untouched_kind].invalidation_reasons == ()

    assert plan_after_change["market_overview"].status == UnitStatus.NEEDS_REVIEW
    assert plan_after_change["market_overview"].summary_refresh_required is False
    assert len(plan_after_change["market_overview"].invalidation_reasons) == 1

    assert plan_after_change["highlights"].status == UnitStatus.NEEDS_REVIEW
    assert plan_after_change["highlights"].summary_refresh_required is True
    assert len(plan_after_change["highlights"].invalidation_reasons) == 1

    # Advance worker: `select_unit` opens `market_overview` directly at `human_review` (ZERO LLM call!)
    assert executor.run_once(lease_seconds=300) is True
    assert len(provider.calls) == 6  # Still 6 — zero LLM calls for `market_overview`!

    s_needs_ov = mb_service.read_session(runtime, session_id)
    assert s_needs_ov.status == SessionStatus.NEEDS_REVIEW
    assert s_needs_ov.active_unit_id == plan_after_change["market_overview"].unit_id
    d_needs_ov = mb_service.read_unit(runtime, session_id, s_needs_ov.active_unit_id)
    assert d_needs_ov.unit.status == UnitStatus.NEEDS_REVIEW
    assert d_needs_ov.working_revision is not None
    assert (
        d_needs_ov.working_revision.plain_text
        == "Custom analyst suspended Market Overview draft."
    )
    # `market_overview.dependencies` has been updated to reference `new_comm_rev_id`!
    dep_by_unit = {d.unit_id: d.revision_id for d in d_needs_ov.unit.dependencies}
    assert dep_by_unit[comm_latest.unit_id] == new_comm_rev_id

    # Re-confirm `market_overview` -> worker auto-regenerates `highlights` (call #7) and pauses at `human_review`!
    mb_service.confirm_unit(
        runtime,
        session_id,
        d_needs_ov.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_needs_ov.revision,
            expected_unit_revision=d_needs_ov.unit.revision,
            expected_review_id=d_needs_ov.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_needs_ov.unit.dependencies,
            document=d_needs_ov.working_revision.document,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    assert len(provider.calls) == 7
    assert provider.calls[-1]["payload"]["unit"]["kind"] == "highlights"

    s_refreshed_hl = mb_service.read_session(runtime, session_id)
    assert s_refreshed_hl.status == SessionStatus.REVIEW
    assert s_refreshed_hl.active_unit_id == plan_after_change["highlights"].unit_id
    d_refreshed_hl = mb_service.read_unit(
        runtime, session_id, s_refreshed_hl.active_unit_id
    )
    assert d_refreshed_hl.unit.summary_refresh_required is False
    assert d_refreshed_hl.working_revision is not None
    assert d_refreshed_hl.working_revision.revision_id != first_highlights_rev_id

    # Confirm refreshed `highlights` -> reaches `review_complete`!
    mb_service.confirm_unit(
        runtime,
        session_id,
        d_refreshed_hl.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s_refreshed_hl.revision,
            expected_unit_revision=d_refreshed_hl.unit.revision,
            expected_review_id=d_refreshed_hl.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d_refreshed_hl.unit.dependencies,
            document=d_refreshed_hl.working_revision.document,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True
    assert mb_service.read_session(runtime, session_id).status == SessionStatus.QUEUE_COMPLETE


# ---------------------------------------------------------------------------
# 7. Phase 2 Carry-Over Recovery Regression Test (`context_retry` rebinding)
# ---------------------------------------------------------------------------


def test_context_retry_retry_operation_rebinds_resume_operation_id(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    seerist_state = {"status": 503}
    current_clock = [now() + timedelta(seconds=5)]

    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(seerist_state=seerist_state),
        clock=lambda: current_clock[0],
        subdir="mb_context_retry_rebind",
    )
    preview = mb_service.validate_scope(
        runtime,
        ValidateScopeCommand(
            request_id=uuid4(),
            country="Sudan",
            time_period="2026-03",
            language="en",
            enabled_modules=(),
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
    assert executor.run_once(lease_seconds=300) is True

    paused = mb_service.read_session(runtime, session_id)
    assert paused.status == SessionStatus.CONTEXT_DECISION
    pub_sources = mb_service.read_public_sources(runtime, session_id)
    failed_outcomes = tuple(
        FailedSourceVersion(outcome_id=o.outcome_id, revision=o.revision)
        for o in pub_sources.outcomes
        if o.status == "failed"
    )
    assert len(failed_outcomes) == 1

    decision_op = mb_service.decide_context_sources(
        runtime,
        session_id,
        SourceDecisionCommand(
            request_id=uuid4(),
            expected_session_revision=paused.revision,
            decision="retry_failed",
            failed_sources=failed_outcomes,
        ),
    )
    stored_source_before = runtime.repository.read("source_state", session_id)
    assert stored_source_before is not None
    assert stored_source_before["resume_operation_id"] == str(decision_op.operation_id)

    # Simulate `decision_op` (`context_retry`) claiming a lease, marking `external_started=True`,
    # and expiring BEFORE `resolve_context_failure` clears `source_state.resume_operation_id`!
    ctx = claim(
        runtime.repository,
        decision_op.operation_id,
        seconds=10,
        clock=lambda: current_clock[0],
    )
    assert ctx is not None
    ctx.external_call_started(model=False)
    current_clock[0] = current_clock[0] + timedelta(seconds=30)
    recovered_ids = recover(runtime.repository, clock=lambda: current_clock[0])
    assert str(decision_op.operation_id) in recovered_ids

    failed_session = mb_service.read_session(runtime, session_id)
    assert failed_session.status == SessionStatus.FAILED

    # Now call `retry_operation`: `source_state.resume_operation_id` MUST rebind to the new retry op!
    seerist_state["status"] = 200
    retry_acc = mb_service.retry_operation(
        runtime,
        session_id,
        decision_op.operation_id,
        RetryOperationCommand(
            request_id=uuid4(),
            expected_session_revision=failed_session.revision,
            expected_operation_attempt=1,
        ),
    )
    stored_source_after = runtime.repository.read("source_state", session_id)
    assert stored_source_after is not None
    assert stored_source_after["resume_operation_id"] == str(retry_acc.operation_id)

    assert executor.run_once(lease_seconds=300) is True
    ready_session = mb_service.read_session(runtime, session_id)
    assert ready_session.status == SessionStatus.READY_FOR_DRAFTING


# ---------------------------------------------------------------------------
# 8. Artifact Allowlist & Architecture Boundary Guards
# ---------------------------------------------------------------------------


def test_draft_artifacts_and_revision_documents_are_excluded_from_session_artifact_allowlist(
    tmp_path: Path,
) -> None:
    price_adapter, basket_adapter = _seed_market_environment(tmp_path)
    provider = ControlledModelProvider()
    runtime, executor = _build_runtime(
        tmp_path,
        price_adapter=price_adapter,
        basket_adapter=basket_adapter,
        sources=_build_retrievers(),
        model=provider,
        subdir="mb_phase3_artifact_guard",
    )
    session_id = _prepare_session_to_ready(runtime, executor, enabled_modules=())
    evidence = mb_service.read_evidence(runtime, session_id)
    s0 = mb_service.read_session(runtime, session_id)
    mb_service.start_drafting(
        runtime,
        session_id,
        StartDraftCommand(
            request_id=uuid4(),
            expected_session_revision=s0.revision,
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    # Perform a rewrite + confirm on unit 0 so `draft_packages`, `draft_calls`, `draft_candidates`,
    # `review_actions`, and `TextRevision.document_artifact` all exist in storage.
    s1 = mb_service.read_session(runtime, session_id)
    assert s1.active_unit_id is not None
    d1 = mb_service.read_unit(runtime, session_id, s1.active_unit_id)
    assert d1.working_revision is not None
    mb_service.rewrite_unit(
        runtime,
        session_id,
        d1.unit.unit_id,
        RewriteUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s1.revision,
            expected_unit_revision=d1.unit.revision,
            expected_review_id=d1.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d1.unit.dependencies,
            document=d1.working_revision.document,
            comment="Tighten cereal price commentary.",
        ),
    )
    assert executor.run_once(lease_seconds=300) is True

    s2 = mb_service.read_session(runtime, session_id)
    d2 = mb_service.read_unit(runtime, session_id, d1.unit.unit_id)
    assert d2.working_revision is not None
    mb_service.confirm_unit(
        runtime,
        session_id,
        d2.unit.unit_id,
        ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=s2.revision,
            expected_unit_revision=d2.unit.revision,
            expected_review_id=d2.review_id,
            expected_evidence_version_id=evidence.evidence_version_id,
            dependencies=d2.unit.dependencies,
            document=d2.working_revision.document,
        ),
    )

    forbidden_artifact_ids: set[UUID] = set()
    d_final = mb_service.read_unit(runtime, session_id, d1.unit.unit_id)
    for rev in d_final.history:
        if rev.document_artifact is not None:
            forbidden_artifact_ids.add(rev.document_artifact.artifact_id)

    with runtime.repository.transaction(
        artifact_scope=ArtifactScope(include_new=False)
    ) as tx:
        for pkg in tx.scan("draft_packages", session_id=session_id):
            forbidden_artifact_ids.add(UUID(str(pkg["request"]["artifact_id"])))
        for call in tx.scan("draft_calls", session_id=session_id):
            forbidden_artifact_ids.add(UUID(str(call["request"]["artifact_id"])))
            if call.get("response"):
                forbidden_artifact_ids.add(UUID(str(call["response"]["artifact_id"])))
        for cand in tx.scan("draft_candidates", session_id=session_id):
            forbidden_artifact_ids.add(UUID(str(cand["output"]["artifact_id"])))
        for act_rec in tx.scan("review_actions", session_id=session_id):
            if act_rec.get("submitted_artifact"):
                forbidden_artifact_ids.add(
                    UUID(str(act_rec["submitted_artifact"]["artifact_id"]))
                )

    assert len(forbidden_artifact_ids) >= 6
    allowed_ids = mb_service.allowed_session_artifact_ids(runtime, session_id)
    for forbidden_id in forbidden_artifact_ids:
        assert str(forbidden_id) not in allowed_ids
        assert (
            runtime.repository.read("artifacts", f"{session_id}:{forbidden_id}") is None
        )
        with pytest.raises(StorageConflict) as exc_info:
            mb_service.read_session_artifact(runtime, session_id, forbidden_id)
        assert exc_info.value.code == "record_not_found"


def test_phase3_architecture_boundaries_and_inert_imports() -> None:
    assert check_architecture.check(ROOT) == []

    probe = (
        "import sys; "
        "import app.services.market_monitor.model_contracts; "
        "import app.services.market_monitor.prompt_policy; "
        "import app.services.market_monitor.evidence; "
        "import app.services.market_monitor.draft_inputs; "
        "import app.services.market_monitor.dependencies; "
        "import app.services.market_monitor.revisions; "
        "import app.services.market_monitor.review_flow; "
        "import app.services.market_monitor.drafting; "
        "import app.services.market_monitor.graph; "
        "import app.services.market_monitor.worker; "
        "import app.services.market_monitor.service; "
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


def test_multi_province_regional_series_compaction_and_draft_budget() -> None:
    from app.services.market_monitor.drafting import DraftConfiguration
    from app.services.market_monitor.evidence import _project_regional_basket_series

    cfg = DraftConfiguration(template_version="mb-draft-en-v1+integrated-context-v1")
    assert cfg.max_input_characters == 600_000
    assert cfg.timeout_seconds == 90

    provinces = [f"Province_{idx:02d}" for idx in range(34)]
    months = [f"2025-{m:02d}-01" for m in range(10, 13)] + [
        f"2026-{m:02d}-01" for m in range(1, 11)
    ]
    raw_rows = [
        {
            "AvailableComponentCount": 5,
            "BasketName": "MEB",
            "BasketRole": "primary",
            "BasketVersionId": "6775b379-f149-4ee1-96a7-ec16eb7e5a5a",
            "Complete": True,
            "Cost": 490.0 + idx,
            "Date": m_date,
            "MissingComponentNames": [],
            "Region": prov,
            "ScopeLabel": prov,
            "ScopeType": "national",
            "SelectedComponentCount": 5,
        }
        for m_date in months
        for idx, prov in enumerate(provinces)
    ]
    assert len(raw_rows) == 442
    projected = _project_regional_basket_series(raw_rows, "2026-10")
    assert len(projected) == 34 * 3
    assert {r["Date"][:7] for r in projected} == {"2025-10", "2026-09", "2026-10"}
    assert len(json.dumps(projected)) < 20_000

