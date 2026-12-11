"""Phase 6 integration & cutover test suite for HITL Market Bulletin 2.0.

Covers:
1. Legacy `/market-monitor/*` `410 Gone` retirement, root service catalog, and `app/api.py` AST isolation.
2. Dual-service unified host (`MFI_ENABLED=true` + `MB_ENABLED=true`), multi-queue local worker, and offline bundle backup/restore (`scripts/local_bundle.py`).
3. Packaged Cloud Run execution roles (`api`, `worker`, `reconciler`), OIDC `AccessBoundary`, and `app/mfi_supervisor.py` + `app/mfi_entrypoint.py` CLI behavior.
4. Production Vite frontend bundle verification and `deploy/market-bulletin-hitl/` + `deploy/vam-unified-v2/cloudbuild.yaml` manifest verification.
"""

from __future__ import annotations

import ast
import base64
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import redirect_stdout
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from google.auth import crypt, jwt
from google.oauth2 import id_token
from sqlalchemy import create_engine

import main
from app import execution_server, mfi_entrypoint, mfi_supervisor
from app.bootstrap import compose
from app.execution_server import Execution
from app.hitl_runtime import (
    market_bulletin_service_spec,
    mfi_service_spec,
    service_settings,
)
from app.mfi_access import AccessDecision, configured_policy
from app.mfi_host import (
    build_packaged_app,
    configure_optional_market_bulletin,
    configure_optional_mfi,
    create_api,
)
from app.services.market_monitor.hitl import service as mb_service
from app.services.market_monitor.hitl.source_policy import RETAINED_LIMIT, SOURCE_POLICY
from app.services.market_monitor.hitl.worker import register as register_mb_worker
from app.services.mfi_drafter.worker import build_handlers as build_mfi_handlers
from app.services.price_cache.migrations import apply_migrations
from app.services.price_cache.sql_repository import SqlPriceCacheRepository
from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
from app.shared.infrastructure.gcp.identity import CertificateRequest, GoogleIdentity
from app.shared.infrastructure.gcp.tasks import CloudTasksTransport
from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
from app.shared.infrastructure.local.executor import MultiServiceLocalWorker
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.persistence.ports import StorageError
from scripts import local_bundle
from scripts.local_runtime import frontend_environment

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "mfi_tests/core") not in sys.path:
    sys.path.insert(0, str(ROOT / "mfi_tests/core"))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

CURRENT_MONTH = date(2026, 4, 1)

RETIRED_MARKET_MONITOR_PATHS = (
    "/market-monitor",
    "/market-monitor/info",
    "/market-monitor/health",
    "/market-monitor/generate",
    "/market-monitor/generate-async",
    "/market-monitor/status/run-1",
    "/market-monitor/result/run-1",
    "/market-monitor/export-docx/run-1",
    "/market-monitor/countries",
    "/market-monitor/countries/Sudan/baskets/secondary",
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
    def fetch_monthly_price_rows(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return []

    def fetch_exchange_rate_rows(
        self,
        country_iso3: str,
        **_kwargs: Any,
    ) -> list[dict[str, Any]]:
        return [
            {
                "country_iso3": country_iso3,
                "date": m_date.isoformat(),
                "value": round(1200.0 + idx * 20.0, 2),
                "currency_code": "SDG",
                "is_official": True,
                "rate_type": "Official",
            }
            for idx, m_date in enumerate(_month_dates_ending(2026, 3, 15))
        ]

    def fetch_commodities(self, _country_iso3: str) -> list[dict[str, Any]]:
        return []

    def fetch_markets(self, _country_iso3: str) -> list[dict[str, Any]]:
        return []


def _seed_market_adapters(tmp_path: Path) -> tuple[Any, Any]:
    from app.shared.infrastructure.market_data import (
        PriceCacheDataAdapter,
        SqlBasketStoreAdapter,
    )

    db_path = tmp_path / "price_cache_phase6.sqlite3"
    engine = create_engine(f"sqlite:///{db_path}", future=True)
    apply_migrations(engine, "sqlite")
    repo = SqlPriceCacheRepository(engine)

    version_id = repo.create_cache_version(
        cache_version_id="ver-sdn-phase6",
        refresh_type="weekly_full",
        triggered_by="pytest-phase6",
    )
    repo.insert_units(
        version_id,
        [
            {"commodity_unit_id": 1, "commodity_unit_name": "KG", "conversion_to_kg_l": 1.0},
            {"commodity_unit_id": 2, "commodity_unit_name": "L", "conversion_to_kg_l": 1.0},
        ],
    )
    repo.insert_currencies(
        version_id,
        [{"currency_id": 10, "currency_code": "SDG", "currency_name": "Sudanese Pound"}],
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
    ]
    markets = [
        {"market_id": 1, "market_name": "Khartoum Central", "admin1_name": "Khartoum"},
        {"market_id": 2, "market_name": "Kassala Market", "admin1_name": "Kassala"},
    ]
    months = _month_dates_ending(2026, 3, 15)
    prices: list[dict[str, Any]] = []
    for idx, m_date in enumerate(months):
        growth = 1.0 + idx * 0.01
        for m_id, adm1, m_name, mult in (
            (1, "Khartoum", "Khartoum Central", 1.0),
            (2, "Kassala", "Kassala Market", 1.15),
        ):
            for cid, cname, uid, uname, base_price in (
                (101, "Sorghum", 1, "KG", 900.0),
                (102, "Beans", 1, "KG", 1400.0),
                (103, "Vegetable Oil", 2, "L", 2200.0),
            ):
                prices.append(
                    {
                        "commodity_id": cid,
                        "commodity_name": cname,
                        "market_id": m_id,
                        "market_name": m_name,
                        "admin1_name": adm1,
                        "price_date": m_date.isoformat(),
                        "price": round(base_price * growth * mult, 2),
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
    target_date = date(2026, 3, 1)
    repo.insert_country_snapshot(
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
    repo.record_country_result(
        cache_version_id=version_id,
        country_iso3="SDN",
        status="success",
        rows_prices=len(prices),
        rows_commodities=len(commodities),
        rows_markets=len(markets),
        latest_price_date=target_date,
    )
    repo.publish_cache_version(version_id, country_iso3s=["SDN"], status="active")

    price_adapter = PriceCacheDataAdapter(
        repository=repo,
        engine=engine,
        databridges_adapter=_FakeDataBridgesClient(),
        current_month_fn=lambda: CURRENT_MONTH,
    )
    basket_adapter = SqlBasketStoreAdapter(engine=engine)
    basket_adapter.save_basket(
        "SDN",
        "primary",
        {
            "basket_name": "National MEB",
            "short_description": "National food basket",
            "scope_type": "national",
            "items": [
                {"commodity_id": 101, "weight_quantity": 10.0},
                {"commodity_id": 102, "weight_quantity": 4.0},
                {"commodity_id": 103, "weight_quantity": 2.0},
            ],
            "created_by_user_id": "pytest-phase6",
        },
    )
    return price_adapter, basket_adapter


def _fast_chart_renderer() -> Any:
    tiny_png = (
        b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
        b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0"
        b"\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
    )

    class _Renderer:
        def run(self, job: dict[str, Any]) -> dict[str, Any]:
            return {
                "run_id": job["run_id"],
                "figure_id": job["figure_id"],
                "analytical_fingerprint": job["analytical_fingerprint"],
                "image": base64.b64encode(tiny_png).decode("ascii"),
                "metadata": {
                    "figure_id": job["figure_id"],
                    "language": job.get("language", "en"),
                    "title": job.get("title"),
                    "renderer": "stub-phase6-png",
                },
            }

        def close(self) -> None:
            return None

    return _Renderer()


def _controlled_retrievers(policy: Any = SOURCE_POLICY) -> dict[str, Any]:
    def rw_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "totalCount": 1,
                "data": [
                    {
                        "id": "rw-phase6-1",
                        "fields": {
                            "title": "Sudan Food Security & Market Update",
                            "url": "https://reliefweb.int/report/sudan/phase6-update",
                            "source": [{"name": "WFP"}],
                            "date": {"original": "2026-03-15T00:00:00+00:00"},
                            "body": "<p>Staple cereal prices rose moderately across monitored markets.</p>",
                        },
                    }
                ],
            },
        )

    def seerist_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "meta": {"total": 1, "hasMore": False, "page": 1, "perPage": RETAINED_LIMIT},
                "data": [
                    {
                        "id": "sr-phase6-1",
                        "type": "Analysis",
                        "title": "Sudan Macro & Transport Assessment",
                        "publishedAt": "2026-03-20T10:00:00.000Z",
                        "provider": "Seerist",
                        "body": "Transport fuel costs remained elevated along eastern supply corridors.",
                    }
                ],
            },
        )

    return {
        "reliefweb": ReliefWebRetriever(
            "wfp-vam-phase6-test",
            policy=policy,
            transport=httpx.MockTransport(rw_handler),
        ),
        "seerist": SeeristRetriever(
            "seerist-phase6-token",
            policy=policy,
            transport=httpx.MockTransport(seerist_handler),
        ),
    }


# ---------------------------------------------------------------------------
# 1. Legacy `/market-monitor/*` 410 Gone Retirement & Root Catalog
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("method", ["GET", "POST", "PUT", "DELETE"])
@pytest.mark.parametrize("path", RETIRED_MARKET_MONITOR_PATHS)
def test_legacy_market_monitor_routes_return_410_gone_across_all_methods(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    path: str,
) -> None:
    monkeypatch.setenv("MFI_ENABLED", "false")
    monkeypatch.setenv("MB_ENABLED", "false")
    with TestClient(main.app) as client:
        response = client.request(method, path)
        assert response.status_code == 410
        payload = response.json()
        assert payload["code"] == "legacy_market_monitor_retired"
        assert "/api/v1/market-bulletin/*" in payload["message"]


def test_root_catalog_ast_isolation_and_standalone_create_api_retirement(
    tmp_path: Path,
) -> None:
    with TestClient(main.app) as client:
        root_payload = client.get("/").json()
        assert root_payload["status"] == "ok"
        services_by_id = {entry["id"]: entry for entry in root_payload["services"]}
        assert set(services_by_id) == {"market-monitor", "mfi-drafter", "seasonal-outlook"}
        assert services_by_id["market-monitor"] == {
            "id": "market-monitor",
            "name": "Market Bulletin Human Review",
            "endpoint": "/api/v1/market-bulletin/sessions",
        }
        assert services_by_id["mfi-drafter"]["endpoint"] == "/api/v1/mfi/sessions"
        assert (
            services_by_id["seasonal-outlook"]["endpoint"]
            == "/api/v1/seasonal-outlook/sessions"
        )

        # Retired routes must be excluded from root OpenAPI schema
        openapi_paths = client.get("/openapi.json").json()["paths"]
        assert not [p for p in openapi_paths if p.startswith("/market-monitor")]

    # AST of app/api.py must contain zero imports from app.services.market_monitor
    api_source = (ROOT / "app/api.py").read_text(encoding="utf-8")
    tree = ast.parse(api_source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("app.services.market_monitor"), alias.name
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            assert not module.startswith("app.services.market_monitor"), module

    # Standalone create_api(..., spec=market_bulletin_service_spec()) also retires /market-monitor/*
    standalone_mb = create_api(
        {
            "LOCAL_MODE": "true",
            "LOCAL_DATA_DIR": str(tmp_path / "standalone_mb"),
            "FRONTEND_ORIGIN": "http://127.0.0.1:5173",
        },
        spec=market_bulletin_service_spec(),
    )
    with TestClient(standalone_mb) as mb_client:
        assert mb_client.get("/api/v1/market-bulletin/sessions").status_code == 200
        assert mb_client.get("/api/v1/health").json()["service"] == "market_bulletin"
        retired = mb_client.post("/market-monitor/generate", json={})
        assert retired.status_code == 410
        assert retired.json()["code"] == "legacy_market_monitor_retired"


# ---------------------------------------------------------------------------
# 2. Dual-Service Unified Host, Multi-Queue Worker & Offline Bundle Backup
# ---------------------------------------------------------------------------


def test_dual_service_unified_host_multi_queue_worker_and_offline_bundle_backup_restore(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes

    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "")
    monkeypatch.setenv("MB_MODEL_PROVIDER", "")

    dual_store = tmp_path / "dual_store"
    origin = "http://127.0.0.1:5173"
    settings = Settings("local", origin, dual_store)
    mfi_spec = mfi_service_spec()
    mb_spec = market_bulletin_service_spec()

    price_adapter, basket_adapter = _seed_market_adapters(tmp_path)

    mfi_runtime = compose(settings, spec=mfi_spec)
    mfi_runtime = mfi_spec.build_runtime(
        repository=mfi_runtime.repository,
        artifacts=mfi_runtime.artifacts,
        checkpoints=mfi_runtime.checkpoints,
        executor=mfi_runtime.executor,
        sources=_controlled_retrievers(mfi_spec.source_policy),
        model=None,
        telemetry=mfi_runtime.telemetry,
    )
    mfi_runtime.executor.handlers.clear()
    mfi_runtime.executor.handlers.update(
        build_mfi_handlers(mfi_runtime, renderer_factory=_fast_chart_renderer)
    )

    mb_base_runtime = compose(settings, spec=mb_spec)
    mb_runtime = mb_spec.build_runtime(
        repository=mb_base_runtime.repository,
        artifacts=mb_base_runtime.artifacts,
        checkpoints=mb_base_runtime.checkpoints,
        executor=mb_base_runtime.executor,
        sources=_controlled_retrievers(mb_spec.source_policy),
        price_data=price_adapter,
        baskets=basket_adapter,
        fx_fallback=None,
        model=None,
        telemetry=mb_base_runtime.telemetry,
    )
    mb_runtime.executor.handlers.clear()
    register_mb_worker(mb_runtime, renderer_factory=_fast_chart_renderer)

    def _mfi_local_builder(_env: dict[str, str]) -> FastAPI:
        child = FastAPI()
        setattr(child.state, mfi_spec.state_attr, mfi_spec.create_http_service(mfi_runtime, "local", origin))
        return child

    def _mb_local_builder(_env: dict[str, str]) -> FastAPI:
        child = FastAPI()
        setattr(child.state, mb_spec.state_attr, mb_spec.create_http_service(mb_runtime, "local", origin))
        return child

    host_env = {
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(dual_store),
        "FRONTEND_ORIGIN": origin,
        "MFI_ENABLED": "true",
        "MB_ENABLED": "true",
    }
    host = FastAPI()
    configure_optional_mfi(host, host_env, local_builder=_mfi_local_builder)
    configure_optional_market_bulletin(host, host_env, local_builder=_mb_local_builder)

    multi_worker = MultiServiceLocalWorker([mfi_runtime.executor, mb_runtime.executor])

    with TestClient(host) as client:
        # Both services healthy and legacy routes retired with 410
        assert client.get("/api/v1/health").status_code == 200
        assert client.get("/api/v1/market-bulletin/health").status_code == 200
        assert client.get("/mfi-drafter/info").status_code == 410
        assert client.get("/market-monitor/info").status_code == 410

        # Validate CSV & enqueue an MFI session preparation
        csv_bytes = build_csv_bytes(SyntheticSpec(country="Benin", market_count=2, region_count=1))
        mfi_val = client.post(
            "/api/v1/mfi/validate-csv",
            files={"file": ("benin.csv", csv_bytes, "text/csv")},
            data={"request_id": str(uuid4())},
        )
        assert mfi_val.status_code == 200
        mfi_preview = mfi_val.json()
        assert mfi_preview["valid"] is True

        mfi_created = client.post(
            "/api/v1/mfi/sessions",
            json={
                "request_id": str(uuid4()),
                "validated_input_id": mfi_preview["validation_id"],
                "input_sha256": mfi_preview["input_sha256"],
            },
        )
        assert mfi_created.status_code == 202
        mfi_session_id = mfi_created.json()["session_id"]

        # Validate scope & enqueue a Market Bulletin session preparation concurrently
        val_res = client.post(
            "/api/v1/market-bulletin/validate-scope",
            json={
                "request_id": str(uuid4()),
                "country": "Sudan",
                "time_period": "2026-03",
                "language": "en",
                "include_secondary_basket": False,
                "enabled_modules": ["exchange_rate"],
            },
        )
        assert val_res.status_code == 200
        preview = val_res.json()

        mb_created = client.post(
            "/api/v1/market-bulletin/sessions",
            json={
                "request_id": str(uuid4()),
                "validated_scope_id": preview["validation_id"],
                "scope_sha256": preview["scope_sha256"],
            },
        )
        assert mb_created.status_code == 202
        mb_session_id = mb_created.json()["session_id"]

        # Drain multi-service worker across both SQLite queues
        steps = 0
        while steps < 20 and multi_worker.run_once():
            steps += 1
        assert steps >= 2

        # Verify strict session namespace isolation (zero cross-talk)
        mfi_list = client.get("/api/v1/mfi/sessions").json()["sessions"]
        mb_list = client.get("/api/v1/market-bulletin/sessions").json()["sessions"]
        assert [s["session_id"] for s in mfi_list] == [mfi_session_id]
        assert [s["session_id"] for s in mb_list] == [mb_session_id]
        assert mfi_list[0]["status"] == "ready_for_drafting"
        assert mb_list[0]["status"] == "ready_for_drafting"
        assert client.get(f"/api/v1/mfi/sessions/{mb_session_id}").status_code == 404
        assert client.get(f"/api/v1/market-bulletin/sessions/{mfi_session_id}").status_code == 404

    assert (dual_store / "domain.sqlite").is_file()
    assert (dual_store / "market_bulletin" / "domain.sqlite").is_file()
    with sqlite3.connect(dual_store / "market_bulletin" / "domain.sqlite") as mb_conn:
        app_id = mb_conn.execute("PRAGMA application_id").fetchone()[0]
        assert app_id == 0x4D423230  # "MB20"

    # Offline bundle snapshot + verify on combined dual-service store
    dual_bundle = tmp_path / "bundle_dual"
    dual_manifest = local_bundle.snapshot(dual_store, dual_bundle, services_stopped=True)
    assert "domain.sqlite" in dual_manifest["databases"]
    assert "market_bulletin/domain.sqlite" in dual_manifest["databases"]
    assert local_bundle.verify(dual_bundle) == dual_manifest

    # Offline bundle snapshot + verify + restore on a standalone Market Bulletin store (no root domain.sqlite)
    mb_only_store = tmp_path / "mb_only_store"
    shutil.copytree(
        service_settings(settings, mb_spec).local_data_dir,
        mb_only_store / "market_bulletin",
    )
    assert not (mb_only_store / "domain.sqlite").exists()
    assert (mb_only_store / "market_bulletin" / "domain.sqlite").is_file()

    mb_bundle = tmp_path / "bundle_mb_only"
    mb_restored = tmp_path / "restored_mb_only"
    mb_manifest = local_bundle.snapshot(mb_only_store, mb_bundle, services_stopped=True)
    assert "market_bulletin/domain.sqlite" in mb_manifest["databases"]
    assert "domain.sqlite" not in mb_manifest["databases"]
    assert local_bundle.verify(mb_bundle) == mb_manifest
    local_bundle.restore(mb_bundle, mb_restored)

    restored_mb_runtime = compose(
        Settings("local", origin, mb_restored / "data"),
        spec=mb_spec,
    )
    restored_session = mb_service.read_session(restored_mb_runtime, mb_session_id)
    assert restored_session.status.value == "ready_for_drafting"
    assert restored_session.country == "Sudan"


# ---------------------------------------------------------------------------
# 3. Packaged Cloud Execution Roles, OIDC AccessBoundary & Entrypoint/Supervisor
# ---------------------------------------------------------------------------


class _InMemoryObjectTransport:
    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, str]] = {}
        self.closed = False

    def create(self, identity: str, content: bytes, _mime_type: str) -> None:
        if identity not in self.objects:
            self.objects[identity] = (bytes(content), "1")

    def read(self, identity: str, generation: str | None, size: int) -> tuple[bytes, str]:
        if identity not in self.objects:
            raise StorageError("missing_object")
        payload, gen = self.objects[identity]
        if len(payload) != size or (generation is not None and generation != gen):
            raise StorageError("generation_or_size_mismatch")
        return payload, gen

    def close(self) -> None:
        self.closed = True


class _ControlledOutbox:
    """In-memory outbox implementing both `ExecutorPort` (`submit`) and `HitlOutbox` protocol."""

    def __init__(self, repository: SQLiteRepository) -> None:
        self.repository = repository
        self.rows: dict[str, dict[str, Any]] = {}

    def submit(self, session_id: Any, operation_id: Any) -> None:
        oid = str(operation_id)
        self.rows[oid] = {
            "operation_id": oid,
            "session_id": str(session_id),
            "revision": 0,
            "generation": str(uuid4()),
            "attempts": 0,
            "dispatched": False,
        }

    def diagnostics(self) -> dict[str, int]:
        pending = [r for r in self.rows.values() if not r["dispatched"]]
        return {"pending": len(pending), "oldest_seconds": 0}

    def read(self, operation_id: Any) -> dict[str, Any] | None:
        return self.rows.get(str(operation_id))

    def page(self, limit: int) -> list[dict[str, Any]]:
        return [r for r in list(self.rows.values())[:limit] if not r["dispatched"]]

    def claim(self, operation_id: Any) -> dict[str, Any] | None:
        row = self.rows.get(str(operation_id))
        if row is None or row["dispatched"]:
            return None
        row["revision"] += 1
        row["attempts"] += 1
        row["generation"] = str(uuid4())
        return dict(row)

    def complete_send(self, claim_row: dict[str, Any], outcome: str) -> None:
        row = self.rows.get(str(claim_row["operation_id"]))
        if row is not None and outcome in {"accepted", "already_exists"}:
            row["dispatched"] = True

    def done(self, row: dict[str, Any]) -> bool:
        self.rows.pop(str(row["operation_id"]), None)
        return True


@dataclass
class _ControlledPersistence:
    repository: SQLiteRepository
    artifacts: GCSArtifacts
    checkpoints: SQLiteCheckpoints
    closed: bool = False

    def close(self) -> None:
        self.closed = True


def _generate_rsa_keypair(root: Path) -> None:
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    (root / "private.pem").write_bytes(
        private.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    (root / "public.pem").write_bytes(
        private.public_key().public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        )
    )


def _sign_oidc_jwt(root: Path, **claims: Any) -> str:
    now = int(time.time())
    payload = {
        "iss": "https://accounts.google.com",
        "email_verified": True,
        "iat": now - 5,
        "exp": now + 1800,
        **claims,
    }
    signer = crypt.RSASigner.from_string(
        (root / "private.pem").read_bytes(), key_id="phase6-kid"
    )
    return "Bearer " + jwt.encode(signer, payload).decode("ascii")


def test_packaged_market_bulletin_roles_oidc_access_boundary_and_machine_execution(
    tmp_path: Path,
) -> None:
    key_dir = tmp_path / "oidc_keys"
    key_dir.mkdir()
    _generate_rsa_keypair(key_dir)

    spec = market_bulletin_service_spec()
    price_adapter, basket_adapter = _seed_market_adapters(tmp_path)
    object_transport = _InMemoryObjectTransport()
    shared_artifacts = GCSArtifacts(object_transport, id_prefix=spec.artifact_id_prefix)
    shared_repo = SQLiteRepository(
        tmp_path / "packaged_mb" / "domain.sqlite",
        shared_artifacts,
        policy=spec.storage_policy,
    )
    shared_checkpoints = SQLiteCheckpoints(
        tmp_path / "packaged_mb" / "checkpoints",
        policy=spec.checkpoint_policy,
    )
    shared_outbox = _ControlledOutbox(shared_repo)
    enqueued_tasks: list[dict[str, Any]] = []

    def tasks_mock_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        enqueued_tasks.append(body)
        return httpx.Response(200, json={"name": body["task"]["name"]})

    mb_env = {
        "MB_ENABLED": "true",
        "MB_POSTGRES_DSN": "postgresql://mb_runtime@127.0.0.1/vam_hitl",
        "MB_POSTGRES_SCHEMA": "mb_dedicated",
        "MB_TASKS_PROJECT": "synthetic-vam",
        "MB_TASKS_REGION": "europe-west3",
        "MB_TASKS_QUEUE": "vam-mb-v2-execution",
        "MB_WORKER_URL": "https://mb-worker.synthetic/execute",
        "MB_WORKER_AUDIENCE": "https://mb-worker.synthetic",
        "MB_WORKER_EMAIL": "mb-delivery@synthetic-vam.iam.gserviceaccount.com",
        "MB_WORKER_SUBJECT": "111222",
        "MB_RECONCILER_EMAIL": "mb-scheduler@synthetic-vam.iam.gserviceaccount.com",
        "MB_RECONCILER_SUBJECT": "333444",
        "MB_RECONCILER_AUDIENCE": "https://mb-reconciler.synthetic",
        "MB_ARTIFACT_BUCKET": "synthetic-hitl-bucket",
        "MB_ARTIFACT_PREFIX": "market-bulletin/prod",
        "FRONTEND_ORIGIN": "https://vam-web.synthetic",
        "MB_ACCESS_POLICY": "deny-all-v1",
    }

    def fake_providers(_env: dict[str, str], **kwargs: Any) -> Any:
        assert kwargs["env_prefix"] == "MB"
        assert kwargs["schema_name"] == "mb_structured_output"
        return SimpleNamespace(
            model=object(),
            sources=_controlled_retrievers(spec.source_policy),
            token=lambda: "synthetic-gcp-token",
            close=lambda: None,
        )

    def fake_transports(config: Any, *_args: Any) -> tuple[Any, Any]:
        return (
            object_transport,
            CloudTasksTransport(
                config.tasks,
                lambda: "synthetic-gcp-token",
                client=httpx.Client(transport=httpx.MockTransport(tasks_mock_handler)),
            ),
        )

    def fake_compose_execution(
        _db_config: Any,
        _objects: Any,
        tasks: Any,
        *,
        model: Any,
        sources: dict[str, Any],
        spec: Any,
        **_kwargs: Any,
    ) -> Execution:
        persistence = _ControlledPersistence(shared_repo, shared_artifacts, shared_checkpoints)
        runtime = spec.build_runtime(
            repository=shared_repo,
            artifacts=shared_artifacts,
            checkpoints=shared_checkpoints,
            executor=shared_outbox,
            sources=sources,
            price_data=price_adapter,
            baskets=basket_adapter,
            fx_fallback=None,
            model=model,
        )
        execution = Execution(persistence, tasks, runtime, shared_outbox, spec=spec)
        from app.services.market_monitor.hitl.worker import build_handlers as mb_build_handlers

        execution.delivery.handlers.clear()
        execution.delivery.handlers.update(
            mb_build_handlers(runtime, renderer_factory=_fast_chart_renderer)
        )
        return execution

    def fake_identity(audience: str, email: str, subject: str) -> GoogleIdentity:
        cert_req = CertificateRequest(
            httpx.Client(
                transport=httpx.MockTransport(
                    lambda _r: httpx.Response(
                        200, json={"phase6-kid": (key_dir / "public.pem").read_text()}
                    )
                )
            )
        )
        return GoogleIdentity(audience, email, subject, request=cert_req)

    class _OidcAnalystPolicy:
        async def authorize(self, scope: dict[str, Any]) -> AccessDecision:
            headers = dict(scope.get("headers") or ())
            raw_auth = headers.get(b"authorization", b"").decode("latin1")
            if not raw_auth.startswith("Bearer "):
                return AccessDecision(False, status=401)
            cert_req = CertificateRequest(
                httpx.Client(
                    transport=httpx.MockTransport(
                        lambda _r: httpx.Response(
                            200, json={"phase6-kid": (key_dir / "public.pem").read_text()}
                        )
                    )
                )
            )
            try:
                claims = id_token.verify_oauth2_token(
                    raw_auth[7:], cert_req, audience="https://vam-api.synthetic"
                )
                ok = claims.get("sub") == "999888" and claims.get("email") == "analyst@wfp.org"
                return AccessDecision(ok, "oidc:analyst@wfp.org" if ok else None)
            except ValueError:
                return AccessDecision(False, status=401)
            finally:
                cert_req.close()

    with (
        patch.object(execution_server, "execution_transports", fake_transports),
        patch.object(execution_server, "compose_execution", fake_compose_execution),
        patch.object(execution_server, "execution_identity", fake_identity),
    ):
        # 3a. deny-all-v1 rejects unauthenticated calls with 403
        denied_api = build_packaged_app(
            "api",
            mb_env,
            provider_factory=fake_providers,
            policy_factory=configured_policy,
            spec=spec,
        )
        with TestClient(denied_api) as client:
            res_403 = client.get("/api/v1/market-bulletin/sessions")
            assert res_403.status_code == 403
            assert res_403.json()["error"]["message"] == "Market Bulletin access is not authorized"

        # 3b. public-shared-v1 on standalone api serves product endpoints & blocks machine endpoints
        shared_api = build_packaged_app(
            "api",
            {**mb_env, "MB_ACCESS_POLICY": "public-shared-v1"},
            provider_factory=fake_providers,
            policy_factory=configured_policy,
            spec=spec,
        )
        with TestClient(shared_api) as client:
            assert client.get("/api/v1/market-bulletin/health").status_code == 200
            assert client.get("/api/v1/market-bulletin/sessions").status_code == 200
            assert client.post("/api/v1/execute", json={}).status_code == 404
            assert client.post("/api/v1/reconcile", json={}).status_code == 404
            cors_opt = client.options(
                "/api/v1/market-bulletin/countries/Sudan/baskets/secondary",
                headers={
                    "Origin": "https://vam-web.synthetic",
                    "Access-Control-Request-Method": "DELETE",
                },
            )
            assert cors_opt.status_code == 200
            assert "DELETE" in cors_opt.headers["access-control-allow-methods"]

        # 3c. OIDC analyst policy scopes `mb_principal` + end-to-end API -> Reconciler -> Worker flow
        oidc_api = build_packaged_app(
            "api",
            mb_env,
            provider_factory=fake_providers,
            policy_factory=lambda _env, **_kw: _OidcAnalystPolicy(),
            spec=spec,
        )

        @oidc_api.state.mb_http.get("/market-bulletin/_principal_probe")
        def _principal_probe(request: Request) -> dict[str, Any]:
            return {"principal": request.scope.get("mb_principal")}

        worker_app = build_packaged_app(
            "worker",
            mb_env,
            provider_factory=fake_providers,
            spec=spec,
        )
        reconciler_app = build_packaged_app(
            "reconciler",
            mb_env,
            provider_factory=fake_providers,
            spec=spec,
        )

        analyst_token = _sign_oidc_jwt(
            key_dir,
            aud="https://vam-api.synthetic",
            sub="999888",
            email="analyst@wfp.org",
        )
        worker_token = _sign_oidc_jwt(
            key_dir,
            aud="https://mb-worker.synthetic",
            sub="111222",
            email="mb-delivery@synthetic-vam.iam.gserviceaccount.com",
        )
        reconciler_token = _sign_oidc_jwt(
            key_dir,
            aud="https://mb-reconciler.synthetic",
            sub="333444",
            email="mb-scheduler@synthetic-vam.iam.gserviceaccount.com",
        )

        with (
            TestClient(oidc_api) as api_client,
            TestClient(worker_app) as worker_client,
            TestClient(reconciler_app) as reconciler_client,
        ):
            assert api_client.get("/api/v1/market-bulletin/sessions").status_code == 401
            auth_headers = {"Authorization": analyst_token}
            probe = api_client.get("/api/v1/market-bulletin/_principal_probe", headers=auth_headers)
            assert probe.status_code == 200
            assert probe.json() == {"principal": "oidc:analyst@wfp.org"}

            scope_res = api_client.post(
                "/api/v1/market-bulletin/validate-scope",
                headers=auth_headers,
                json={
                    "request_id": str(uuid4()),
                    "country": "Sudan",
                    "time_period": "2026-03",
                    "language": "en",
                    "include_secondary_basket": False,
                    "enabled_modules": [],
                },
            )
            assert scope_res.status_code == 200
            created = api_client.post(
                "/api/v1/market-bulletin/sessions",
                headers=auth_headers,
                json={
                    "request_id": str(uuid4()),
                    "validated_scope_id": scope_res.json()["validation_id"],
                    "scope_sha256": scope_res.json()["scope_sha256"],
                },
            )
            assert created.status_code == 202
            session_id = created.json()["session_id"]

            # Machine OIDC boundaries reject unauthenticated and cross-audience tokens
            assert reconciler_client.post("/reconcile", json={"version": 1}).status_code == 401
            assert (
                reconciler_client.post(
                    "/reconcile",
                    headers={"Authorization": worker_token},
                    json={"version": 1},
                ).status_code
                == 401
            )
            assert (
                worker_client.post(
                    "/execute",
                    headers={"Authorization": reconciler_token},
                    json={"version": 1},
                ).status_code
                == 401
            )

            # Reconciler dispatches outbox row to Cloud Tasks transport
            rec_ok = reconciler_client.post(
                "/reconcile",
                headers={"Authorization": reconciler_token},
                json={"version": 1},
            )
            assert rec_ok.status_code == 200
            assert rec_ok.json()["sent"] == 1
            assert len(enqueued_tasks) == 1

            raw_task_body = base64.b64decode(
                enqueued_tasks[0]["task"]["httpRequest"]["body"]
            ).decode("utf-8")
            msg = DispatchMessage.model_validate_json(raw_task_body)
            assert str(msg.session_id) == str(session_id)

            # Worker executes dispatched message synchronously and transitions session to ready_for_drafting
            exec_ok = worker_client.post(
                "/execute",
                headers={
                    "Authorization": worker_token,
                    "Content-Type": "application/json",
                },
                content=raw_task_body,
            )
            assert exec_ok.status_code == 204

            final_sess = api_client.get(
                f"/api/v1/market-bulletin/sessions/{session_id}",
                headers=auth_headers,
            )
            assert final_sess.status_code == 200
            assert final_sess.json()["status"] == "ready_for_drafting"


def test_supervisor_and_entrypoint_multi_service_cli_contracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Supervisor command construction with and without --service
    captured_commands: list[list[str]] = []
    monkeypatch.setattr(
        mfi_supervisor,
        "supervise",
        lambda cmd: captured_commands.append(cmd) or 0,
    )
    assert mfi_supervisor.main(["worker"]) == 0
    assert mfi_supervisor.main(["worker", "--service", "market_bulletin"]) == 0
    assert mfi_supervisor.main(["migrate", "--service", "market_bulletin"]) == 0
    assert captured_commands == [
        [sys.executable, "-m", "app.mfi_entrypoint", "worker"],
        [sys.executable, "-m", "app.mfi_entrypoint", "worker", "--service", "market_bulletin"],
        [sys.executable, "-m", "app.mfi_entrypoint", "migrate", "--service", "market_bulletin"],
    ]

    # Entrypoint migrate / preflight for single service vs --service all
    db_calls: list[tuple[bool, str]] = []

    def fake_db_command(_env: dict[str, str], *, migrate: bool, spec: Any = None) -> None:
        db_calls.append((migrate, spec.service_id))

    from app import mfi_migrate

    monkeypatch.setattr(mfi_migrate, "database_command", fake_db_command)

    # Single-service default (`mfi`) and explicit `market_bulletin`
    buf = io.StringIO()
    with redirect_stdout(buf):
        mfi_entrypoint.main(
            ["migrate"],
            env={"MFI_MIGRATION_DSN": "postgresql://owner/db", "MFI_POSTGRES_SCHEMA": "mfi_dedicated"},
        )
    assert json.loads(buf.getvalue()) == {"status": "passed", "role": "migrate", "service": "mfi"}

    buf = io.StringIO()
    with redirect_stdout(buf):
        mfi_entrypoint.main(
            ["preflight", "--service", "market_bulletin"],
            env={"MB_POSTGRES_DSN": "postgresql://rt/db", "MB_POSTGRES_SCHEMA": "mb_dedicated"},
        )
    assert json.loads(buf.getvalue()) == {
        "status": "passed",
        "role": "preflight",
        "service": "market_bulletin",
    }

    # `--service all` with both services configured
    db_calls.clear()
    buf = io.StringIO()
    with redirect_stdout(buf):
        mfi_entrypoint.main(
            ["migrate", "--service", "all"],
            env={
                "MFI_MIGRATION_DSN": "postgresql://owner/db",
                "MFI_POSTGRES_SCHEMA": "mfi_dedicated",
                "MB_MIGRATION_DSN": "postgresql://owner/db",
                "MB_POSTGRES_SCHEMA": "mb_dedicated",
            },
        )
    assert json.loads(buf.getvalue()) == {
        "status": "passed",
        "role": "migrate",
        "services": ["mfi", "market_bulletin"],
    }
    assert db_calls == [(True, "mfi"), (True, "market_bulletin")]

    # `--service all` with only Market Bulletin configured
    db_calls.clear()
    buf = io.StringIO()
    with redirect_stdout(buf):
        mfi_entrypoint.main(
            ["preflight", "--service", "all"],
            env={
                "MB_POSTGRES_DSN": "postgresql://rt/db",
                "MB_POSTGRES_SCHEMA": "mb_dedicated",
            },
        )
    assert json.loads(buf.getvalue()) == {
        "status": "passed",
        "role": "preflight",
        "services": ["market_bulletin"],
    }
    assert db_calls == [(False, "market_bulletin")]

    # `--service all` fails closed when zero services have DSN + schema
    with pytest.raises(ValueError, match="No HITL services configured"):
        mfi_entrypoint.main(["migrate", "--service", "all"], env={})
    with pytest.raises(ValueError, match="No HITL services configured"):
        mfi_entrypoint.main(
            ["preflight", "--service", "all"],
            env={"MB_POSTGRES_SCHEMA": "mb_dedicated"},
        )

    # `--service all` is rejected for non-DB roles
    with pytest.raises(ValueError, match="Unknown HITL service 'all'"):
        mfi_entrypoint.main(["worker", "--service", "all"], env={})

    # `legacy-api` disables both MFI_ENABLED and MB_ENABLED; `vam-api` checks both gateways
    import uvicorn

    monkeypatch.setattr(uvicorn, "run", lambda *_a, **_kw: None)
    monkeypatch.setenv("MFI_ENABLED", "true")
    monkeypatch.setenv("MB_ENABLED", "true")
    mfi_entrypoint.main(["legacy-api"], env={"PORT": "8080"})
    assert os.environ["MFI_ENABLED"] == "false"
    assert os.environ["MB_ENABLED"] == "false"

    mfi_entrypoint.main(["vam-api"], env={"PORT": "8080"})

    # Verify local_mvp.preflight() surfaces mb_model_provider fallback & override
    import local_mvp

    monkeypatch.setattr(local_mvp, "load_environment", lambda: ROOT)
    monkeypatch.setenv("LOCAL_MODE", "true")
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "")
    monkeypatch.delenv("MB_MODEL_PROVIDER", raising=False)
    pf_default = local_mvp.preflight()
    assert pf_default["mb_model_provider"] is None

    monkeypatch.setenv("MB_MODEL_PROVIDER", "vertex_maas")
    pf_override = local_mvp.preflight()
    assert pf_override["mb_model_provider"] == "vertex_maas"


# ---------------------------------------------------------------------------
# 4. Production Frontend Bundle & `deploy/market-bulletin-hitl/` Manifests
# ---------------------------------------------------------------------------


def test_production_frontend_vite_bundle_bakes_api_origin_without_dev_leak(
    tmp_path: Path,
) -> None:
    node_bin = shutil.which("node")
    vite_js = ROOT / "frontend/node_modules/vite/bin/vite.js"
    assert node_bin is not None, "Node.js is required for frontend bundle verification"
    assert vite_js.is_file(), "frontend/node_modules/vite/bin/vite.js must be installed"

    out_dir = tmp_path / "vite_prod_dist"
    expected_api = "https://vam-api.example.org"
    build_env = frontend_environment(dict(os.environ), expected_api)

    result = subprocess.run(
        [node_bin, str(vite_js), "build", "--outDir", str(out_dir), "--emptyOutDir"],
        cwd=ROOT / "frontend",
        env=build_env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, f"Vite build failed:\n{result.stdout}\n{result.stderr}"

    index_html = (out_dir / "index.html").read_text(encoding="utf-8")
    assert 'id="root"' in index_html

    js_files = list((out_dir / "assets").glob("*.js"))
    assert js_files, "Expected compiled JS assets in dist/assets"
    combined_js = "\n".join(js.read_text(encoding="utf-8") for js in js_files)
    assert expected_api in combined_js
    assert "http://127.0.0.1:8000" not in combined_js

    probe_sh = (ROOT / "scripts/frontend_container_probe.sh").read_text(encoding="utf-8")
    assert "http://127.0.0.1:8080/price-bulletin" in probe_sh
    assert "cmp /tmp/frontend-index /tmp/frontend-pb" in probe_sh


def test_market_bulletin_cloud_run_manifests_and_offline_terraform_validation(
    tmp_path: Path,
) -> None:
    mb_deploy = ROOT / "deploy/market-bulletin-hitl"
    env_example = (mb_deploy / "runtime.env.example").read_text(encoding="utf-8")
    required_env_tokens = (
        "MB_ENABLED=true",
        "MB_POSTGRES_DSN=",
        "MB_POSTGRES_SCHEMA=mb_dedicated",
        "MB_MIGRATION_DSN=",
        "MB_RUNTIME_DB_USER=",
        "MB_TASKS_PROJECT=",
        "MB_TASKS_REGION=",
        "MB_TASKS_QUEUE=",
        "MB_WORKER_URL=",
        "MB_WORKER_AUDIENCE=",
        "MB_WORKER_EMAIL=",
        "MB_WORKER_SUBJECT=",
        "MB_RECONCILER_EMAIL=",
        "MB_RECONCILER_SUBJECT=",
        "MB_RECONCILER_AUDIENCE=",
        "MB_ARTIFACT_BUCKET=",
        "MB_ARTIFACT_PREFIX=market-bulletin/prod",
        "MB_ACCESS_POLICY=deny-all-v1",
        "MB_CREDENTIAL_PROVIDER=cloud-run-metadata",
        "MB_RUNTIME_EMAIL=",
        "MB_RUNTIME_PROJECT=",
        "MB_MODEL_PROVIDER=",
        "PRICE_CACHE_BACKEND=postgres",
        "PRICE_CACHE_DATABASE_URL=",
        "WFP_V2_API_KEY=",
        "WFP_V2_API_SECRET=",
        "WFP_V2_API_BASE_URL=",
        "WFP_V2_TOKEN_URL=",
        "WFP_V2_API_SCOPE=",
        "TE_API_KEY=",
        "RELIEFWEB_APPNAME=",
        "SEERIST_API_KEY=",
    )
    for token in required_env_tokens:
        assert token in env_example, f"Missing {token!r} in runtime.env.example"

    contract = json.loads((mb_deploy / "runtime-contract.json").read_text(encoding="utf-8"))
    assert contract["service"] == "market_bulletin"
    assert contract["env_prefix"] == "MB"
    assert contract["worker"] == {
        "processes": 1,
        "concurrency": 1,
        "application_budget_seconds": 280,
        "local_lease_max_seconds": 300,
        "host_request_timeout_seconds": 295,
        "task_dispatch_deadline_seconds": 300,
    }
    assert contract["shutdown"]["uvicorn_graceful_seconds"] == 8
    assert contract["shutdown"]["supervisor_process_group_kill_seconds"] == 9
    assert contract["startup_probe"] == "TCP only"
    assert (mb_deploy / "README.md").is_file()

    tf_dir = mb_deploy / "terraform"
    for tf_name in (
        "versions.tf",
        "variables.tf",
        "main.tf",
        "iam.tf",
        "tests/offline.tftest.hcl",
    ):
        assert (tf_dir / tf_name).is_file(), f"Missing terraform/{tf_name}"

    main_tf = (tf_dir / "main.tf").read_text(encoding="utf-8")
    iam_tf = (tf_dir / "iam.tf").read_text(encoding="utf-8")
    vars_tf = (tf_dir / "variables.tf").read_text(encoding="utf-8")
    assert '"--service", "market_bulletin"' in main_tf
    assert '["migrate", "--service", "market_bulletin"]' in main_tf
    assert '"295s"' in main_tf
    assert "max_instance_request_concurrency = each.key == \"api\" ? 8 : 1" in main_tf
    assert "@sha256:[a-f0-9]{64}$" in main_tf
    assert "allAuthenticatedUsers" in main_tf
    for secret_var in (
        "runtime_dsn_secret",
        "migration_dsn_secret",
        "seerist_secret",
        "price_cache_dsn_secret",
        "wfp_api_key_secret",
        "wfp_api_secret_secret",
        "te_api_key_secret",
    ):
        assert f'variable "{secret_var}"' in vars_tf
    assert "roles/secretmanager.secretAccessor" in iam_tf

    dockerfile_text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "MFI_ENABLED=false" in dockerfile_text
    assert "MB_ENABLED=false" in dockerfile_text

    cloudbuild_text = (ROOT / "deploy/vam-unified-v2/cloudbuild.yaml").read_text(
        encoding="utf-8"
    )
    assert "app.hitl_runtime" in cloudbuild_text
    assert "hasattr(app.api.app.state, 'mfi_gateway')" in cloudbuild_text
    assert "hasattr(app.api.app.state, 'mb_gateway')" in cloudbuild_text
    assert "_MB_DEPLOY_ENABLED:" in cloudbuild_text
    assert "_MB_NAME_PREFIX: vam-mb-v2" in cloudbuild_text
    assert "/api/v1/market-bulletin/health" in cloudbuild_text

    terraform_bin = shutil.which("terraform")
    if terraform_bin is not None:
        fmt_res = subprocess.run(
            [terraform_bin, f"-chdir={tf_dir}", "fmt", "-check"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert fmt_res.returncode == 0, fmt_res.stdout + fmt_res.stderr
        tf_data = tmp_path / "tf_data"
        tf_env = {
            **os.environ,
            "TF_DATA_DIR": str(tf_data),
            "TF_IN_AUTOMATION": "1",
        }
        init_res = subprocess.run(
            [terraform_bin, f"-chdir={tf_dir}", "init", "-backend=false", "-input=false"],
            env=tf_env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if init_res.returncode == 0:
            test_res = subprocess.run(
                [terraform_bin, f"-chdir={tf_dir}", "test"],
                env=tf_env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            assert test_res.returncode == 0, test_res.stdout + test_res.stderr
