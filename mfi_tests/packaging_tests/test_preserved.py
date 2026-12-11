"""Preserved portions of mixed VAM tests plus shared-schema/runtime equivalence."""

import ast
import io
import json
import os
import runpy
from pathlib import Path

from docx import Document
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _legacy_market_host() -> FastAPI:
    from app.services.market_monitor.router import router as market_monitor_router

    host = FastAPI()
    host.include_router(market_monitor_router, prefix="/market-monitor")
    return host


def test_market_docx_transports(monkeypatch):
    from app.api import app
    from app.shared.runs import report_runs
    from app.shared.runs.store import MemoryStore

    assert TestClient(app).get("/market-monitor/info").status_code == 410

    monkeypatch.setattr(report_runs, "_STORE", MemoryStore("runs", missing="Run not found"))
    report_runs.create_run("export-run", service="market-monitor")
    report_runs.set_run_completed(
        "export-run",
        result={
            "country": "Testland",
            "time_period": "2025-01",
            "language": "en",
            "report_draft_sections": {"HIGHLIGHTS": "Text."},
            "visualizations": {},
        },
    )
    isolated = _legacy_market_host()
    http = TestClient(isolated).post("/market-monitor/export-docx/export-run", json={})
    local = TestClient(isolated).post("/market-monitor/export-docx/export-run", json={})
    # Exact preserved assertions from the mixed legacy test.
    assert http.status_code == local.status_code == 200
    assert local.headers["Content-Type"] == http.headers["content-type"]
    texts = [
        [p.text for p in Document(io.BytesIO(reply.content)).paragraphs] for reply in (http, local)
    ]
    assert texts[0] == texts[1] and texts[0]


def test_market_observability(monkeypatch):
    from app.api import app

    assert TestClient(app).get("/market-monitor/info").status_code == 410
    monkeypatch.setenv("LLM_TRACE_PAYLOADS", "true")
    monkeypatch.setenv("LLM_TRACE_GCS_URI", "gs://private-secret-bucket/traces")
    isolated = _legacy_market_host()
    for path in ("/market-monitor/info", "/market-monitor/health"):
        payload = TestClient(isolated).get(path).json()
        config = payload["llm_observability"]
        assert config["payload_capture_enabled"] is True
        assert config["payload_storage_configured"] is True
        assert config["retention_days"] == 30
        assert "private-secret-bucket" not in json.dumps(payload)


def test_preserved_model_boundaries():
    root = Path(os.environ["MFI_PACKAGING_TREE"])
    mm = [
        root / "app/services/market_monitor/graph.py",
        root / "app/services/market_monitor/service.py",
        *sorted((root / "app/services/market_monitor/nodes").glob("*.py")),
    ]
    for path in mm:
        direct_invocations = [
            line.strip()
            for line in path.read_text(encoding="utf-8").splitlines()
            if ".invoke(" in line and "agent.invoke(" not in line
        ]
        assert direct_invocations == []
    # The combined interpreter may contain Google SDKs for existing VAM
    # services. HITL domain still cannot import or choose them.
    forbidden = ("google", "vertexai", "langchain_google_vertexai")
    hitl_packages = [root / "app/services/mfi_drafter"]
    for extra_pkg in (
        root / "app/services/market_monitor/hitl",
        root / "app/services/seasonal_outlook",
    ):
        if extra_pkg.is_dir():
            hitl_packages.append(extra_pkg)
    for pkg_dir in hitl_packages:
        for path in pkg_dir.rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(node, ast.Import):
                    assert all(not n.name.startswith(forbidden) for n in node.names), path
                if isinstance(node, ast.ImportFrom):
                    assert not (node.module or "").startswith(forbidden), path
    permitted = {
        "app/shared/infrastructure/gcp/sdk_runner.py",
        "app/shared/infrastructure/gcp/managed_sdk_runner.py",
        "app/shared/infrastructure/developer/sdk_runner.py",
        "app/shared/infrastructure/gemini/sdk_common.py",
    }
    for path in (root / "app").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            model_import = isinstance(node, ast.ImportFrom) and (
                (node.module or "").startswith("google.genai")
                or (node.module == "google" and any(n.name == "genai" for n in node.names))
            )
            if model_import:
                relative = path.relative_to(root).as_posix()
                assert relative.startswith("app/shared/llm/") or relative in permitted, relative


def test_reused_shared_modules_match_runtime_contract():
    from app.shared import countries
    from app.shared.documents.blocks import ReportBlock

    root = Path(__file__).resolve().parents[2] / "app/shared"
    old = runpy.run_path(str(root / "countries.py"))
    assert countries.COUNTRY_ALIASES == old["COUNTRY_ALIASES"]
    assert countries.COUNTRY_NAME_TO_ISO3 == old["COUNTRY_NAME_TO_ISO3"]
    for name in countries.COUNTRY_ALIASES | countries.COUNTRY_NAME_TO_ISO3:
        for function in ("normalize_country_name", "resolve_country"):

            def observe(call, country=name):
                try:
                    return ("value", call(country))
                except ValueError as error:
                    return ("error", str(error))

            assert observe(getattr(countries, function)) == observe(old[function])
    assert countries.supported_country_options() == old["supported_country_options"]()
    original = runpy.run_path(str(root / "documents/blocks.py"))["ReportBlock"]
    assert ReportBlock.model_json_schema() == original.model_json_schema()
    for kind in (
        "heading",
        "paragraph",
        "figure",
        "references",
        "table",
        "limitation_box",
        "methodology_note",
    ):
        payload = {"type": kind, "text": "Exact text", "meta": {"source": "synthetic"}}
        assert (
            ReportBlock.model_validate(payload).model_dump()
            == original.model_validate(payload).model_dump()
        )
