"""Preserved model boundary and shared-schema/runtime equivalence checks."""

import ast
import os
import runpy
from pathlib import Path

from fastapi.testclient import TestClient


def test_legacy_market_monitor_endpoints_are_retired():
    from app.api import app

    for path in ("/market-monitor/info", "/market-monitor/health"):
        reply = TestClient(app).get(path)
        assert reply.status_code == 410
        assert reply.json()["code"] == "legacy_market_monitor_retired"


def test_preserved_model_boundaries():
    root = Path(os.environ["MFI_PACKAGING_TREE"])
    # HITL domains cannot import or choose cloud/vendor SDKs directly.
    forbidden = ("google", "vertexai", "langchain_google_vertexai")
    hitl_packages = [
        root / "app/services/mfi_drafter",
        root / "app/services/market_monitor",
        root / "app/services/seasonal_outlook",
    ]
    for pkg_dir in hitl_packages:
        if not pkg_dir.is_dir():
            continue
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
                assert relative in permitted, relative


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
