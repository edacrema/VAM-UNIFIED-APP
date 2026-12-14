"""Namespace contracts: no legacy shims, no SDK core dependency, exact name map."""

import importlib
import importlib.util
import json
from pathlib import Path

import pytest

from scripts.check_architecture import inspect_python
from scripts.check_refactor_baseline import expected_snapshot

ROOT = Path(__file__).resolve().parents[2]


def test_new_namespace_imports_and_freed_vam_paths():
    for name in (
        "infrastructure.factory",
        "infrastructure.execution",
        "infrastructure.telemetry",
        "persistence.ports",
        "persistence.records",
        "llm.structured",
        "llm.structured_types",
        "context.articles.models",
        "context.articles.retrievers",
        "documents.rich_text.schema",
        "documents.rich_text.codec",
        "documents.rich_text.docx",
    ):
        module = importlib.import_module("app.shared." + name)
        assert Path(module.__file__).resolve().is_relative_to(ROOT / "app/shared")
    for name in (
        "documents.schema",
        "documents.codec",
        "infrastructure.ports",
    ):
        assert importlib.util.find_spec("app.shared." + name) is None, name
    for retained_shared in (
        "config",
        "countries",
        "documents.blocks",
    ):
        assert importlib.util.find_spec("app.shared." + retained_shared) is not None, retained_shared
    for retired_legacy in (
        "cloud",
        "util",
        "runs",
        "llm.client",
        "context.news",
        "context.retrievers",
        "documents.docx",
    ):
        assert importlib.util.find_spec("app.shared." + retired_legacy) is None, retired_legacy


def test_baseline_only_authorizes_enumerated_relocated_names():
    historical = json.loads(
        (ROOT / "contracts/refactor-baseline-v1.json").read_text(encoding="utf-8")
    )
    current = expected_snapshot()
    old_names = historical["persistent_identity"]["python_names"]
    names = current["persistent_identity"]["python_names"]
    assert set(names) == set(old_names)
    assert names["CanonicalDocument"] == "app.shared.documents.rich_text.schema.CanonicalDocument"
    assert names["PreparationState"] == "app.services.mfi_drafter.state.PreparationState"
    assert names["DraftState"] == "app.services.mfi_drafter.state.DraftState"
    current["persistent_identity"]["python_names"] = old_names
    assert current == historical


@pytest.mark.parametrize(
    "source",
    [
        "from app.services.mfi_drafter import schemas",
        "importlib.import_module('app.services.mfi_drafter.graph')",
        "from app.shared.infrastructure.developer.llm import GeminiDeveloperProvider",
    ],
)
def test_new_shared_boundary_rejects_product_and_provider_selection(source):
    assert inspect_python("backend/app/shared/persistence/records.py", source)
