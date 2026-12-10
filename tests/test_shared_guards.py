"""Guards for the shared layer: code in app/shared serves every drafter and depends on none of them."""
from __future__ import annotations

import ast
from pathlib import Path

SHARED = Path(__file__).resolve().parents[1] / "app" / "shared"
SANCTIONED_MARKET_DATA_PREFIX = "app/shared/infrastructure/market_data/"


def _is_sanctioned_price_cache_bridge(rel_path: str, module: str) -> bool:
    return rel_path.startswith(SANCTIONED_MARKET_DATA_PREFIX) and (
        module == "app.services.price_cache"
        or module.startswith("app.services.price_cache.")
    )


def _imported_modules(path: Path) -> list[str]:
    modules = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), str(path))):
        if isinstance(node, ast.Import):
            modules += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            prefix = "." * node.level
            modules.append(prefix + (node.module or ""))
    return modules


def test_shared_code_imports_no_drafter() -> None:
    offenders = [
        f"{rel}: {module}"
        for path in SHARED.rglob("*.py")
        if (rel := path.relative_to(SHARED.parents[1]).as_posix())
        for module in _imported_modules(path)
        if (
            module.startswith("app.services")
            or module.lstrip(".").startswith("services")
        )
        and not _is_sanctioned_price_cache_bridge(rel, module)
    ]
    assert offenders == []
