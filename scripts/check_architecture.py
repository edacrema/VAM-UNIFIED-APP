"""Static dependency rules across unified VAM + MFI HITL and frontend."""

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VENDOR = (
    "google",
    "vertexai",
    "google_genai",
    "google.cloud",
    "boto3",
    "botocore",
    "openai",
    "anthropic",
)
PROVIDER_AREAS = ("gcp", "developer", "gemini", "providers")
VAM_LEGACY_PROVIDER_PATHS = {
    "app/shared/cloud.py",
    "app/shared/config.py",
    "app/shared/llm/errors.py",
    "app/shared/llm/settings.py",
    "app/shared/llm/vertex.py",
    "app/shared/llm/tracing.py",
    "app/shared/runs/store.py",
}
APP_ROOT_FORBIDDEN_FACTORY_IMPORTS = {
    "app.shared.infrastructure.factory.packaged_providers",
    "app.shared.infrastructure.factory.execution_tasks_config",
}
APP_ROOT_FORBIDDEN_CLOUD_TOKENS = (
    "TASKS_PROJECT",
    "TASKS_REGION",
    "TASKS_QUEUE",
    "RUNTIME_EMAIL",
    "RUNTIME_PROJECT",
    "CREDENTIAL_PROVIDER",
    "metadata.google.internal",
    "cloud-run-metadata",
    ".iam.gserviceaccount.com",
    "cloudtasks.googleapis.com",
    "googleapis.com/oauth2",
    "s3://",
    "arn:aws:",
    "amazonaws.com",
)
ALLOWED_FASTAPI_ROUTERS = {
    "app/services/mfi_drafter/router.py",
    "app/services/mfi_drafter/http.py",
    "app/services/market_monitor/router.py",
    "app/services/market_monitor/hitl/http.py",
    "app/services/seasonal_outlook/http.py",
}
HITL_MFI_DRAFTER_PREFIX = "app/services/mfi_drafter/"
HITL_MARKET_BULLETIN_PREFIX = "app/services/market_monitor/hitl/"
HITL_SEASONAL_OUTLOOK_PREFIX = "app/services/seasonal_outlook/"
SEASONAL_MODEL_GATEWAY = "app/services/seasonal_outlook/model_gateway.py"
HITL_PURE_MARKET_MONITOR_FILES = {
    "app/services/market_monitor/i18n.py",
    "app/services/market_monitor/basket_calculation.py",
    "app/services/market_monitor/features.py",
    "app/services/market_monitor/price_backfill.py",
    "app/services/market_monitor/basket_ui.py",
}
HITL_PURE_MARKET_MONITOR_MODULES = (
    "app.services.market_monitor.i18n",
    "app.services.market_monitor.basket_calculation",
    "app.services.market_monitor.features",
    "app.services.market_monitor.price_backfill",
    "app.services.market_monitor.basket_ui",
)
MARKET_DATA_ADAPTER_PREFIX = "app/shared/infrastructure/market_data/"
HITL_DIRECT_IO_LIBRARIES = (
    "requests",
    "httpx",
    "sqlalchemy",
    "data_bridges_client",
)
HITL_FORBIDDEN_IO_AND_DB_LIBRARIES = (
    *HITL_DIRECT_IO_LIBRARIES,
    "sqlite3",
    "psycopg",
)
FORBIDDEN_SERVICE_COMPOSITION_MODULES = (
    "app.api",
    "app.bootstrap",
    "app.hitl_runtime",
    "app.mfi_host",
    "app.execution_server",
    "app.execution_http",
    "app.mfi_entrypoint",
    "app.mfi_migrate",
    "app.mfi_access",
    "app.mfi_supervisor",
    "app.shared.infrastructure.factory",
)


def _is_price_cache_module(name: str) -> bool:
    return name == "app.services.price_cache" or name.startswith(
        "app.services.price_cache."
    )


def _is_allowed_hitl_market_monitor_import(name: str) -> bool:
    if name == "app.services.market_monitor.hitl" or name.startswith(
        "app.services.market_monitor.hitl."
    ):
        return True
    return any(
        name == mod or name.startswith(mod + ".")
        for mod in HITL_PURE_MARKET_MONITOR_MODULES
    )


def _normalize_rel(path: str) -> str:
    clean = path.replace("\\", "/")
    if clean.startswith("backend/"):
        return clean.removeprefix("backend/")
    return clean


def inspect_python(path: str, source: str) -> list[str]:
    rel = _normalize_rel(path)
    errors = []
    tree = ast.parse(source)
    provider_area = (
        any(f"/shared/infrastructure/{area}/" in f"/{rel}" for area in PROVIDER_AREAS)
        or rel in VAM_LEGACY_PROVIDER_PATHS
    )
    shared = "/shared/" in f"/{rel}"
    app_root = rel.startswith("app/") and "/" not in rel.removeprefix("app/")
    node_area = "/nodes/" in f"/{rel}"
    hitl_mfi_drafter = rel.startswith(HITL_MFI_DRAFTER_PREFIX)
    hitl_market_bulletin = (
        rel.startswith(HITL_MARKET_BULLETIN_PREFIX)
        or rel in HITL_PURE_MARKET_MONITOR_FILES
    )
    hitl_seasonal_outlook = rel.startswith(HITL_SEASONAL_OUTLOOK_PREFIX)
    market_data_adapter = rel.startswith(MARKET_DATA_ADAPTER_PREFIX)
    module_parts = rel.removesuffix(".py").split("/")
    module_parts = (
        module_parts[module_parts.index("app") :]
        if "app" in module_parts
        else module_parts
    )
    dynamic_names = {"__import__"}
    for statement in ast.walk(tree):
        if isinstance(statement, ast.ImportFrom) and statement.module == "importlib":
            dynamic_names.update(
                alias.asname or alias.name
                for alias in statement.names
                if alias.name == "import_module"
            )
    for node in ast.walk(tree):
        imports = []
        if isinstance(node, ast.Import):
            imports = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                base = ".".join(module_parts[: -node.level] + ([base] if base else []))
            imports = [base, *(base + "." + alias.name for alias in node.names)]
            if shared and node.level and "services" in (node.module or ""):
                errors.append("shared imports a service relatively")
        elif isinstance(node, ast.Call):
            func = node.func
            if (isinstance(func, ast.Name) and func.id in dynamic_names) or (
                isinstance(func, ast.Attribute) and func.attr == "import_module"
            ):
                if (
                    node.args
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                ):
                    imports = [node.args[0].value]
                elif (
                    hitl_market_bulletin
                    or hitl_seasonal_outlook
                    or rel.startswith(("app/services/mfi_drafter/", "app/shared/"))
                ):
                    errors.append("computed dynamic import cannot be boundary-checked")
            if (
                node_area
                and (
                    rel.startswith("app/services/mfi_drafter/")
                    or hitl_market_bulletin
                    or hitl_seasonal_outlook
                )
                and isinstance(func, ast.Attribute)
                and func.attr
                in {"generate", "generate_content", "count_tokens", "invoke_model"}
            ):
                errors.append("node calls a provider directly; use shared LLM client")
            if (
                hitl_seasonal_outlook
                and rel != SEASONAL_MODEL_GATEWAY
                and isinstance(func, ast.Attribute)
                and func.attr
                in {"generate", "generate_content", "count_tokens", "invoke_model"}
            ):
                errors.append(
                    "Seasonal Outlook module calls ModelProvider directly outside model_gateway.py"
                )
            if app_root and any(
                kw.arg == "runtime_mode"
                and isinstance(kw.value, ast.Constant)
                and kw.value.value == "gcp"
                for kw in node.keywords
            ):
                errors.append("application root hardcodes cloud vendor runtime_mode")
        for name in imports:
            if name == "streamlit" or name.startswith("streamlit."):
                errors.append("Streamlit is forbidden")
            if (
                rel.startswith(
                    (
                        "app/services/mfi_drafter/",
                        "app/shared/infrastructure/",
                        "app/shared/persistence/",
                    )
                )
                and not (market_data_adapter and _is_price_cache_module(name))
                and any(
                    name == forbidden or name.startswith(forbidden + ".")
                    for forbidden in (
                        "app.shared.llm.client",
                        "app.shared.llm.errors",
                        "app.shared.llm.profiles",
                        "app.shared.llm.protocol",
                        "app.shared.llm.schema",
                        "app.shared.llm.settings",
                        "app.shared.llm.tracing",
                        "app.shared.llm.vertex",
                        "app.shared.cloud",
                        "app.shared.runs",
                        "app.services.market_monitor",
                        "app.services.price_cache",
                        "app.services.seasonal_outlook",
                    )
                )
            ):
                errors.append("MFI HITL boundary imports legacy VAM module or sibling drafter")
            if hitl_mfi_drafter and any(
                name == lib or name.startswith(lib + ".")
                for lib in HITL_FORBIDDEN_IO_AND_DB_LIBRARIES
            ):
                errors.append(
                    "HITL MFI Drafter boundary imports direct HTTP, SQL, or external data client"
                )
            if hitl_market_bulletin:
                if any(
                    name == forbidden or name.startswith(forbidden + ".")
                    for forbidden in (
                        "app.shared.llm.client",
                        "app.shared.llm.errors",
                        "app.shared.llm.profiles",
                        "app.shared.llm.protocol",
                        "app.shared.llm.schema",
                        "app.shared.llm.settings",
                        "app.shared.llm.tracing",
                        "app.shared.llm.vertex",
                        "app.shared.cloud",
                        "app.shared.runs",
                        "app.services.mfi_drafter",
                        "app.services.price_cache",
                        "app.services.seasonal_outlook",
                    )
                ):
                    errors.append(
                        "HITL Market Bulletin boundary imports legacy VAM module or sibling service"
                    )
                if any(
                    name == lib or name.startswith(lib + ".")
                    for lib in HITL_FORBIDDEN_IO_AND_DB_LIBRARIES
                ):
                    errors.append(
                        "HITL Market Bulletin boundary imports direct HTTP, SQL, or external data client"
                    )
                if name == "app.services.market_monitor":
                    if not (
                        isinstance(node, ast.ImportFrom)
                        and len(imports) > 1
                        and all(
                            _is_allowed_hitl_market_monitor_import(item)
                            for item in imports[1:]
                        )
                    ):
                        errors.append(
                            "HITL Market Bulletin boundary imports legacy market_monitor module"
                        )
                elif name.startswith(
                    "app.services.market_monitor."
                ) and not _is_allowed_hitl_market_monitor_import(name):
                    errors.append(
                        "HITL Market Bulletin boundary imports legacy market_monitor module"
                    )
            if hitl_seasonal_outlook:
                if any(
                    name == forbidden or name.startswith(forbidden + ".")
                    for forbidden in (
                        "app.shared.llm.client",
                        "app.shared.llm.errors",
                        "app.shared.llm.profiles",
                        "app.shared.llm.protocol",
                        "app.shared.llm.schema",
                        "app.shared.llm.settings",
                        "app.shared.llm.tracing",
                        "app.shared.llm.vertex",
                        "app.shared.cloud",
                        "app.shared.runs",
                        "app.services.mfi_drafter",
                        "app.services.market_monitor",
                        "app.services.price_cache",
                    )
                ):
                    errors.append(
                        "HITL Seasonal Outlook boundary imports legacy VAM module or sibling service"
                    )
                if any(
                    name == lib or name.startswith(lib + ".")
                    for lib in HITL_FORBIDDEN_IO_AND_DB_LIBRARIES
                ):
                    errors.append(
                        "HITL Seasonal Outlook boundary imports direct HTTP, SQL, or external data client"
                    )
            if (
                rel.startswith(
                    (
                        "app/services/market_monitor/",
                        "app/services/price_cache/",
                        "app/services/seasonal_outlook/",
                    )
                )
                and (
                    name == "app.services.mfi_drafter"
                    or name.startswith("app.services.mfi_drafter.")
                )
            ):
                errors.append("Sibling drafter imports MFI HITL service")
            if not provider_area and any(
                name == prefix or name.startswith(prefix + ".") for prefix in VENDOR
            ):
                errors.append("Vendor SDK outside model adapter boundary")
            if (
                shared
                and (name == "app.services" or name.startswith("app.services."))
                and not (market_data_adapter and _is_price_cache_module(name))
            ):
                errors.append("shared imports product service")
            if shared and name in {
                "app.api",
                "app.bootstrap",
                "app.hitl_runtime",
                "app.worker",
                "app.preflight",
            }:
                errors.append("shared imports application composition")
            if (
                node_area
                and name.startswith("app.services.")
                and name.rsplit(".", 1)[-1] in {"router", "http", "worker", "graph"}
            ):
                errors.append("node imports router, http, worker or graph")
            if (
                "/services/" in f"/{rel}"
                and rel not in ALLOWED_FASTAPI_ROUTERS
                and (
                    name in {"fastapi", "starlette"}
                    or name.startswith(("fastapi.", "starlette."))
                )
            ):
                errors.append("application service depends on HTTP framework")
            if rel.startswith("app/services/") and any(
                name == mod or name.startswith(mod + ".")
                for mod in FORBIDDEN_SERVICE_COMPOSITION_MODULES
            ):
                errors.append("service imports application composition or adapter selection")
            if (
                not provider_area
                and any(f".infrastructure.{area}" in name for area in PROVIDER_AREAS)
                and not rel.endswith("shared/infrastructure/factory.py")
            ):
                errors.append("only infrastructure factory may select model adapter")
            if app_root and name in APP_ROOT_FORBIDDEN_FACTORY_IMPORTS:
                errors.append("application root imports cloud-vendor factory symbol directly")
        if (
            not provider_area
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value.startswith(
                (
                    "gs://",
                    "s3://",
                    "GOOGLE_",
                    "GEMINI_",
                    "VERTEX_",
                    "GCP_PROJECT",
                    "GCLOUD_",
                    "AWS_",
                    "BEDROCK_",
                    "OPENAI_",
                    "MFI_OPENAI_",
                    "MFI_BEDROCK_",
                    "HITL_OPENAI_",
                    "HITL_BEDROCK_",
                    "MB_OPENAI_",
                    "MB_BEDROCK_",
                    "SO_OPENAI_",
                    "SO_BEDROCK_",
                    "ANTHROPIC_",
                )
            )
        ):
            errors.append("provider configuration outside model adapter boundary")
        if (
            app_root
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and any(token in node.value for token in APP_ROOT_FORBIDDEN_CLOUD_TOKENS)
        ):
            errors.append(
                "application root contains cloud-vendor configuration or endpoint constant"
            )
        if (
            shared
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value.startswith("app.services")
            and not (market_data_adapter and _is_price_cache_module(node.value))
        ):
            errors.append("shared contains a product module reference")
    return sorted(set(errors))


def inspect_frontend(source: str) -> list[str]:
    forbidden = re.search(
        r"(?:from\s*|import\s*\(?|require\s*\()\s*['\"](?:@google|google-|firebase|@ai-sdk|@google-cloud|@aws-sdk|openai|@anthropic-ai|streamlit|vertexai)|https?://[^\s'\"]*(?:googleapis\.com|api\.openai\.com|bedrock-runtime\.|seerist\.com|api\.reliefweb\.int)|(?:GOOGLE|GEMINI|VERTEX|OPENAI|AWS|BEDROCK|ANTHROPIC|SEERIST)_\w*(?:KEY|TOKEN|CREDENTIAL|SECRET)",
        source,
    )
    return ["frontend provider/secret dependency"] if forbidden else []


def check(root: Path = ROOT) -> list[str]:
    failures = []
    app_dir = root / "app" if (root / "app").is_dir() else root / "backend/app"
    for path in app_dir.rglob("*.py"):
        if "tests" in path.relative_to(app_dir).parts:
            continue
        relative = path.relative_to(root).as_posix()
        failures.extend(
            f"{relative}: {error}"
            for error in inspect_python(relative, path.read_text(encoding="utf-8"))
        )
    if (root / "frontend/src").is_dir():
        for path in (root / "frontend/src").rglob("*"):
            if path.suffix in {".ts", ".tsx", ".js"}:
                failures.extend(
                    f"{path.relative_to(root)}: {error}"
                    for error in inspect_frontend(path.read_text(encoding="utf-8"))
                )
    # Streamlit is forbidden in every dependency manifest; frontend & MFI core lock also forbid cloud SDKs.
    for path in [root / "pyproject.toml", root / "uv.lock"]:
        if path.exists() and re.search(r'(?im)["\s]streamlit[\w./=-]*', path.read_text(encoding="utf-8")):
            failures.append(f"{path.name}: streamlit dependency is forbidden")
    for path in [
        root / "deploy/mfi-hitl/core.lock",
        root / "frontend/package.json",
        root / "frontend/package-lock.json",
    ]:
        if path.exists() and re.search(
            r'(?im)["\s](?:streamlit|google[-_.]|vertexai|@google)[\w./-]*',
            path.read_text(encoding="utf-8"),
        ):
            failures.append(f"{path.name}: forbidden dependency in core/frontend manifest")
    return failures


if __name__ == "__main__":
    findings = check()
    print("\n".join(findings) if findings else "Architecture boundaries passed")
    raise SystemExit(bool(findings))
