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
    "app/services/seasonal_outlook/calls.py",
    "app/services/seasonal_outlook/config.py",
    "app/services/seasonal_outlook/storage.py",
    "app/services/seasonal_outlook/exports.py",
    "app/services/price_cache/config.py",
    "app/services/price_cache/sql_repository.py",
}
ALLOWED_FASTAPI_ROUTERS = {
    "app/services/mfi_drafter/router.py",
    "app/services/mfi_drafter/http.py",
    "app/services/market_monitor/router.py",
    "app/services/seasonal_outlook/router.py",
}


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
    node_area = "/nodes/" in f"/{rel}"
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
                elif rel.startswith("app/services/mfi_drafter/") or rel.startswith("app/shared/"):
                    errors.append("computed dynamic import cannot be boundary-checked")
            if (
                node_area
                and rel.startswith("app/services/mfi_drafter/")
                and isinstance(func, ast.Attribute)
                and func.attr
                in {"generate", "generate_content", "count_tokens", "invoke_model"}
            ):
                errors.append("node calls a provider directly; use shared LLM client")
        for name in imports:
            if name == "streamlit" or name.startswith("streamlit."):
                errors.append("Streamlit is forbidden")
            if (
                rel.startswith("app/services/mfi_drafter/")
                or rel.startswith("app/shared/infrastructure/")
                or rel.startswith("app/shared/persistence/")
            ) and any(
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
            ):
                errors.append("MFI HITL boundary imports legacy VAM module or sibling drafter")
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
            if shared and (name == "app.services" or name.startswith("app.services.")):
                errors.append("shared imports product service")
            if shared and name in {"app.api", "app.bootstrap", "app.worker", "app.preflight"}:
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
                and (name == "fastapi" or name.startswith("fastapi."))
            ):
                errors.append("application service depends on HTTP framework")
            if rel.startswith("app/services/") and name in {
                "app.api",
                "app.bootstrap",
                "app.shared.infrastructure.factory",
            }:
                errors.append("service imports application composition or adapter selection")
            if (
                not provider_area
                and any(f".infrastructure.{area}" in name for area in PROVIDER_AREAS)
                and not rel.endswith("shared/infrastructure/factory.py")
            ):
                errors.append("only infrastructure factory may select model adapter")
        if (
            not provider_area
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value.startswith(
                (
                    "gs://",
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
                    "ANTHROPIC_",
                )
            )
        ):
            errors.append("provider configuration outside model adapter boundary")
        if (
            shared
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value.startswith("app.services")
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
