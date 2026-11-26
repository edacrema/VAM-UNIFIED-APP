"""Shared LLM namespace.

MFI HITL imports neutral protocol/diagnostic modules (`diagnostics`, `structured_types`, etc.)
without pulling VAM v1 runtime clients (`client`, `vertex`, `settings`, `tracing`) into memory.
VAM v1 package-level re-exports resolve lazily via PEP 562 `__getattr__`.
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "EMPTY",
    "FilePart",
    "INVALID_JSON",
    "LLMCallDiagnostic",
    "LLMCallError",
    "LLMClient",
    "LLMObservabilityConfig",
    "LLMRequest",
    "LLMResponse",
    "LLMResult",
    "LLMRunDiagnostics",
    "LLMRuntimeConfig",
    "LLMRuntimeConfigurationError",
    "LLMRuntimeStatus",
    "ModelProfile",
    "TRUNCATED_FINISH_REASONS",
    "Tracer",
    "check_response_schema",
    "current_tracer",
    "default_provider",
    "inspect_json_structure",
    "is_transient",
    "llm_runtime_config",
    "llm_runtime_status",
    "log_llm_run_summary",
    "market_monitor_profile",
    "observability_config",
    "parse_json_object",
    "tracing_run",
]


def __getattr__(name: str) -> Any:
    if name in {"LLMClient", "default_provider"}:
        from . import client as mod
    elif name in {"EMPTY", "INVALID_JSON", "LLMCallError", "is_transient"}:
        from . import errors as mod
    elif name in {"ModelProfile", "market_monitor_profile"}:
        from . import profiles as mod
    elif name in {"FilePart", "LLMRequest", "LLMResponse", "LLMResult"}:
        from . import protocol as mod
    elif name in {"TRUNCATED_FINISH_REASONS", "inspect_json_structure", "parse_json_object"}:
        from . import schema as mod
    elif name in {
        "LLMRuntimeConfig",
        "LLMRuntimeConfigurationError",
        "LLMRuntimeStatus",
        "llm_runtime_config",
        "llm_runtime_status",
    }:
        from . import settings as mod
    elif name in {
        "LLMCallDiagnostic",
        "LLMObservabilityConfig",
        "LLMRunDiagnostics",
        "Tracer",
        "current_tracer",
        "log_llm_run_summary",
        "observability_config",
        "tracing_run",
    }:
        from . import tracing as mod
    elif name == "check_response_schema":
        from . import vertex as mod
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(mod, name)
    globals()[name] = value
    return value
