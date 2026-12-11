"""Central fail-closed model provider registry and offline preflight dispatcher."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from typing import Any

from app.shared.infrastructure.env import shared_env, validate_env_prefix
from app.shared.llm.structured_types import ModelProvider

# Canonical provider selectors accepted by MFI_MODEL_PROVIDER and CLI flags.
# "gemini" is kept as a concise alias for "gemini_developer".
REGISTERED_PROVIDERS = frozenset(
    {
        "gemini",
        "gemini_developer",
        "vertex_gemini",
        "openai_compatible",
        "vertex_maas",
        "aws_bedrock",
    }
)

_PREFLIGHT_ALIASES = {
    "developer": "gemini_developer",
    "vertex": "vertex_gemini",
}


def normalize_provider_name(name: str | None, *, allow_preflight_aliases: bool = False) -> str:
    cleaned = (name or "").strip()
    if not cleaned:
        return ""
    if allow_preflight_aliases and cleaned in _PREFLIGHT_ALIASES:
        return _PREFLIGHT_ALIASES[cleaned]
    if cleaned == "gemini":
        return "gemini_developer"
    if cleaned not in REGISTERED_PROVIDERS:
        allowed = ", ".join(sorted(REGISTERED_PROVIDERS))
        raise ValueError(f"Unsupported MFI_MODEL_PROVIDER {cleaned!r}; allowed: {allowed} or unset")
    return cleaned


def create_model_provider(
    provider_name: str | None,
    *,
    profiles: Mapping[str, str],
    environment: Mapping[str, str] | None = None,
    profile_overrides: Mapping[str, Any] | None = None,
    profile_defaults: Mapping[str, Any] | None = None,
    token_provider: Callable[[], str | None] | None = None,
    managed_vertex: bool = False,
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
) -> ModelProvider | None:
    """Instantiate the explicitly selected provider, or None when unset."""
    env = os.environ if environment is None else environment
    prefix = validate_env_prefix(env_prefix)
    raw = (
        provider_name
        if provider_name is not None
        else shared_env(env, prefix, "MODEL_PROVIDER", "", explicit_empty_wins=True)
    ).strip()
    if not raw:
        return None
    canonical = normalize_provider_name(raw)

    if canonical == "gemini_developer":
        from app.shared.infrastructure.developer.llm import GeminiDeveloperProvider

        return GeminiDeveloperProvider(
            profiles=profiles,
            profile_defaults=profile_defaults,
            env_prefix=prefix,
        )

    if canonical == "vertex_gemini":
        if managed_vertex:
            from app.shared.infrastructure.gcp.runtime import ManagedGeminiProvider

            return ManagedGeminiProvider(
                profiles=profiles,
                profile_defaults=profile_defaults,
                env_prefix=prefix,
            )
        from app.shared.infrastructure.gcp.llm import GeminiProvider

        return GeminiProvider(
            profiles=profiles,
            profile_defaults=profile_defaults,
            env_prefix=prefix,
        )

    if canonical == "openai_compatible":
        from app.shared.infrastructure.providers.openai_compatible import OpenAICompatibleProvider

        return OpenAICompatibleProvider(
            profiles=profiles,
            environment=env,
            profile_overrides=profile_overrides,
            profile_defaults=profile_defaults,
            token_provider=token_provider,
            env_prefix=prefix,
            schema_name=schema_name,
        )

    if canonical == "vertex_maas":
        from app.shared.infrastructure.providers.vertex_maas import VertexMaaSProvider

        return VertexMaaSProvider(
            profiles=profiles,
            environment=env,
            profile_overrides=profile_overrides,
            profile_defaults=profile_defaults,
            token_provider=token_provider,
            env_prefix=prefix,
            schema_name=schema_name,
        )

    if canonical == "aws_bedrock":
        from app.shared.infrastructure.providers.bedrock import BedrockConverseProvider

        return BedrockConverseProvider(
            profiles=profiles,
            environment=env,
            profile_overrides=profile_overrides,
            profile_defaults=profile_defaults,
            env_prefix=prefix,
        )

    raise ValueError(f"Unsupported {prefix}_MODEL_PROVIDER {raw!r}")


def inspect_model_provider(
    provider_name: str | None,
    *,
    profiles: Mapping[str, str],
    environment: Mapping[str, str] | None = None,
    env_prefix: str = "MFI",
    profile_defaults: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Run offline, zero-network configuration preflight for the selected provider."""
    env = os.environ if environment is None else environment
    prefix = validate_env_prefix(env_prefix)
    raw = (
        provider_name
        if provider_name is not None
        else shared_env(env, prefix, "MODEL_PROVIDER", "", explicit_empty_wins=True)
    ).strip()
    if not raw:
        return {
            "api_backend": None,
            "provider": "",
            "ready": False,
            "checks": {"provider_selected": False},
            "authentication_verified": False,
            "model_access_verified": False,
            "network_calls": 0,
        }
    canonical = normalize_provider_name(raw, allow_preflight_aliases=True)

    if canonical == "gemini_developer":
        from app.shared.infrastructure.developer.preflight import inspect

        dev_kwargs: dict[str, Any] = {}
        if profile_defaults:
            dev_kwargs["profile_defaults"] = profile_defaults
        if prefix != "MFI":
            dev_kwargs["env_prefix"] = prefix
        report = inspect(profiles=profiles, **dev_kwargs)
        ready = all(
            report[key]
            for key in (
                "isolated_runtime_present",
                "api_key_present",
                "sdk_version_supported",
                "profiles_valid",
            )
        )
        return {**report, "provider": "gemini_developer", "ready": bool(ready)}

    if canonical == "vertex_gemini":
        from app.shared.infrastructure.gcp.preflight import inspect

        gcp_kwargs: dict[str, Any] = {}
        if profile_defaults:
            gcp_kwargs["profile_defaults"] = profile_defaults
        if prefix != "MFI":
            gcp_kwargs["env_prefix"] = prefix
        report = inspect(profiles=profiles, **gcp_kwargs)
        ready = all(
            report[key]
            for key in (
                "isolated_runtime_present",
                "credential_file_present",
                "project_configured",
                "profiles_valid",
            )
        )
        return {
            **report,
            "api_backend": "vertex_ai",
            "provider": "vertex_gemini",
            "ready": bool(ready),
        }

    if canonical == "openai_compatible":
        from app.shared.infrastructure.providers.openai_compatible import inspect_openai_compatible

        return inspect_openai_compatible(
            profiles=profiles,
            environment=env,
            env_prefix=prefix,
            profile_defaults=profile_defaults,
        )

    if canonical == "vertex_maas":
        from app.shared.infrastructure.providers.vertex_maas import inspect_vertex_maas

        return inspect_vertex_maas(
            profiles=profiles,
            environment=env,
            env_prefix=prefix,
            profile_defaults=profile_defaults,
        )

    if canonical == "aws_bedrock":
        from app.shared.infrastructure.providers.bedrock import inspect_aws_bedrock

        return inspect_aws_bedrock(
            profiles=profiles,
            environment=env,
            env_prefix=prefix,
            profile_defaults=profile_defaults,
        )

    raise ValueError(f"Unsupported preflight provider: {raw!r}")
