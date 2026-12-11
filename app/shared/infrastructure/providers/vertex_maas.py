"""Vertex AI Model Garden (MaaS) OpenAI-compatible provider preset.

Supports zero-new-dependency authentication across both Cloud Run (MetadataToken) and
local developer benchmarking (explicit VERTEX_ACCESS_TOKEN or cached gcloud CLI token).
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any

import httpx

from app.shared.infrastructure.env import shared_env, validate_env_prefix
from app.shared.infrastructure.providers.errors import make_failure
from app.shared.infrastructure.providers.openai_compatible import (
    OpenAICompatibleProvider,
    ProviderProfile,
    resolve_neutral_profile,
)

_GCP_SLUG = re.compile(r"^[a-z][a-z0-9-]{1,62}$")


def vertex_maas_base_url(project_id: str, location: str) -> str:
    project = project_id.strip()
    region = location.strip()
    if not _GCP_SLUG.fullmatch(project):
        raise ValueError("Configure a valid VERTEX_PROJECT_ID")
    if not _GCP_SLUG.fullmatch(region):
        raise ValueError("Configure a valid VERTEX_LOCATION (e.g., global or us-central1)")
    host = (
        "aiplatform.googleapis.com" if region == "global" else f"{region}-aiplatform.googleapis.com"
    )
    return f"https://{host}/v1/projects/{project}/locations/{region}/endpoints/openapi"


class GcloudAccessToken:
    """Cached local GCP OAuth2 Bearer token via explicit gcloud CLI invocation."""

    def __init__(self, *, executable: str | None = None, ttl_seconds: int = 3000) -> None:
        resolved = executable or shutil.which("gcloud.cmd" if os.name == "nt" else "gcloud")
        if not resolved:
            raise ValueError("gcloud CLI not found on PATH for VERTEX_AUTH_MODE=gcloud")
        self._executable = resolved
        self._ttl_seconds = ttl_seconds
        self._lock = threading.Lock()
        self._token: str | None = None
        self._expires_at = 0.0

    def __call__(self) -> str:
        with self._lock:
            now = time.monotonic()
            if self._token and now < self._expires_at:
                return self._token
            try:
                result = subprocess.run(
                    [self._executable, "auth", "print-access-token"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    timeout=15,
                    check=False,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
            except (OSError, subprocess.TimeoutExpired):
                raise make_failure(
                    "model_authorization_failed",
                    api_backend="vertex_maas",
                    phase="configuration",
                    category="authorization",
                    outcome="not_sent",
                ) from None
            token = (result.stdout or "").strip()
            if result.returncode != 0 or not token or any(ch.isspace() for ch in token):
                raise make_failure(
                    "model_authorization_failed",
                    api_backend="vertex_maas",
                    phase="configuration",
                    category="authorization",
                    outcome="not_sent",
                )
            self._token = token
            self._expires_at = now + self._ttl_seconds
            return token


def _resolve_maas_auth(env: Mapping[str, str]) -> Callable[[], str | None]:
    explicit_token = env.get("VERTEX_ACCESS_TOKEN", "").strip()
    auth_mode = env.get("VERTEX_AUTH_MODE", "").strip().lower()
    if auth_mode == "token" or (not auth_mode and explicit_token):
        if not explicit_token:
            raise ValueError("Set VERTEX_ACCESS_TOKEN when VERTEX_AUTH_MODE=token")
        return lambda: explicit_token
    if auth_mode == "gcloud":
        return GcloudAccessToken()
    raise ValueError(
        "Configure VERTEX_ACCESS_TOKEN, VERTEX_AUTH_MODE=gcloud, or pass a Cloud Run token provider"
    )


class VertexMaaSProvider(OpenAICompatibleProvider):
    """Vertex AI Model Garden MaaS provider over OpenAI-compatible Chat Completions."""

    api_backend = "vertex_maas"
    api_version = "chat.completions"

    def __init__(
        self,
        *,
        profiles: Mapping[str, str],
        environment: Mapping[str, str] | None = None,
        profile_overrides: Mapping[str, ProviderProfile] | None = None,
        profile_defaults: Mapping[str, Any] | None = None,
        token_provider: Callable[[], str | None] | None = None,
        transport: httpx.BaseTransport | None = None,
        env_prefix: str = "MFI",
        schema_name: str = "mfi_structured_output",
    ) -> None:
        env = os.environ if environment is None else environment
        self.env_prefix = validate_env_prefix(env_prefix)
        project = (env.get("VERTEX_PROJECT_ID") or "").strip()
        location = (env.get("VERTEX_LOCATION") or "global").strip()
        self._location = location
        base_url = vertex_maas_base_url(project, location)
        resolved_token_provider = (
            token_provider if token_provider is not None else _resolve_maas_auth(env)
        )
        super().__init__(
            profiles=profiles,
            environment=env,
            profile_overrides=profile_overrides,
            profile_defaults=profile_defaults,
            base_url=base_url,
            token_provider=resolved_token_provider,
            transport=transport,
            env_prefix=self.env_prefix,
            schema_name=schema_name,
        )

    def _resolve_profile(
        self, suffix: str, env: Mapping[str, str], *, defaults: Any = None
    ) -> ProviderProfile:
        default_temp = (
            float(defaults.default_temperature)
            if defaults is not None and getattr(defaults, "default_temperature", None) is not None
            else 0.0
        )
        default_effort = (
            str(defaults.default_thinking_level)
            if defaults is not None
            and getattr(defaults, "default_thinking_level", None) is not None
            else None
        )
        return resolve_neutral_profile(
            suffix,
            env,
            default_temperature=default_temp,
            default_reasoning_effort=default_effort,
            location=self._location,
            env_prefix=self.env_prefix,
        )


def inspect_vertex_maas(
    *,
    profiles: Mapping[str, str],
    environment: Mapping[str, str] | None = None,
    env_prefix: str = "MFI",
    profile_defaults: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Offline configuration check for vertex_maas; zero network calls."""
    env = os.environ if environment is None else environment
    prefix = validate_env_prefix(env_prefix)
    defaults_map = dict(profile_defaults or {})
    project = (env.get("VERTEX_PROJECT_ID") or "").strip()
    location = (env.get("VERTEX_LOCATION") or "global").strip()
    try:
        vertex_maas_base_url(project, location)
        endpoint_ok = True
    except ValueError:
        endpoint_ok = False

    if shared_env(env, prefix, "CREDENTIAL_PROVIDER") == "cloud-run-metadata":
        credentials_ok = bool(
            shared_env(env, prefix, "RUNTIME_EMAIL").endswith(".iam.gserviceaccount.com")
            and shared_env(env, prefix, "RUNTIME_PROJECT")
        )
    else:
        try:
            _resolve_maas_auth(env)
            credentials_ok = True
        except ValueError:
            credentials_ok = False

    try:
        for logical, suffix in profiles.items():
            defaults = defaults_map.get(logical)
            default_temp = (
                float(defaults.default_temperature)
                if defaults is not None
                and getattr(defaults, "default_temperature", None) is not None
                else 0.0
            )
            default_effort = (
                str(defaults.default_thinking_level)
                if defaults is not None
                and getattr(defaults, "default_thinking_level", None) is not None
                else None
            )
            resolve_neutral_profile(
                suffix,
                env,
                default_temperature=default_temp,
                default_reasoning_effort=default_effort,
                location=location,
                env_prefix=prefix,
            )
        profiles_ok = True
    except ValueError:
        profiles_ok = False

    return {
        "api_backend": "vertex_maas",
        "provider": "vertex_maas",
        "ready": bool(endpoint_ok and credentials_ok and profiles_ok),
        "checks": {
            "endpoint_configured": endpoint_ok,
            "credentials_present": credentials_ok,
            "profiles_valid": profiles_ok,
        },
        "authentication_verified": False,
        "model_access_verified": False,
        "network_calls": 0,
    }
