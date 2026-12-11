"""Explicit Cloud Run identity and provider ownership; never use laptop ADC."""

import os
import threading
import time
from pathlib import Path
from urllib.parse import quote

import httpx

from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.infrastructure.env import shared_env, validate_env_prefix
from app.shared.infrastructure.gcp.llm import GeminiProvider


class MetadataToken:
    def __init__(self, email, project, *, client=None):
        if not email.endswith(".iam.gserviceaccount.com") or not project:
            raise ValueError("Explicit runtime service account and project required")
        self.email, self.project = email, project
        self.client = client or httpx.Client(timeout=5, trust_env=False, follow_redirects=False)
        self.lock = threading.Lock()
        self.token, self.expires = None, 0

    def _read(self, path):
        response = self.client.get(
            "http://metadata.google.internal/computeMetadata/v1/" + path,
            headers={"Metadata-Flavor": "Google"},
        )
        response.raise_for_status()
        if response.headers.get("Metadata-Flavor") != "Google":
            raise ValueError("Invalid metadata response")
        return response

    def __call__(self):
        with self.lock:
            if self.token and time.monotonic() < self.expires:
                return self.token
            # Check the attached account, not an inferred developer account.
            if self._read("project/project-id").text.strip() != self.project:
                raise ValueError("Runtime project mismatch")
            if self._read("instance/service-accounts/default/email").text.strip() != self.email:
                raise ValueError("Runtime identity mismatch")
            value = self._read(
                "instance/service-accounts/" + quote(self.email, safe="") + "/token"
            ).json()
            token, seconds = value["access_token"], value["expires_in"]
            if not isinstance(token, str) or not token or type(seconds) is not int or seconds <= 60:
                raise ValueError("Invalid metadata token")
            self.token, self.expires = token, time.monotonic() + seconds - 60
            return token

    def close(self):
        self.client.close()


class ProductionProviders:
    def __init__(
        self,
        environment,
        *,
        profiles,
        source_policy,
        profile_defaults=None,
        env_prefix: str = "MFI",
        schema_name: str = "mfi_structured_output",
    ):
        from app.shared.infrastructure.providers.registry import (
            create_model_provider,
            normalize_provider_name,
        )

        prefix = validate_env_prefix(env_prefix)
        raw_provider = shared_env(
            environment, prefix, "MODEL_PROVIDER", "vertex_gemini", explicit_empty_wins=True
        ).strip()
        provider_name = normalize_provider_name(raw_provider)
        if provider_name not in {
            "vertex_gemini",
            "vertex_maas",
            "openai_compatible",
            "aws_bedrock",
        }:
            raise ValueError(f"Unsupported packaged cloud {prefix}_MODEL_PROVIDER: {raw_provider!r}")

        runtime_email = shared_env(environment, prefix, "RUNTIME_EMAIL")
        runtime_project = shared_env(environment, prefix, "RUNTIME_PROJECT")
        credential_provider = shared_env(environment, prefix, "CREDENTIAL_PROVIDER")
        direct_required: tuple[str, ...] = (
            ("RELIEFWEB_APPNAME", "SEERIST_API_KEY") if source_policy is not None else ()
        )
        has_model = True
        if provider_name == "vertex_gemini":
            direct_required = direct_required + (
                "VERTEX_PROJECT_ID",
                "VERTEX_LOCATION",
                "GEMINI_PYTHON",
            )
            has_model = bool(
                environment.get("GEMINI_MODEL")
                or shared_env(environment, prefix, "MODEL")
                or (
                    profiles
                    and all(
                        environment.get(f"GEMINI_{prefix}_{suffix}_MODEL")
                        or environment.get(f"GEMINI_{suffix}_MODEL")
                        or shared_env(environment, prefix, f"{suffix}_MODEL")
                        for suffix in profiles.values()
                    )
                )
            )
        elif provider_name == "vertex_maas":
            direct_required = direct_required + ("VERTEX_PROJECT_ID", "VERTEX_LOCATION")
            has_model = bool(
                shared_env(environment, prefix, "MODEL")
                or (
                    profiles
                    and all(
                        shared_env(environment, prefix, f"{suffix}_MODEL")
                        for suffix in profiles.values()
                    )
                )
            )
        else:
            has_model = bool(
                shared_env(environment, prefix, "MODEL")
                or (
                    profiles
                    and all(
                        shared_env(environment, prefix, f"{suffix}_MODEL")
                        for suffix in profiles.values()
                    )
                )
            )

        if credential_provider != "cloud-run-metadata":
            raise ValueError("Explicit cloud-run-metadata credential provider required")
        if (
            not runtime_email
            or not runtime_project
            or not has_model
            or any(not environment.get(key) for key in direct_required)
        ):
            raise ValueError("Incomplete explicit provider configuration")
        if environment.get("GOOGLE_APPLICATION_CREDENTIALS"):
            raise ValueError("File ADC is not supported by the managed runtime")
        if provider_name == "vertex_gemini":
            if not Path(environment["GEMINI_PYTHON"]).is_file():
                raise ValueError("Isolated model SDK interpreter missing")
            # Legacy Gemini process adapters read process environment. Reject a different mapping.
            model_env_keys = (
                "GEMINI_MODEL",
                f"{prefix}_MODEL",
                "HITL_MODEL",
                *(f"GEMINI_{prefix}_{suffix}_MODEL" for suffix in profiles.values()),
                *(f"GEMINI_{suffix}_MODEL" for suffix in profiles.values()),
                *(f"{prefix}_{suffix}_MODEL" for suffix in profiles.values()),
                *(f"HITL_{suffix}_MODEL" for suffix in profiles.values()),
            )
            if (
                shared_env(os.environ, prefix, "RUNTIME_EMAIL") != runtime_email
                or shared_env(os.environ, prefix, "RUNTIME_PROJECT") != runtime_project
                or any(os.environ.get(key) != environment[key] for key in direct_required)
                or any(
                    os.environ.get(key) != environment.get(key)
                    for key in model_env_keys
                    if key in environment or key in os.environ
                )
            ):
                raise ValueError(
                    "Provider configuration must match the explicit process environment"
                )

        self.token = MetadataToken(runtime_email, runtime_project)
        self.sources = {}
        self.closed = False
        try:
            if provider_name == "vertex_gemini":
                self.model = ManagedGeminiProvider(
                    profiles=profiles,
                    profile_defaults=profile_defaults,
                    runtime_email=runtime_email,
                    env_prefix=prefix,
                )
            elif provider_name == "vertex_maas":
                self.model = create_model_provider(
                    "vertex_maas",
                    profiles=profiles,
                    profile_defaults=profile_defaults,
                    environment=environment,
                    token_provider=self.token,
                    env_prefix=prefix,
                    schema_name=schema_name,
                )
            else:
                self.model = create_model_provider(
                    provider_name,
                    profiles=profiles,
                    profile_defaults=profile_defaults,
                    environment=environment,
                    env_prefix=prefix,
                    schema_name=schema_name,
                )
            if source_policy is not None:
                self.sources["reliefweb"] = ReliefWebRetriever(
                    environment["RELIEFWEB_APPNAME"], policy=source_policy
                )
                self.sources["seerist"] = SeeristRetriever(
                    environment["SEERIST_API_KEY"], policy=source_policy
                )
        except BaseException:
            self.close()
            raise

    def close(self):
        if not self.closed:
            self.closed = True
            for source in self.sources.values():
                source.close()
            self.token.close()


class ManagedGeminiProvider(GeminiProvider):
    """Packaged Vertex uses named metadata credentials, never ADC discovery."""

    runner = Path(__file__).with_name("managed_sdk_runner.py")

    def __init__(
        self,
        *,
        profiles,
        profile_defaults=None,
        runtime_email: str | None = None,
        env_prefix: str = "MFI",
    ):
        self._env_prefix = validate_env_prefix(env_prefix)
        super().__init__(
            profiles=profiles,
            profile_defaults=profile_defaults,
            env_prefix=self._env_prefix,
        )
        self._runtime_email = runtime_email

    def child_configuration(self, mode):
        payload, _ = super().child_configuration(mode)
        if mode != "describe":
            email = self._runtime_email or shared_env(os.environ, self._env_prefix, "RUNTIME_EMAIL")
            if not email:
                raise KeyError(f"{self._env_prefix}_RUNTIME_EMAIL")
            payload["runtime_email"] = email
        return payload, {}
