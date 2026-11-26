"""Explicit Cloud Run identity and provider ownership; never use laptop ADC."""

import os
import threading
import time
from pathlib import Path
from urllib.parse import quote

import httpx

from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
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
    def __init__(self, environment, *, profiles, source_policy):
        from app.shared.infrastructure.providers.registry import (
            create_model_provider,
            normalize_provider_name,
        )

        raw_provider = (environment.get("MFI_MODEL_PROVIDER") or "vertex_gemini").strip()
        provider_name = normalize_provider_name(raw_provider)
        if provider_name not in {
            "vertex_gemini",
            "vertex_maas",
            "openai_compatible",
            "aws_bedrock",
        }:
            raise ValueError(f"Unsupported packaged cloud MFI_MODEL_PROVIDER: {raw_provider!r}")

        base_required = (
            "MFI_RUNTIME_EMAIL",
            "MFI_RUNTIME_PROJECT",
            "RELIEFWEB_APPNAME",
            "SEERIST_API_KEY",
        )
        if provider_name == "vertex_gemini":
            model_required = (
                "VERTEX_PROJECT_ID",
                "VERTEX_LOCATION",
                "GEMINI_MODEL",
                "GEMINI_PYTHON",
            )
        elif provider_name == "vertex_maas":
            model_required = ("VERTEX_PROJECT_ID", "VERTEX_LOCATION", "MFI_MODEL")
        else:
            model_required = ("MFI_MODEL",)
        required = base_required + model_required

        if environment.get("MFI_CREDENTIAL_PROVIDER") != "cloud-run-metadata":
            raise ValueError("Explicit cloud-run-metadata credential provider required")
        if any(not environment.get(key) for key in required):
            raise ValueError("Incomplete explicit provider configuration")
        if environment.get("GOOGLE_APPLICATION_CREDENTIALS"):
            raise ValueError("File ADC is not supported by the managed runtime")
        if provider_name == "vertex_gemini":
            if not Path(environment["GEMINI_PYTHON"]).is_file():
                raise ValueError("Isolated model SDK interpreter missing")
            # Legacy Gemini process adapters read process environment. Reject a different mapping.
            if any(os.environ.get(key) != environment[key] for key in required):
                raise ValueError(
                    "Provider configuration must match the explicit process environment"
                )

        self.token = MetadataToken(
            environment["MFI_RUNTIME_EMAIL"], environment["MFI_RUNTIME_PROJECT"]
        )
        self.sources = {}
        self.closed = False
        try:
            if provider_name == "vertex_gemini":
                self.model = ManagedGeminiProvider(profiles=profiles)
            elif provider_name == "vertex_maas":
                self.model = create_model_provider(
                    "vertex_maas",
                    profiles=profiles,
                    environment=environment,
                    token_provider=self.token,
                )
            else:
                self.model = create_model_provider(
                    provider_name,
                    profiles=profiles,
                    environment=environment,
                )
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

    def child_configuration(self, mode):
        payload, _ = super().child_configuration(mode)
        if mode != "describe":
            payload["runtime_email"] = os.environ["MFI_RUNTIME_EMAIL"]
        return payload, {}
