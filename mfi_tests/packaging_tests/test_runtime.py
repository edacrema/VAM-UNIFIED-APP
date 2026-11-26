"""Offline identity selection and metadata verification, no personal ADC."""

import runpy
from pathlib import Path

import httpx
import pytest

from app.shared.infrastructure.gcp.runtime import ManagedGeminiProvider, MetadataToken

EMAIL = "runtime@synthetic.iam.gserviceaccount.com"


@pytest.mark.parametrize("mismatch", [None, "project", "email", "flavor"])
def test_metadata_identity_is_verified_before_token(mismatch):
    requests = []

    def respond(request):
        requests.append(request)
        assert request.headers["Metadata-Flavor"] == "Google"
        headers = {"Metadata-Flavor": "Invalid" if mismatch == "flavor" else "Google"}
        if request.url.path.endswith("project-id"):
            return httpx.Response(
                200, text="wrong" if mismatch == "project" else "synthetic", headers=headers
            )
        if request.url.path.endswith("/email"):
            return httpx.Response(
                200, text="wrong" if mismatch == "email" else EMAIL, headers=headers
            )
        return httpx.Response(
            200, json={"access_token": "synthetic", "expires_in": 300}, headers=headers
        )

    value = MetadataToken(
        EMAIL, "synthetic", client=httpx.Client(transport=httpx.MockTransport(respond))
    )
    try:
        assert requests == []
        if mismatch:
            with pytest.raises(ValueError):
                value()
            assert not any(r.url.path.endswith("/token") for r in requests)
        else:
            assert value() == value() == "synthetic"
            assert len(requests) == 3
    finally:
        value.close()
        assert value.client.is_closed


def test_managed_vertex_never_selects_adc(monkeypatch):
    import google.auth
    from google import genai
    from google.auth.compute_engine import Credentials

    def forbidden(*args, **kwargs):
        raise AssertionError("ADC discovery forbidden")

    monkeypatch.setattr(google.auth, "default", forbidden)
    received = []
    monkeypatch.setattr(genai, "Client", lambda **kwargs: received.append(kwargs))
    import app.shared.infrastructure.gcp.runtime as runtime

    runner = runpy.run_path(str(Path(runtime.__file__).with_name("managed_sdk_runner.py")))
    runner["create_client"](
        {"runtime_email": EMAIL, "project": "synthetic", "location": "global"}, {}
    )
    assert len(received) == 1
    credentials = received[0]["credentials"]
    assert isinstance(credentials, Credentials)
    assert credentials.service_account_email == EMAIL
    assert credentials.scopes == ["https://www.googleapis.com/auth/cloud-platform"]


def test_managed_provider_does_not_forward_file_credentials(monkeypatch):
    monkeypatch.setenv("MFI_RUNTIME_EMAIL", EMAIL)
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic")
    monkeypatch.setenv("VERTEX_LOCATION", "global")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "must-not-be-forwarded.json")
    monkeypatch.setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "personal-must-not-be-forwarded")
    payload, environment = ManagedGeminiProvider(profiles={}).child_configuration("generate")
    assert payload == {"runtime_email": EMAIL, "project": "synthetic", "location": "global"}
    assert environment == {}


def test_production_providers_supports_vertex_maas_without_gemini_python():
    from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
    from app.services.mfi_drafter.source_policy import SOURCE_POLICY
    from app.shared.infrastructure.gcp.runtime import ProductionProviders
    from app.shared.infrastructure.providers.vertex_maas import VertexMaaSProvider

    providers = ProductionProviders(
        {
            "MFI_CREDENTIAL_PROVIDER": "cloud-run-metadata",
            "MFI_RUNTIME_EMAIL": EMAIL,
            "MFI_RUNTIME_PROJECT": "synthetic-project",
            "MFI_MODEL_PROVIDER": "vertex_maas",
            "VERTEX_PROJECT_ID": "synthetic-project",
            "VERTEX_LOCATION": "us-central1",
            "MFI_MODEL": "qwen/qwen3-235b-a22b-instruct-2507-maas",
            "MFI_TEMPERATURE": "0.1",
            "RELIEFWEB_APPNAME": "synthetic",
            "SEERIST_API_KEY": "synthetic",
        },
        profiles=MODEL_PROFILES,
        source_policy=SOURCE_POLICY,
    )
    try:
        assert isinstance(providers.model, VertexMaaSProvider)
        assert providers.model._transport.token_provider is providers.token
    finally:
        providers.close()


def test_production_providers_supports_openai_compatible_without_vertex():
    from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
    from app.services.mfi_drafter.source_policy import SOURCE_POLICY
    from app.shared.infrastructure.gcp.runtime import ProductionProviders
    from app.shared.infrastructure.providers.openai_compatible import OpenAICompatibleProvider

    providers = ProductionProviders(
        {
            "MFI_CREDENTIAL_PROVIDER": "cloud-run-metadata",
            "MFI_RUNTIME_EMAIL": EMAIL,
            "MFI_RUNTIME_PROJECT": "synthetic-project",
            "MFI_MODEL_PROVIDER": "openai_compatible",
            "MFI_OPENAI_BASE_URL": "https://gateway.synthetic.invalid/v1",
            "MFI_OPENAI_API_KEY": "synthetic-key",
            "MFI_MODEL": "meta-llama/Llama-4-Maverick",
            "RELIEFWEB_APPNAME": "synthetic",
            "SEERIST_API_KEY": "synthetic",
        },
        profiles=MODEL_PROFILES,
        source_policy=SOURCE_POLICY,
    )
    try:
        assert isinstance(providers.model, OpenAICompatibleProvider)
    finally:
        providers.close()
