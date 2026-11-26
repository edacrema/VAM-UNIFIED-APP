"""Offline contract tests for VertexMaaSProvider."""

import json
import subprocess
from types import SimpleNamespace

import httpx
import pytest

from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.services.mfi_drafter.schemas import ModelSettingsSnapshot
from app.shared.infrastructure.providers.vertex_maas import (
    GcloudAccessToken,
    VertexMaaSProvider,
    inspect_vertex_maas,
    vertex_maas_base_url,
)


def _request():
    return ModelRequest(
        profile="mfi_draft",
        instructions="Draft section.",
        input_text="{}",
        response_schema={"type": "object", "properties": {"ok": {"type": "boolean"}}},
        max_output_tokens=512,
        timeout_seconds=30,
    )


def test_vertex_maas_urls_and_validation():
    assert (
        vertex_maas_base_url("my-gcp-project", "us-central1")
        == "https://us-central1-aiplatform.googleapis.com/v1/projects/my-gcp-project/locations/us-central1/endpoints/openapi"
    )
    assert (
        vertex_maas_base_url("my-gcp-project", "global")
        == "https://aiplatform.googleapis.com/v1/projects/my-gcp-project/locations/global/endpoints/openapi"
    )
    with pytest.raises(ValueError):
        vertex_maas_base_url("bad/project", "us-central1")
    with pytest.raises(ValueError):
        vertex_maas_base_url("my-project", "us central")


def test_vertex_maas_generate_with_explicit_token_and_metadata_callable():
    seen_urls = []
    seen_auth = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        seen_auth.append(request.headers["authorization"])
        return httpx.Response(
            200,
            json={
                "choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10},
            },
        )

    provider = VertexMaaSProvider(
        profiles=MODEL_PROFILES,
        environment={
            "VERTEX_PROJECT_ID": "vam-eval-project",
            "VERTEX_LOCATION": "europe-west4",
            "MFI_MODEL": "meta/llama-4-maverick-17b-128e-instruct-maas",
            "MFI_TEMPERATURE": "0.2",
        },
        token_provider=lambda: "cloud-run-metadata-token",
        transport=httpx.MockTransport(handler),
    )
    meta = ModelSettingsSnapshot.model_validate(provider.describe(_request()))
    assert meta.api_backend == "vertex_maas"
    assert meta.location == "europe-west4"
    assert meta.model_id == "meta/llama-4-maverick-17b-128e-instruct-maas"

    response = provider.generate(_request())
    assert response.text == '{"ok":true}'
    assert seen_urls == [
        "https://europe-west4-aiplatform.googleapis.com/v1/projects/vam-eval-project/locations/europe-west4/endpoints/openapi/chat/completions"
    ]
    assert seen_auth == ["Bearer cloud-run-metadata-token"]


def test_gcloud_token_caches_and_strips_whitespace(monkeypatch):
    calls = []

    def fake_run(*args, **kwargs):
        calls.append(args[0])
        return SimpleNamespace(returncode=0, stdout="synthetic-gcloud-token\n")

    monkeypatch.setattr(subprocess, "run", fake_run)
    token = GcloudAccessToken(executable="gcloud-synthetic")
    assert token() == "synthetic-gcloud-token"
    assert token() == "synthetic-gcloud-token"
    assert len(calls) == 1


def test_vertex_maas_offline_preflight():
    env = {
        "VERTEX_PROJECT_ID": "vam-eval-project",
        "VERTEX_LOCATION": "us-central1",
        "VERTEX_ACCESS_TOKEN": "secret-token-sentinel",
        "MFI_MODEL": "qwen/qwen3-235b-a22b-instruct-2507-maas",
    }
    report = inspect_vertex_maas(profiles=MODEL_PROFILES, environment=env)
    assert report["ready"] is True
    assert report["api_backend"] == "vertex_maas"
    assert report["network_calls"] == 0
    assert "secret-token-sentinel" not in json.dumps(report)

    cloud_env = {
        "MFI_CREDENTIAL_PROVIDER": "cloud-run-metadata",
        "MFI_RUNTIME_EMAIL": "worker@vam-eval-project.iam.gserviceaccount.com",
        "MFI_RUNTIME_PROJECT": "vam-eval-project",
        "VERTEX_PROJECT_ID": "vam-eval-project",
        "VERTEX_LOCATION": "us-central1",
        "MFI_MODEL": "qwen/qwen3-235b-a22b-instruct-2507-maas",
    }
    assert inspect_vertex_maas(profiles=MODEL_PROFILES, environment=cloud_env)["ready"] is True
