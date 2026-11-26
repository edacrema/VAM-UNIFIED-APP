"""End-to-end HITL drafting and recovery with in-process non-Gemini providers."""

# ruff: noqa: F811
import json
from dataclasses import replace

import httpx
import pytest
from test_drafting import setup as setup_draft
from test_sources import analytical_seed  # noqa: F401

from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
from app.services.mfi_drafter.worker import register
from app.shared.infrastructure.providers.openai_compatible import OpenAICompatibleProvider
from app.shared.infrastructure.providers.vertex_maas import VertexMaaSProvider


def _attach(deps, client, model):
    updated = replace(deps, model=model)
    client.app.state.mfi_http.state.mfi.dependencies = updated
    register(updated)
    return updated


def _valid_draft_response(request_body: dict) -> httpx.Response:
    payload = json.loads(request_body["messages"][1]["content"])
    output = {
        "unit_id": payload["unit"]["unit_id"],
        "analytical_constraints_sha256": payload["analytical_constraints_sha256"],
        "document": {
            "blocks": [
                {
                    "type": "paragraph",
                    "content": [
                        {
                            "type": "text",
                            "text": "Synthetic plug-and-play draft for "
                            + payload["unit"]["title"]
                            + ".",
                        }
                    ],
                }
            ]
        },
    }
    return httpx.Response(
        200,
        json={
            "id": "chatcmpl-synth",
            "choices": [{"finish_reason": "stop", "message": {"content": json.dumps(output)}}],
            "usage": {"prompt_tokens": 250, "completion_tokens": 60},
        },
    )


def test_vertex_maas_full_draft_records_provider_provenance(analytical_seed):
    _, sid, deps, client, base, _, _ = setup_draft(analytical_seed, max_units=1)

    def handler(request: httpx.Request) -> httpx.Response:
        return _valid_draft_response(json.loads(request.content.decode("utf-8")))

    model = VertexMaaSProvider(
        profiles=MODEL_PROFILES,
        environment={
            "VERTEX_PROJECT_ID": "vam-eval-project",
            "VERTEX_LOCATION": "us-central1",
            "VERTEX_ACCESS_TOKEN": "synthetic-maas-token",
            "MFI_MODEL": "qwen/qwen3-235b-a22b-instruct-2507-maas",
            "MFI_TEMPERATURE": "0.1",
        },
        transport=httpx.MockTransport(handler),
    )
    deps = _attach(deps, client, model)
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "awaiting_review"
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=sid)
    assert len(calls) == 1
    assert calls[0]["model_settings"]["api_backend"] == "vertex_maas"
    assert calls[0]["model_settings"]["model_id"] == "qwen/qwen3-235b-a22b-instruct-2507-maas"
    assert calls[0]["model_settings"]["response_schema_version"] == "openai-strict-v1"
    assert "synthetic-maas-token" not in json.dumps(calls)


@pytest.mark.parametrize(
    "status,error_code,expected_code,expected_status,expected_attempts",
    [
        (401, "authentication_error", "model_authorization_failed", "failed", 1),
        (429, "rate_limit_exceeded", "model_quota_exceeded", "failed", 1),
        (503, "service_unavailable", "model_transport_failed", "uncertain", 2),
    ],
)
def test_openai_compatible_failure_boundaries_and_diagnostics(
    analytical_seed, status, error_code, expected_code, expected_status, expected_attempts
):
    _, sid, deps, client, base, _, accepted = setup_draft(analytical_seed, max_units=1)
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            status,
            json={"error": {"code": error_code, "message": "SECRET BODY MUST NOT LEAK"}},
        )

    model = OpenAICompatibleProvider(
        profiles=MODEL_PROFILES,
        environment={
            "MFI_OPENAI_BASE_URL": "https://api.synthetic.invalid/v1",
            "MFI_OPENAI_API_KEY": "synthetic-secret-key",
            "MFI_MODEL": "mistralai/Mistral-Large-2",
            "MFI_TEMPERATURE": "0.0",
        },
        transport=httpx.MockTransport(handler),
    )
    deps = _attach(deps, client, model)
    assert deps.executor.run_once()
    assert len(seen) == expected_attempts
    operation = client.get(base + "/operations/" + accepted["operation_id"]).json()
    assert operation["status"] == "failed"
    assert operation["failure_class"] == expected_code
    assert operation["failure_diagnostic"]["api_backend"] == "openai_compatible"
    assert operation["failure_diagnostic"]["provider_status"] == error_code
    assert "SECRET BODY" not in json.dumps(operation)
    assert "synthetic-secret-key" not in json.dumps(operation)
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=sid)
    assert len(calls) == expected_attempts
    assert all(c["status"] == expected_status for c in calls)
