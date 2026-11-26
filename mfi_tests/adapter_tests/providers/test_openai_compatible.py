"""Offline contract tests for OpenAICompatibleProvider using httpx.MockTransport."""

import json

import httpx
import pytest

from app.services.mfi_drafter.drafting import DraftOutput
from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.services.mfi_drafter.schemas import ModelSettingsSnapshot
from app.shared.infrastructure.providers.openai_compatible import (
    OpenAICompatibleProvider,
    inspect_openai_compatible,
    validate_base_url,
)
from app.shared.llm.structured import ModelFailure


def _request(profile="mfi_draft", schema=None):
    return ModelRequest(
        profile=profile,
        instructions="Return valid JSON only.",
        input_text='{"unit":"availability"}',
        response_schema=schema if schema is not None else DraftOutput.model_json_schema(),
        max_output_tokens=2048,
        timeout_seconds=30,
    )


def _base_env(**extra):
    return {
        "MFI_OPENAI_BASE_URL": "https://api.synthetic.invalid/v1",
        "MFI_OPENAI_API_KEY": "synthetic-secret-sentinel",
        "MFI_MODEL": "qwen/qwen3-235b-a22b-instruct",
        "MFI_TEMPERATURE": "0.1",
        **extra,
    }


def test_strict_json_schema_generate_describe_and_count():
    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append((request, json.loads(request.content.decode("utf-8"))))
        assert request.url == httpx.URL("https://api.synthetic.invalid/v1/chat/completions")
        assert request.headers["authorization"] == "Bearer synthetic-secret-sentinel"
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-1",
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {
                            "role": "assistant",
                            "reasoning_content": "Internal thinking must not enter text.",
                            "content": '{"ok":true}',
                        },
                    }
                ],
                "usage": {"prompt_tokens": 120, "completion_tokens": 45},
            },
        )

    provider = OpenAICompatibleProvider(
        profiles=MODEL_PROFILES,
        environment=_base_env(MFI_REASONING_EFFORT="low"),
        transport=httpx.MockTransport(handler),
    )
    req = _request()
    meta = provider.describe(req)
    validated = ModelSettingsSnapshot.model_validate(meta)
    assert validated.api_backend == "openai_compatible"
    assert validated.api_version == "chat.completions"
    assert validated.sdk_attempts == 1
    assert validated.response_schema_version == "openai-strict-v1"
    assert validated.reasoning_effort == "low"

    tokens = provider.count_tokens(req)
    assert tokens > len(req.input_text.encode("utf-8"))
    assert captured == []

    response = provider.generate(req)
    assert len(captured) == 1
    _, body = captured[0]
    assert body["model"] == "qwen/qwen3-235b-a22b-instruct"
    assert body["temperature"] == 0.1
    assert body["max_tokens"] == 2048
    assert body["reasoning_effort"] == "low"
    assert body["response_format"]["type"] == "json_schema"
    assert body["response_format"]["json_schema"]["strict"] is True
    assert response.text == '{"ok":true}'
    assert response.finish_reason == "stop"
    assert response.raw_finish_reason == "stop"
    assert response.input_tokens == 120
    assert response.output_tokens == 45


def test_explicit_json_object_mode_appends_schema_and_strips_fence():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {"content": '```json\n{"ok": true}\n```'},
                    }
                ],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5},
            },
        )

    provider = OpenAICompatibleProvider(
        profiles=MODEL_PROFILES,
        environment=_base_env(MFI_STRUCTURED_OUTPUT_MODE="json_object"),
        transport=httpx.MockTransport(handler),
    )
    req = _request(schema={"type": "object", "properties": {"ok": {"type": "boolean"}}})
    assert provider.describe(req)["response_schema_version"] == "json-object-prompt-v1"
    response = provider.generate(req)
    assert response.text == '{"ok": true}'
    assert seen[0]["response_format"] == {"type": "json_object"}
    assert "OUTPUT JSON CONTRACT" in seen[0]["messages"][0]["content"]
    assert "reasoning_effort" not in seen[0]


@pytest.mark.parametrize(
    "status,error_code,expected_code,expected_cat,retryable,outcome",
    [
        (
            400,
            "invalid_request_error",
            "model_configuration_failed",
            "request_rejected",
            False,
            "rejected",
        ),
        (
            401,
            "authentication_error",
            "model_authorization_failed",
            "authorization",
            False,
            "rejected",
        ),
        (
            403,
            "permission_denied",
            "model_authorization_failed",
            "authorization",
            False,
            "rejected",
        ),
        (404, "model_not_found", "model_unavailable", "model_unavailable", False, "rejected"),
        (429, "rate_limit_exceeded", "model_quota_exceeded", "quota", False, "rejected"),
        (500, "server_error", "model_transport_failed", "transport", True, "unknown"),
        (503, "service_unavailable", "model_transport_failed", "transport", True, "unknown"),
        (504, None, "model_timeout", "timeout", True, "unknown"),
    ],
)
def test_http_errors_sanitized_without_leaking_body_or_key(
    status, error_code, expected_code, expected_cat, retryable, outcome
):
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status,
            json={
                "error": {
                    "code": error_code,
                    "message": "SECRET BODY AND synthetic-secret-sentinel MUST NEVER ESCAPE",
                }
            },
        )

    provider = OpenAICompatibleProvider(
        profiles=MODEL_PROFILES,
        environment=_base_env(),
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(ModelFailure) as caught:
        provider.generate(_request(schema={"type": "object"}))
    err = caught.value
    assert err.code == expected_code
    assert err.retryable is retryable
    assert err.diagnostic["api_backend"] == "openai_compatible"
    assert err.diagnostic["category"] == expected_cat
    assert err.diagnostic["outcome"] == outcome
    assert err.diagnostic["http_status"] == status
    assert err.diagnostic["provider_status"] == error_code
    assert "SECRET BODY" not in json.dumps(err.diagnostic)
    assert "synthetic-secret-sentinel" not in json.dumps(err.diagnostic)


@pytest.mark.parametrize(
    "exc_cls,expected_code,expected_cat",
    [
        (httpx.ReadTimeout, "model_timeout", "timeout"),
        (httpx.ConnectError, "model_transport_failed", "transport"),
    ],
)
def test_transport_and_timeout_exceptions_normalized(exc_cls, expected_code, expected_cat):
    def handler(_request: httpx.Request) -> httpx.Response:
        raise exc_cls("synthetic-secret-sentinel network fault")

    provider = OpenAICompatibleProvider(
        profiles=MODEL_PROFILES,
        environment=_base_env(),
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(ModelFailure) as caught:
        provider.generate(_request(schema={"type": "object"}))
    assert caught.value.code == expected_code
    assert caught.value.retryable is True
    assert caught.value.diagnostic["category"] == expected_cat
    assert caught.value.diagnostic["outcome"] == "unknown"


def test_base_url_validation_and_offline_preflight():
    assert validate_base_url("http://127.0.0.1:8000/v1/") == "http://127.0.0.1:8000/v1"
    with pytest.raises(ValueError):
        validate_base_url("http://remote.example.com/v1")
    with pytest.raises(ValueError):
        validate_base_url("https://user:pass@api.example.com/v1")

    ready = inspect_openai_compatible(profiles=MODEL_PROFILES, environment=_base_env())
    assert ready["ready"] is True
    assert ready["network_calls"] == 0
    assert "synthetic-secret-sentinel" not in json.dumps(ready)

    incomplete = inspect_openai_compatible(profiles=MODEL_PROFILES, environment={})
    assert incomplete["ready"] is False
