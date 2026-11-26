"""Offline contract tests for BedrockConverseProvider (works without boto3 installed)."""

import json

import pytest

from app.services.mfi_drafter.drafting import DraftOutput
from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.services.mfi_drafter.schemas import ModelSettingsSnapshot
from app.shared.infrastructure.providers.bedrock import (
    BedrockConverseProvider,
    inspect_aws_bedrock,
    validate_aws_region,
)
from app.shared.llm.structured import ModelFailure


def _request(schema=None):
    return ModelRequest(
        profile="mfi_draft",
        instructions="Draft section carefully.",
        input_text='{"unit":"availability"}',
        response_schema=schema if schema is not None else DraftOutput.model_json_schema(),
        max_output_tokens=2048,
        timeout_seconds=45,
    )


def _env(**extra):
    return {
        "AWS_REGION": "eu-west-1",
        "MFI_MODEL": "eu.anthropic.claude-sonnet-4-20250514-v1:0",
        "MFI_TEMPERATURE": "0.0",
        **extra,
    }


class _FakeBedrockClient:
    def __init__(self, *, response=None, count_response=None, error=None):
        self.calls = []
        self.count_calls = []
        self._response = response
        self._count_response = count_response
        self._error = error

    def converse(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._response

    def count_tokens(self, **kwargs):
        self.count_calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._count_response


class _FakeClientError(Exception):
    def __init__(self, code: str, http_status: int, message: str):
        super().__init__(message)
        self.response = {
            "Error": {"Code": code, "Message": message},
            "ResponseMetadata": {"HTTPStatusCode": http_status},
        }


def test_bedrock_tool_use_mode_normalizes_stop_reason_and_cache_point():
    fake = _FakeBedrockClient(
        response={
            "stopReason": "tool_use",
            "output": {
                "message": {
                    "role": "assistant",
                    "content": [
                        {"reasoningContent": {"reasoningText": {"text": "private scratchpad"}}},
                        {
                            "toolUse": {
                                "toolUseId": "tu-1",
                                "name": "emit_structured_output",
                                "input": {"ok": True},
                            }
                        },
                    ],
                }
            },
            "usage": {"inputTokens": 310, "outputTokens": 95},
            "ResponseMetadata": {"RequestId": "req-123"},
        },
        count_response={"inputTokens": 300},
    )
    provider = BedrockConverseProvider(
        profiles=MODEL_PROFILES,
        environment=_env(
            MFI_BEDROCK_PROMPT_CACHE="true",
            MFI_TOKEN_COUNT_MODE="provider_api",
        ),
        client_factory=lambda _timeout: fake,
    )
    req = _request()
    meta = ModelSettingsSnapshot.model_validate(provider.describe(req))
    assert meta.api_backend == "aws_bedrock"
    assert meta.api_version == "converse"
    assert meta.location == "eu-west-1"
    assert meta.response_schema_version == "bedrock-tool-v1"
    assert meta.sdk_attempts == 1

    assert provider.count_tokens(req) == 300
    assert len(fake.count_calls) == 1

    response = provider.generate(req)
    assert response.text == '{"ok": true}'
    assert response.finish_reason == "stop"
    assert response.raw_finish_reason == "tool_use"
    assert response.input_tokens == 310
    assert response.output_tokens == 95
    assert fake.calls[0]["system"][-1] == {"cachePoint": {"type": "default"}}
    assert fake.calls[0]["toolConfig"]["toolChoice"] == {"tool": {"name": "emit_structured_output"}}


def test_bedrock_native_json_schema_mode_and_end_turn():
    fake = _FakeBedrockClient(
        response={
            "stopReason": "end_turn",
            "output": {
                "message": {
                    "role": "assistant",
                    "content": [{"text": '{"ok":true}'}],
                }
            },
            "usage": {"inputTokens": 50, "outputTokens": 12},
        }
    )
    provider = BedrockConverseProvider(
        profiles=MODEL_PROFILES,
        environment=_env(MFI_STRUCTURED_OUTPUT_MODE="json_schema_strict"),
        client_factory=lambda _timeout: fake,
    )
    req = _request(schema={"type": "object", "properties": {"ok": {"type": "boolean"}}})
    assert provider.describe(req)["response_schema_version"] == "bedrock-converse-schema-v1"
    response = provider.generate(req)
    assert response.finish_reason == "stop"
    assert response.raw_finish_reason == "end_turn"
    assert fake.calls[0]["outputConfig"]["textFormat"]["type"] == "json_schema"
    assert "toolConfig" not in fake.calls[0]


@pytest.mark.parametrize(
    "aws_code,http_status,expected_code,expected_cat,retryable,outcome",
    [
        (
            "AccessDeniedException",
            403,
            "model_authorization_failed",
            "authorization",
            False,
            "rejected",
        ),
        (
            "ResourceNotFoundException",
            404,
            "model_unavailable",
            "model_unavailable",
            False,
            "rejected",
        ),
        ("ThrottlingException", 429, "model_quota_exceeded", "quota", False, "rejected"),
        (
            "ValidationException",
            400,
            "model_configuration_failed",
            "request_rejected",
            False,
            "rejected",
        ),
        ("ModelTimeoutException", 504, "model_timeout", "timeout", True, "unknown"),
        (
            "ServiceUnavailableException",
            503,
            "model_transport_failed",
            "transport",
            True,
            "unknown",
        ),
    ],
)
def test_bedrock_errors_sanitized(
    aws_code, http_status, expected_code, expected_cat, retryable, outcome
):
    fake = _FakeBedrockClient(
        error=_FakeClientError(aws_code, http_status, "SECRET PROMPT AND KEY MUST NOT LEAK")
    )
    provider = BedrockConverseProvider(
        profiles=MODEL_PROFILES,
        environment=_env(),
        client_factory=lambda _timeout: fake,
    )
    with pytest.raises(ModelFailure) as caught:
        provider.generate(_request(schema={"type": "object"}))
    err = caught.value
    assert err.code == expected_code
    assert err.retryable is retryable
    assert err.diagnostic["api_backend"] == "aws_bedrock"
    assert err.diagnostic["category"] == expected_cat
    assert err.diagnostic["provider_status"] == aws_code
    assert err.diagnostic["outcome"] == outcome
    assert "SECRET PROMPT" not in json.dumps(err.diagnostic)


def test_bedrock_region_validation_and_preflight():
    assert validate_aws_region("eu-west-1") == "eu-west-1"
    with pytest.raises(ValueError):
        validate_aws_region("invalid region")
    report = inspect_aws_bedrock(profiles=MODEL_PROFILES, environment=_env())
    assert report["api_backend"] == "aws_bedrock"
    assert report["checks"]["region_configured"] is True
    assert report["checks"]["profiles_valid"] is True
    assert report["network_calls"] == 0


def test_cloud_providers_and_fail_closed_cloud_mode(tmp_path):
    from app.services.mfi_drafter.source_policy import SOURCE_POLICY
    from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
    from app.shared.infrastructure.config import Settings
    from app.shared.infrastructure.factory import cloud_providers, compose_infrastructure

    settings = Settings.from_environment(
        {
            "LOCAL_MODE": "false",
            "MFI_CLOUD_RUNTIME": "cloud",
            "FRONTEND_ORIGIN": "https://mfi.example",
        }
    )
    assert settings.mode == "cloud"
    with pytest.raises(RuntimeError, match="Cloud infrastructure"):
        compose_infrastructure(
            settings,
            storage_policy=STORAGE_POLICY,
            checkpoint_policy=CHECKPOINT_POLICY,
            source_policy=SOURCE_POLICY,
            model_profiles=MODEL_PROFILES,
        )
    bundle = cloud_providers(
        {
            "MFI_MODEL_PROVIDER": "aws_bedrock",
            "AWS_REGION": "eu-west-1",
            "MFI_MODEL": "mistral.mistral-large-2407-v1:0",
            "MFI_TEMPERATURE": "0.0",
            "RELIEFWEB_APPNAME": "synthetic-app",
            "SEERIST_API_KEY": "synthetic-key",
        },
        profiles=MODEL_PROFILES,
        source_policy=SOURCE_POLICY,
    )
    try:
        assert isinstance(bundle.model, BedrockConverseProvider)
        assert set(bundle.sources) == {"reliefweb", "seerist"}
    finally:
        bundle.close()
