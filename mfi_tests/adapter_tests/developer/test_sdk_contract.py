"""Run actual SDK serialization and error mapping in its isolated environment."""

import json
import os
import subprocess
from pathlib import Path

import pytest

from app.services.mfi_drafter.context_schemas import ContextOutput
from app.services.mfi_drafter.drafting import DraftOutput
from app.shared.infrastructure.gemini.process import runtime_command

ROOT = Path(__file__).resolve().parents[6]
RUNTIME = ROOT / "qa/p07/gemini-runtime/Scripts/python.exe"
PROBE = Path(__file__).with_name("sdk_contract_probe.py")


def probe(
    backend,
    *,
    mode="generate",
    response=None,
    status=200,
    transport_error=None,
    schema=None,
    invalid_schema=False,
):
    if not RUNTIME.is_file():
        pytest.skip("Optional SDK runtime absent")
    case = {
        "backend": backend,
        "invalid_schema": invalid_schema,
        "status": status,
        "transport_error": transport_error,
        "response": response
        or {
            "candidates": [
                {"content": {"parts": [{"text": '{"ok":true}'}]}, "finishReason": "STOP"}
            ],
            "usageMetadata": {
                "promptTokenCount": 11,
                "candidatesTokenCount": 7,
                "thoughtsTokenCount": 5,
            },
        },
        "payload": {
            "mode": mode,
            "model": "gemini-3.1-pro-preview",
            "temperature": 1,
            "thinking_level": "low",
            "project": "synthetic-project",
            "location": "global",
            "request": {
                "instructions": "Synthetic instructions",
                "input_text": "Synthetic evidence",
                "response_schema": schema
                or {"type": "object", "properties": {"ok": {"type": "boolean"}}},
                "max_output_tokens": 256,
                "timeout_seconds": 10,
            },
        },
    }
    environment = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("GOOGLE_", "GEMINI_", "VERTEX_", "PYTHON"))
    }
    environment["PYTHONUTF8"] = "1"
    args = runtime_command(str(RUNTIME), PROBE, environment)
    try:
        result = subprocess.run(
            args,
            input=json.dumps(case),
            text=True,
            capture_output=True,
            env=environment,
            timeout=20,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        pytest.fail(str(error.stderr))
    assert result.returncode == 0, result.stderr
    assert "SECRET SOURCE" not in result.stdout
    assert "synthetic-selected-key" not in result.stdout
    return json.loads(result.stdout)


@pytest.mark.parametrize("backend", ["gemini_developer_api", "vertex_ai"])
@pytest.mark.parametrize(
    "schema", [ContextOutput.model_json_schema(), DraftOutput.model_json_schema()]
)
def test_real_sdk_generate_serialization(backend, schema):
    result = probe(backend, schema=schema)
    assert result["text"] == '{"ok":true}'
    assert result["input_tokens"] == 11 and result["output_tokens"] == 12
    assert result["finish_reason"] == "STOP" and result["latency_ms"] >= 0


@pytest.mark.parametrize("backend", ["gemini_developer_api", "vertex_ai"])
def test_real_sdk_count_full_envelope(backend):
    assert probe(backend, mode="count", response={"totalTokens": 42}) == {"tokens": 42}


@pytest.mark.parametrize("backend", ["gemini_developer_api", "vertex_ai"])
@pytest.mark.parametrize(
    "status,category,code,retryable",
    [
        (400, "request_rejected", "model_configuration_failed", False),
        (401, "authorization", "model_authorization_failed", False),
        (403, "authorization", "model_authorization_failed", False),
        (404, "model_unavailable", "model_unavailable", False),
        (429, "quota", "model_quota_exceeded", False),
        (500, "transport", "model_transport_failed", True),
        (503, "transport", "model_transport_failed", True),
    ],
)
def test_provider_errors_are_sanitized_once(backend, status, category, code, retryable):
    result = probe(
        backend,
        status=status,
        response={
            "error": {
                "code": status,
                "status": "UNKNOWN",
                "message": "SECRET SOURCE BODY AND KEY MUST NOT ESCAPE",
            }
        },
    )
    assert result["failure"] == code and result["retryable"] is retryable
    assert result["diagnostic"]["phase"] == "generate"
    assert result["diagnostic"]["category"] == category
    assert result["diagnostic"]["http_status"] == status
    assert result["diagnostic"]["outcome"] == ("rejected" if status < 500 else "unknown")


@pytest.mark.parametrize("mode", ["count", "generate"])
@pytest.mark.parametrize(
    "kind,code", [("timeout", "model_timeout"), ("transport", "model_transport_failed")]
)
def test_transport_phase_and_uncertainty(mode, kind, code):
    result = probe("gemini_developer_api", mode=mode, transport_error=kind)
    assert result["failure"] == code
    assert result["diagnostic"]["phase"] == mode and result["diagnostic"]["outcome"] == "unknown"


@pytest.mark.parametrize(
    "response,reason,text",
    [
        ({"candidates": []}, "missing_candidate", ""),
        ({"promptFeedback": {"blockReason": "SAFETY"}}, "SAFETY", ""),
        (
            {
                "candidates": [
                    {"finishReason": "MAX_TOKENS", "content": {"parts": [{"text": "partial"}]}}
                ]
            },
            "MAX_TOKENS",
            "partial",
        ),
        (
            {
                "candidates": [
                    {"finishReason": "STOP", "content": {"parts": [{"text": "invalid JSON"}]}}
                ]
            },
            "STOP",
            "invalid JSON",
        ),
    ],
)
def test_response_states_are_preserved_for_domain_validation(response, reason, text):
    result = probe("gemini_developer_api", response=response)
    assert result["finish_reason"] == reason and result["text"] == text


@pytest.mark.parametrize("backend", ["gemini_developer_api", "vertex_ai"])
def test_invalid_schema_is_classified_before_client_or_network(backend):
    result = probe(
        backend, schema={"$ref": "https://untrusted.invalid/schema"}, invalid_schema=True
    )
    assert result["failure"] == "model_configuration_failed"
    assert result["diagnostic"]["phase"] == "configuration"
    assert result["diagnostic"]["outcome"] == "not_sent"
