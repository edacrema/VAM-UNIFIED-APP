"""Provider-specific contract tests; core remains importable without Google SDK."""

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.shared.infrastructure.gcp.llm import GeminiProvider
from app.shared.llm.structured import ModelFailure


@pytest.fixture
def model_request():
    return ModelRequest(
        profile="mfi_draft",
        instructions="Complete instructions",
        input_text="Evidence",
        response_schema={"type": "object"},
        max_output_tokens=256,
        timeout_seconds=1,
    )


def test_full_count_envelope_and_effective_profile(monkeypatch, model_request):
    monkeypatch.setenv("GEMINI_PYTHON", __import__("sys").executable)
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic-project")
    seen = []

    def run(args, **kwargs):
        payload = json.loads(kwargs["input"])
        seen.append((payload, kwargs))
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps(
                {"version": "synthetic-sdk"} if payload["mode"] == "describe" else {"tokens": 7}
            ),
        )

    monkeypatch.setattr(subprocess, "run", run)
    model = GeminiProvider(profiles=MODEL_PROFILES)
    settings = model.describe(model_request)
    assert settings["sdk_attempts"] == 1 and settings["location"] == "global"
    # Second describe call on same provider instance reuses cached SDK version without spawning.
    assert model.describe(model_request)["provider_version"] == "google-genai/synthetic-sdk"
    assert sum(1 for payload, _ in seen if payload["mode"] == "describe") == 1
    assert model.count_tokens(model_request) == 7
    payload, kwargs = seen[-1]
    assert payload["request"] == model_request.model_dump(mode="json") and kwargs["timeout"] == 1
    assert payload["model"] == "gemini-3.1-pro-preview"


def test_hard_subprocess_deadline_normalized(monkeypatch, model_request):
    monkeypatch.setenv("GEMINI_PYTHON", __import__("sys").executable)
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic")

    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("sdk", 1)

    monkeypatch.setattr(subprocess, "run", timeout)
    with pytest.raises(ModelFailure) as caught:
        GeminiProvider(profiles=MODEL_PROFILES).generate(model_request)
    assert caught.value.code == "model_timeout" and caught.value.retryable


def test_authorization_not_repairable_and_no_model_substitution(monkeypatch, model_request):
    monkeypatch.setenv("GEMINI_PYTHON", __import__("sys").executable)
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic")
    monkeypatch.setenv("GEMINI_DRAFT_MODEL", "explicit-unavailable-model")

    def run(args, **kwargs):
        assert json.loads(kwargs["input"])["model"] == "explicit-unavailable-model"
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps({"failure": "model_authorization_failed", "retryable": False}),
        )

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ModelFailure) as caught:
        GeminiProvider(profiles=MODEL_PROFILES).generate(model_request)
    assert caught.value.code == "model_authorization_failed" and not caught.value.retryable


def test_actual_isolated_sdk_describe(model_request, monkeypatch):
    runtime = Path(__file__).resolve().parents[6] / "qa/p07/gemini-runtime/Scripts/python.exe"
    if not runtime.exists():
        pytest.skip("Optional isolated SDK runtime unavailable")
    monkeypatch.setenv("GEMINI_PYTHON", str(runtime))
    model_request = model_request.model_copy(update={"timeout_seconds": 15})
    assert (
        GeminiProvider(profiles=MODEL_PROFILES).describe(model_request)["provider_version"]
        == "google-genai/1.75.0"
    )
