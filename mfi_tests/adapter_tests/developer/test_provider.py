"""Offline routing and process contracts. No private .env or network calls."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.bootstrap import compose
from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.developer.llm import GeminiDeveloperProvider
from app.shared.infrastructure.developer.preflight import inspect
from app.shared.infrastructure.gcp.llm import GeminiProvider
from app.shared.llm.structured import ModelFailure

ROOT = Path(__file__).resolve().parents[6]
RUNTIME = ROOT / "qa/p07/gemini-runtime/Scripts/python.exe"


@pytest.fixture
def model_request():
    return ModelRequest(
        profile="mfi_draft",
        instructions="Synthetic instructions",
        input_text="Synthetic evidence",
        response_schema={"type": "object"},
        max_output_tokens=256,
        timeout_seconds=10,
    )


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-key-${literal}")
    monkeypatch.setenv("GEMINI_PYTHON", sys.executable)


def test_local_routing_ignores_vertex_and_google_key(monkeypatch, tmp_path, configured):
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "gemini")
    for key in ("GOOGLE_GENAI_USE_VERTEXAI", "GOOGLE_GENAI_USE_ENTERPRISE"):
        monkeypatch.setenv(key, "true")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "nonexistent-file")
    monkeypatch.setenv("VERTEX_PROJECT_ID", "unused")
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "unused")
    monkeypatch.setenv("GOOGLE_CLOUD_LOCATION", "unused")
    monkeypatch.setenv("GOOGLE_API_KEY", "wrong-key")
    monkeypatch.setattr(GeminiProvider, "__init__", lambda *a: pytest.fail("Vertex selected"))
    deps = compose(Settings("local", "http://127.0.0.1:5173", tmp_path))
    assert isinstance(deps.model, GeminiDeveloperProvider)
    assert deps.model.child_configuration("count") == (
        {},
        {"GEMINI_API_KEY": "synthetic-key-${literal}"},
    )


@pytest.mark.parametrize("key", [None, "", "   "])
def test_missing_key_never_uses_google_alias(monkeypatch, tmp_path, key):
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "gemini")
    monkeypatch.setenv("GOOGLE_API_KEY", "not-supported")
    if key is not None:
        monkeypatch.setenv("GEMINI_API_KEY", key)
    with pytest.raises(ValueError, match="GEMINI_API_KEY"):
        compose(Settings("local", "http://localhost:5173", tmp_path / "unused"))
    assert not (tmp_path / "unused").exists()


@pytest.mark.parametrize("provider", ["vertex", "openai", "gemini-developer", "Gemini"])
def test_invalid_selector_fails_before_storage(monkeypatch, tmp_path, provider):
    monkeypatch.setenv("MFI_MODEL_PROVIDER", provider)
    with pytest.raises(ValueError, match="MFI_MODEL_PROVIDER"):
        compose(Settings("local", "http://localhost:5173", tmp_path / "unused"))
    assert not (tmp_path / "unused").exists()


@pytest.mark.parametrize(
    "model", ["", " ", "https://proxy.invalid/model", "projects/private/models/gemini", "gpt-4"]
)
def test_invalid_model_no_substitution(monkeypatch, configured, model):
    monkeypatch.setenv("GEMINI_MODEL", model)
    with pytest.raises(ValueError, match="GEMINI_MODEL"):
        GeminiDeveloperProvider(profiles=MODEL_PROFILES)


def test_unset_model_and_cloud_placeholder(monkeypatch, tmp_path):
    assert compose(Settings("local", "http://localhost:5173", tmp_path)).model is None
    with pytest.raises(RuntimeError, match="P13"):
        compose(Settings("gcp", "http://localhost:5173", tmp_path))


@pytest.mark.parametrize("profile", ["mfi_draft", "mfi_rewrite"])
def test_process_payload_settings_and_secret_isolation(
    monkeypatch, configured, model_request, profile
):
    request = model_request.model_copy(update={"profile": profile})
    monkeypatch.setenv("GOOGLE_API_KEY", "wrong-key")
    monkeypatch.setenv("GOOGLE_GEMINI_BASE_URL", "https://wrong.invalid")
    monkeypatch.setenv("SEERIST_API_KEY", "source-secret")
    seen = []

    def run(arguments, **kwargs):
        payload = json.loads(kwargs["input"])
        seen.append(payload)
        assert "synthetic-key" not in kwargs["input"] + str(arguments)
        assert (
            not {"GOOGLE_API_KEY", "SEERIST_API_KEY", "GOOGLE_GEMINI_BASE_URL"}
            & kwargs["env"].keys()
        )
        if payload["mode"] != "describe":
            assert kwargs["env"]["GEMINI_API_KEY"] == "synthetic-key-${literal}"
        assert kwargs["timeout"] == request.timeout_seconds
        if os.name == "nt":
            assert arguments[1] == "-S"
            assert "Scripts" not in arguments[0]
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps(
                {"version": "1.75.0"} if payload["mode"] == "describe" else {"tokens": 9}
            ),
        )

    monkeypatch.setattr(subprocess, "run", run)
    model = GeminiDeveloperProvider(profiles=MODEL_PROFILES)
    metadata = model.describe(request)
    assert metadata["api_backend"] == "gemini_developer_api"
    assert metadata["location"] is None
    assert metadata["response_schema_version"] == "gemini-json-bounded-v1"
    assert metadata["profile"] == profile
    assert model.count_tokens(request) == 9
    assert seen[-1]["request"] == request.model_dump(mode="json")
    assert "project" not in seen[-1] and "location" not in seen[-1]


def test_vertex_credentials_do_not_need_developer_key(monkeypatch, model_request):
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic-project")
    monkeypatch.setenv("VERTEX_LOCATION", "global")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "synthetic-adc.json")
    payload, environment = GeminiProvider(profiles=MODEL_PROFILES).child_configuration("generate")
    assert payload == {"project": "synthetic-project", "location": "global"}
    assert environment == {"GOOGLE_APPLICATION_CREDENTIALS": "synthetic-adc.json"}


def test_offline_preflight_real_sdk(monkeypatch):
    if not RUNTIME.is_file():
        pytest.skip("Optional locked SDK runtime absent")
    monkeypatch.setenv("GEMINI_PYTHON", str(RUNTIME))
    monkeypatch.setenv("GEMINI_API_KEY", "private-sentinel")
    result = inspect(profiles=MODEL_PROFILES)
    assert result["isolated_runtime_present"] and result["sdk_version_supported"]
    assert result["api_key_present"] and result["profiles_valid"]
    assert not result["authentication_verified"] and result["network_calls"] == 0
    assert "private-sentinel" not in json.dumps(result)
    assert "project_configured" not in result


def test_actual_developer_describe_without_network(monkeypatch, model_request):
    if not RUNTIME.is_file():
        pytest.skip("Optional locked SDK runtime absent")
    monkeypatch.setenv("GEMINI_PYTHON", str(RUNTIME))
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic")
    result = GeminiDeveloperProvider(profiles=MODEL_PROFILES).describe(model_request)
    assert result["provider_version"] == "google-genai/1.75.0"


@pytest.mark.parametrize("provider", [GeminiDeveloperProvider, GeminiProvider])
def test_actual_deadline_kills_sdk_interpreter(
    monkeypatch, tmp_path, configured, model_request, provider
):
    marker = tmp_path / "pid"
    script = tmp_path / "sleeper.py"
    script.write_text(
        "import os,time\nfrom pathlib import Path\nPath("
        + repr(str(marker))
        + ").write_text(str(os.getpid()))\ntime.sleep(30)\n"
    )
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic")
    monkeypatch.setattr(provider, "runner", script)
    started = time.monotonic()
    with pytest.raises(ModelFailure) as caught:
        provider(profiles=MODEL_PROFILES).generate(
            model_request.model_copy(update={"timeout_seconds": 2})
        )
    assert time.monotonic() - started < 8
    assert caught.value.code == "model_timeout"
    assert caught.value.diagnostic["outcome"] == "unknown"
    pid = int(marker.read_text())
    if os.name == "nt":
        import ctypes

        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
        if handle:
            code = ctypes.c_ulong()
            ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
            ctypes.windll.kernel32.CloseHandle(handle)
            assert code.value != 259  # STILL_ACTIVE
    else:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
