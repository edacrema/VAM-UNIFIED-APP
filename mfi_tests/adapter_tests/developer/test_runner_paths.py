"""Exercise provider path selection and actual runner entrypoints from another cwd."""

import subprocess
from pathlib import Path

import pytest

from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.shared.infrastructure.developer.llm import GeminiDeveloperProvider
from app.shared.infrastructure.gcp.llm import GeminiProvider

ROOT = Path(__file__).resolve().parents[6]
RUNTIME = ROOT / "qa/p07/gemini-runtime/Scripts/python.exe"
PROBE = Path(__file__).with_name("runner_entrypoint_probe.py")


@pytest.mark.parametrize("provider_type", [GeminiDeveloperProvider, GeminiProvider])
@pytest.mark.parametrize("mode", ["describe", "count_tokens", "generate"])
def test_actual_selected_runner_from_foreign_cwd(monkeypatch, tmp_path, provider_type, mode):
    assert RUNTIME.is_file(), "The required provider gate needs the locked isolated SDK runtime"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-runner-key")
    monkeypatch.setenv("GEMINI_PYTHON", str(RUNTIME))
    monkeypatch.setenv("VERTEX_PROJECT_ID", "synthetic-project")
    real_run = subprocess.run
    seen = []
    model = provider_type(profiles=MODEL_PROFILES)

    def isolated_transport(args, **kwargs):
        # Keep the runtime, payload and sanitized environment selected by production.
        # The wrapper only installs a mock HTTP transport, then executes this exact file.
        runner = Path(args[-1])
        assert runner == model.runner and runner.is_file() and runner.is_absolute()
        assert runner.parent.name == (
            "developer" if provider_type is GeminiDeveloperProvider else "gcp"
        )
        assert runner.parent.parent.name == "infrastructure"
        seen.append(str(runner))
        return real_run([*args[:-1], str(PROBE), str(runner)], **kwargs)

    monkeypatch.setattr(subprocess, "run", isolated_transport)
    request = ModelRequest(
        profile="mfi_draft",
        instructions="Synthetic instructions",
        input_text="Synthetic evidence",
        response_schema={"type": "object", "properties": {"ok": {"type": "boolean"}}},
        max_output_tokens=256,
        timeout_seconds=20,
    )
    result = getattr(model, mode)(request)
    if mode == "describe":
        assert result["provider_version"] == "google-genai/1.75.0"
    elif mode == "count_tokens":
        assert result == 42
    else:
        assert result.text == '{"ok":true}' and result.input_tokens == 11
    assert seen == [str(model.runner)]
