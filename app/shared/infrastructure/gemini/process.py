"""SDK-free process boundary shared by explicitly separate Gemini adapters."""

import json
import os
import subprocess
import threading
from collections.abc import Mapping
from pathlib import Path

from app.shared.llm.structured import ModelFailure
from app.shared.llm.structured_types import ModelResponse


def runtime_command(executable, runner, environment):
    if not executable or not Path(executable).is_file():
        raise ValueError("Configure GEMINI_PYTHON with the isolated SDK interpreter")
    # On Linux the venv executable can be a symlink to the system Python.
    # pyvenv.cfg belongs to the environment containing the invoked path.
    runtime = Path(executable).absolute().parent.parent
    configuration = runtime / "pyvenv.cfg"
    if not configuration.is_file():
        raise ValueError("GEMINI_PYTHON must point to an isolated virtual environment")
    arguments = [executable, str(runner)]
    if os.name == "nt":
        values = dict(
            line.split(" = ", 1) for line in configuration.read_text().splitlines() if " = " in line
        )
        interpreter = Path(values["home"]) / "python.exe"
        if not interpreter.is_file():
            raise ValueError("The isolated SDK base interpreter is missing")
        environment["PYTHONPATH"] = str(runtime / "Lib" / "site-packages")
        arguments = [str(interpreter), "-S", str(runner)]
    return arguments


class GeminiProcessProvider:
    def __init__(self, *, profiles: Mapping[str, str]):
        self.profiles = dict(profiles)
        self._describe_lock = threading.Lock()
        self._describe_cache: dict[tuple[str, str], str] = {}

    def profile(self, task):
        return self.resolve_profile(self.profiles[task])

    def child_configuration(self, mode):
        return {}, {}

    def failure(self, code, phase, category, outcome, *, retryable=False):
        return ModelFailure(
            code,
            retryable=retryable,
            diagnostic={
                "api_backend": self.api_backend,
                "phase": phase,
                "category": category,
                "outcome": outcome,
            },
        )

    def _run(self, request, mode):
        phase = "configuration"
        started = False
        try:
            settings = self.profile(request.profile)
            if not 0 <= settings.temperature <= 2 or settings.reasoning_effort not in {
                "low",
                "medium",
                "high",
            }:
                raise ValueError("Invalid Gemini profile")
            payload = {
                "mode": mode,
                "request": request.model_dump(mode="json"),
                "model": settings.model,
                "temperature": settings.temperature,
                "thinking_level": settings.reasoning_effort,
            }
            environment = {
                k: v
                for k, v in os.environ.items()
                if not k.upper().startswith(
                    (
                        "GEMINI_",
                        "GOOGLE_",
                        "VERTEX_",
                        "GCLOUD_",
                        "GCP_",
                        "SEERIST_",
                        "RELIEFWEB_",
                        "PYTHON",
                    )
                )
            }
            extra_payload, extra_environment = self.child_configuration(mode)
            payload.update(extra_payload)
            environment.update(extra_environment)
            environment["PYTHONUTF8"] = "1"
            arguments = runtime_command(os.environ.get("GEMINI_PYTHON"), self.runner, environment)
            phase = "configuration" if mode == "describe" else mode
            started = True
            result = subprocess.run(
                arguments,
                input=json.dumps(payload, ensure_ascii=False),
                text=True,
                encoding="utf-8",
                capture_output=True,
                timeout=request.timeout_seconds,
                check=False,
                env=environment,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            if result.returncode:
                raise self.failure(
                    "model_configuration_failed",
                    phase,
                    "configuration",
                    "unknown" if mode != "describe" else "not_sent",
                )
            output = json.loads(result.stdout)
            if "failure" in output:
                allowed = {
                    "model_authorization_failed",
                    "model_unavailable",
                    "model_quota_exceeded",
                    "model_timeout",
                    "model_transport_failed",
                    "model_configuration_failed",
                }
                code = output["failure"]
                if code not in allowed:
                    raise ValueError("Invalid child failure code")
                raise ModelFailure(
                    code,
                    retryable=output.get("retryable", False),
                    diagnostic=output.get("diagnostic"),
                )
            return output
        except subprocess.TimeoutExpired:
            # run() kills and waits for the actual CPython process, not a venv redirector.
            raise self.failure(
                "model_timeout",
                phase,
                "timeout",
                "unknown" if mode != "describe" else "not_sent",
                retryable=True,
            ) from None
        except ModelFailure:
            raise
        except Exception:
            # Exception chains can contain stdout, request data or the child environment.
            raise self.failure(
                "model_configuration_failed",
                phase,
                "configuration",
                "unknown" if started and mode != "describe" else "not_sent",
            ) from None

    def describe(self, request):
        executable = os.environ.get("GEMINI_PYTHON", "")
        key = (executable, str(self.runner))
        with self._describe_lock:
            version = self._describe_cache.get(key)
        if version is None:
            version = self._run(request, "describe")["version"]
            with self._describe_lock:
                self._describe_cache[key] = version
        try:
            settings = self.profile(request.profile)
            if not 0 <= settings.temperature <= 2 or settings.reasoning_effort not in {
                "low",
                "medium",
                "high",
            }:
                raise ValueError("Invalid Gemini profile")
        except ModelFailure:
            raise
        except (KeyError, TypeError, ValueError, OSError):
            raise self.failure(
                "model_configuration_failed", "configuration", "configuration", "not_sent"
            ) from None
        return {
            "profile": request.profile,
            "provider_version": "google-genai/" + version,
            "api_backend": self.api_backend,
            "api_version": self.api_version,
            "model_id": settings.model,
            "temperature": settings.temperature,
            "max_output_tokens": request.max_output_tokens,
            "location": settings.location,
            "timeout_seconds": request.timeout_seconds,
            "sdk_attempts": 1,
            "reasoning_effort": settings.reasoning_effort,
            "response_schema_version": self.schema_version,
        }

    def count_tokens(self, request):
        tokens = self._run(request, "count").get("tokens")
        if not isinstance(tokens, int) or isinstance(tokens, bool) or tokens < 0:
            raise self.failure(
                "model_configuration_failed", "count", "invalid_response", "received"
            )
        return tokens

    def generate(self, request):
        try:
            return ModelResponse.model_validate(self._run(request, "generate"))
        except ValueError:
            raise self.failure(
                "model_configuration_failed", "generate", "invalid_response", "received"
            ) from None
