"""Manual bounded availability check; never prints credentials or provider bodies."""

import json
import os
import time
from pathlib import Path

from app.services.mfi_drafter.model_contracts import MODEL_PROFILES, ModelRequest
from app.shared.infrastructure.gcp.llm import GeminiProvider
from app.shared.llm.structured import ModelFailure


def main():
    root = Path(__file__).resolve().parents[6]
    runtime = root / "qa/p07/gemini-runtime/Scripts/python.exe"
    os.environ.setdefault("GEMINI_PYTHON", str(runtime))
    request = ModelRequest(
        profile="mfi_draft",
        instructions="Availability check; token counting only.",
        input_text="A short non-private request.",
        response_schema={"type": "object"},
        max_output_tokens=256,
        timeout_seconds=60,
    )
    model = GeminiProvider(profiles=MODEL_PROFILES)
    started = time.monotonic()
    result = {"generative_calls": 0, "timeout_seconds": request.timeout_seconds}
    try:
        result["settings"] = model.describe(request)
        result["input_tokens"] = model.count_tokens(request)
        result["status"] = "succeeded"
    except ModelFailure as error:
        result.update(status="failed", failure_code=error.code)
    result["elapsed_seconds"] = round(time.monotonic() - started, 3)
    output = root / "qa/round4-completion/provider-probe.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
