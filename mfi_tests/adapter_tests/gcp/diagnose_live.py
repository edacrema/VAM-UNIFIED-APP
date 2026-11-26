"""Manual single-request diagnosis; raw provider detail stays in ignored QA."""

import asyncio
import json
import os
import sys
from pathlib import Path

if "--sdk-child" in sys.argv:
    import importlib.util

    payload = json.load(sys.stdin)
    module_path = Path(__file__).resolve().parents[1] / "sdk_runner.py"
    sys.path.insert(0, str(module_path.parent))
    spec = importlib.util.spec_from_file_location("isolated_runner", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    try:
        result = asyncio.run(module.invoke(payload))
        print(
            json.dumps(
                {
                    "status": "succeeded",
                    "input_tokens": result.get("input_tokens"),
                    "output_tokens": result.get("output_tokens"),
                    "tokens": result.get("tokens"),
                    "finish_reason": result.get("finish_reason"),
                }
            )
        )
    except Exception as error:
        Path(payload["private_diagnostic"]).write_text(str(error), encoding="utf-8")
        print(
            json.dumps(
                {
                    "status": "failed",
                    "exception": type(error).__name__,
                    "http_status": getattr(error, "code", None),
                }
            )
        )
else:
    import subprocess

    from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
    from app.shared.infrastructure.gcp.model_profiles import profile, project

    root = Path(__file__).resolve().parents[6]
    runtime = root / "qa/p07/gemini-runtime"
    configuration = dict(
        line.split(" = ", 1)
        for line in (runtime / "pyvenv.cfg").read_text().splitlines()
        if " = " in line
    )
    interpreter = Path(configuration["home"]) / "python.exe"
    request = json.loads(
        (root / "qa/round4-completion/failed-request-private.json").read_text(encoding="utf-8")
    )
    settings = profile(MODEL_PROFILES[request["profile"]])
    mode = sys.argv[-1] if sys.argv[-1] in {"count", "generate"} else "count"
    payload = {
        "mode": mode,
        "request": request,
        "model": settings.model,
        "location": settings.location,
        "temperature": settings.temperature,
        "thinking_level": settings.reasoning_effort,
        "project": project(),
        "private_diagnostic": str(root / "qa/round4-completion/sdk-diagnostic-private.txt"),
    }
    result = subprocess.run(
        [str(interpreter), "-S", str(Path(__file__).resolve()), "--sdk-child"],
        input=json.dumps(payload),
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=60,
        env={**os.environ, "PYTHONPATH": str(runtime / "Lib/site-packages"), "PYTHONUTF8": "1"},
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    print(
        result.stdout.strip() if result.returncode == 0 else json.dumps({"status": "child_failed"})
    )
