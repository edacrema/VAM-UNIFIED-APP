"""Explicit production local startup. It never substitutes controlled providers."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from local_runtime import (
    BACKEND,
    FRONTEND,
    fresh_root,
    frontend_environment,
    launch,
    launch_python,
    require_ports,
    stop_owned,
    wait_ready,
    write_json,
)

sys.path.insert(0, str(BACKEND))
from app.environment import load_environment
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.factory import REGISTERED_PROVIDERS


def preflight():
    load_environment()
    settings = Settings.from_environment()
    selected = os.environ.get("MFI_MODEL_PROVIDER", "").strip()
    mb_selected = os.environ.get("MB_MODEL_PROVIDER", "").strip() or selected
    so_selected = os.environ.get("SO_MODEL_PROVIDER", "").strip() or selected
    valid_provider = selected in REGISTERED_PROVIDERS
    mb_enabled = os.environ.get("MB_ENABLED", "true").strip().lower() == "true"
    mb_valid_provider = (not mb_enabled) or (mb_selected in REGISTERED_PROVIDERS)
    so_enabled = os.environ.get("SO_ENABLED", "true").strip().lower() == "true"
    so_valid_provider = (not so_enabled) or (so_selected in REGISTERED_PROVIDERS)
    checks = {
        "mode": settings.mode,
        "source_credentials_present": {
            name: bool(os.environ.get(name))
            for name in ("SEERIST_API_KEY", "RELIEFWEB_APPNAME")
        },
        "model_provider": selected or None,
        "mb_model_provider": mb_selected or None,
        "so_model_provider": so_selected or None,
        "real_model_selected": valid_provider,
        "model_selection_error": (
            None
            if valid_provider
            else (
                "MFI_MODEL_PROVIDER must be one of "
                + ", ".join(sorted(REGISTERED_PROVIDERS))
                + " for real local startup"
            )
        ),
        "frontend_dependencies_present": (
            FRONTEND / "node_modules/vite/bin/vite.js"
        ).is_file(),
        "network_calls": 0,
    }
    if valid_provider:
        result = subprocess.run(
            [sys.executable, "-m", "app.preflight", "--provider", selected],
            cwd=BACKEND,
            capture_output=True,
            text=True,
            check=True,
        )
        checks["provider"] = json.loads(result.stdout)
    else:
        checks["provider"] = {"ready": False, "network_calls": 0}
    checks["ready_for_local_start"] = (
        settings.mode == "local"
        and all(checks["source_credentials_present"].values())
        and checks["real_model_selected"]
        and mb_valid_provider
        and so_valid_provider
        and checks["frontend_dependencies_present"]
        and bool(checks["provider"].get("ready"))
    )
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "start", "stop"))
    parser.add_argument("--run-root", type=Path)
    parser.add_argument(
        "--data-root",
        type=Path,
        help="Explicit local store; defaults to fresh RUN/data",
    )
    parser.add_argument(
        "--resume", action="store_true", help="Deliberately open an existing store"
    )
    parser.add_argument("--api-port", type=int, default=8027)
    parser.add_argument("--frontend-port", type=int, default=5177)
    args = parser.parse_args()
    if args.action == "preflight":
        checks = preflight()
        print(json.dumps(checks, indent=2))
        return 0 if checks["ready_for_local_start"] else 1
    if args.run_root is None:
        parser.error("--run-root is required")
    if args.action == "stop":
        root = args.run_root.resolve()
        if not (root / "processes.json").is_file():
            parser.error("No owned runner receipt at --run-root")
        (root / "stop").touch(exist_ok=True)
        return 0
    root = fresh_root(args.run_root)
    checks = preflight()
    write_json(root / "preflight.json", checks)
    if not checks["ready_for_local_start"]:
        raise RuntimeError(
            "Local configuration incomplete; see value-free preflight.json. Cloud path is P13."
        )
    require_ports(args.api_port, args.frontend_port)
    data = (args.data_root or root / "data").resolve()
    if data.exists() and not args.resume:
        raise ValueError(
            "Existing data requires explicit --resume; nothing was overwritten"
        )
    data.mkdir(parents=True, exist_ok=args.resume)
    mfi_enabled = os.environ.get("MFI_ENABLED", "true").strip().lower() or "true"
    mb_enabled = os.environ.get("MB_ENABLED", "true").strip().lower() or "true"
    so_enabled = os.environ.get("SO_ENABLED", "true").strip().lower() or "true"
    environment = {
        **os.environ,
        "PYTHONPATH": str(BACKEND),
        "PYTHONUTF8": "1",
        "MFI_ENABLED": mfi_enabled,
        "MB_ENABLED": mb_enabled,
        "SO_ENABLED": so_enabled,
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(data),
        "FRONTEND_ORIGIN": f"http://127.0.0.1:{args.frontend_port}",
    }
    processes = []
    stop = False

    def request_stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    try:
        processes.append(
            launch_python(
                [
                    "-m",
                    "uvicorn",
                    "main:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(args.api_port),
                ],
                BACKEND,
                environment,
                root / "api.log",
            )
        )
        ready = root / "worker-ready.json"
        processes.append(
            launch_python(
                ["-m", "app.worker", "--ready-file", str(ready)],
                BACKEND,
                environment,
                root / "worker.log",
            )
        )
        processes.append(
            launch(
                [
                    shutil.which("node"),
                    "node_modules/vite/bin/vite.js",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(args.frontend_port),
                    "--strictPort",
                ],
                FRONTEND,
                frontend_environment(environment, f"http://127.0.0.1:{args.api_port}"),
                root / "frontend.log",
            )
        )
        receipt = {
            "pids": [p.pid for p in processes],
            "data_root": str(data),
            "provider_mode": "real",
            "api": args.api_port,
            "frontend": args.frontend_port,
        }
        write_json(root / "processes.json", receipt)
        readiness_urls = [
            f"http://127.0.0.1:{args.api_port}/api/v1/health"
            if mfi_enabled == "true"
            else f"http://127.0.0.1:{args.api_port}/health"
        ]
        if mb_enabled == "true":
            readiness_urls.append(
                f"http://127.0.0.1:{args.api_port}/api/v1/market-bulletin/health"
            )
        if so_enabled == "true":
            readiness_urls.append(
                f"http://127.0.0.1:{args.api_port}/api/v1/seasonal-outlook/health"
            )
        readiness_urls.append(f"http://127.0.0.1:{args.frontend_port}")
        wait_ready(
            processes,
            readiness_urls,
            ready,
        )
        write_json(root / "ready.json", {**receipt, "status": "ready"})
        print(
            f"Ready: http://127.0.0.1:{args.frontend_port} ; owned services: {root}",
            flush=True,
        )
        while not stop and not (root / "stop").exists():
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("An owned service exited; inspect retained logs")
            time.sleep(0.5)
        return 0
    finally:
        write_json(root / "stopped.json", stop_owned(processes))


if __name__ == "__main__":
    raise SystemExit(main())
