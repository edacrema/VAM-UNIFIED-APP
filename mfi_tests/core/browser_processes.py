"""Owned controlled browser services. Stop by creating ROOT/stop; never kill unrelated services."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from round03_support import scenario
from subprocess_support import python_child

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from local_runtime import require_ports, stop_owned, wait_ready, write_json  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("root")
parser.add_argument("--api-port", type=int, default=8015)
parser.add_argument("--frontend-port", type=int, default=5175)
args = parser.parse_args()
require_ports(args.api_port, args.frontend_port)
root = Path(args.root).resolve()
root.mkdir(parents=True, exist_ok=False)
data = root / "data"
data.mkdir()
scenario(data, model=["valid"], draft=["valid"])
(root / "synthetic.csv").write_bytes(
    build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=2))
)
origin = f"http://127.0.0.1:{args.frontend_port}"
environment = {
    **os.environ,
    "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]),
    "PYTHONUTF8": "1",
    "MFI_QA_ORIGIN": origin,
}
processes = []
restart_number = 0
try:
    for kind in ("api", "worker"):
        command, env = python_child(
            [
                "mfi_tests/core/qa_server.py",
                kind,
                str(data),
                "--port",
                str(args.api_port),
                *(["--ready-file", str(root / "worker-ready.json")] if kind == "worker" else []),
            ],
            environment,
        )
        with (root / f"{kind}.log").open("w") as log:
            processes.append(
                subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=log)
            )
    with (root / "frontend.log").open("w") as log:
        processes.append(
            subprocess.Popen(
                [
                    shutil.which("node"),
                    "node_modules/vite/bin/vite.js",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(args.frontend_port),
                    "--strictPort",
                ],
                cwd=ROOT / "frontend",
                env={**os.environ, "VITE_API_BASE_URL": f"http://127.0.0.1:{args.api_port}"},
                stdout=log,
                stderr=log,
            )
        )
    (root / "processes.json").write_text(
        json.dumps(
            {
                "pids": [p.pid for p in processes],
                "api": args.api_port,
                "frontend": args.frontend_port,
            }
        )
    )
    wait_ready(
        processes,
        [f"http://127.0.0.1:{args.api_port}/api/v1/health", origin],
        root / "worker-ready.json",
    )
    write_json(
        root / "ready.json",
        {"status": "ready", "pids": [p.pid for p in processes], "providers": "controlled"},
    )
    print(f"Owned services launched: {root}", flush=True)
    while not (root / "stop").exists():
        if (root / "restart").exists():
            restart_number += 1
            receipt = []
            restart_ready = root / f"worker-ready-{restart_number}.json"
            for index, kind in enumerate(("api", "worker")):
                previous = processes[index]
                previous.terminate()
                previous.wait(15)
                command, env = python_child(
                    [
                        "mfi_tests/core/qa_server.py",
                        kind,
                        str(data),
                        "--port",
                        str(args.api_port),
                        *(["--ready-file", str(restart_ready)] if kind == "worker" else []),
                    ],
                    environment,
                )
                with (root / f"{kind}-restart-{restart_number}.log").open("w") as log:
                    processes[index] = subprocess.Popen(
                        command, cwd=ROOT, env=env, stdout=log, stderr=log
                    )
                receipt.append(
                    {
                        "kind": kind,
                        "old_pid": previous.pid,
                        "old_exit": previous.poll(),
                        "new_pid": processes[index].pid,
                    }
                )
            wait_ready(
                processes,
                [f"http://127.0.0.1:{args.api_port}/api/v1/health", origin],
                restart_ready,
            )
            write_json(root / f"restart-{restart_number}.json", receipt)
            write_json(root / "restart-complete.json", receipt)
            (root / "restart").unlink()
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("Owned service exited; inspect retained logs")
        time.sleep(0.5)
finally:
    stop_owned(processes)
    (root / "stopped.json").write_text(
        json.dumps(
            {"pids": [p.pid for p in processes], "exit_codes": [p.poll() for p in processes]}
        )
    )
