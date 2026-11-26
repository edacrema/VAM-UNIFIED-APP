"""Shared, local-only process ownership and readiness helpers for runbooks."""

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT
FRONTEND = ROOT / "frontend"
sys.path.insert(0, str(ROOT / "mfi_tests/core"))
from subprocess_support import python_child


def write_json(path, value):
    path = Path(path)
    pending = path.with_suffix(".pending")
    with pending.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    # Windows readers/scanners can briefly deny replacement after a closed write.
    # Retry only receipt publication, for at most 375 ms; permanent failures surface.
    for attempt in range(5):
        try:
            pending.replace(path)
            return
        except PermissionError as error:
            if os.name != "nt" or error.winerror not in {5, 32} or attempt == 4:
                raise
            print(
                f"QA receipt replacement temporarily locked: {path.name}; retry {attempt + 1}/4",
                file=sys.stderr,
                flush=True,
            )
            time.sleep(0.025 * 2**attempt)


def fresh_root(path):
    path = Path(path).resolve()
    if not path.is_relative_to(ROOT / "qa"):
        raise ValueError(
            "Run evidence must be inside the ignored repository qa directory"
        )
    path.mkdir(parents=True, exist_ok=False)
    return path


def require_ports(*ports):
    if len(set(ports)) != len(ports):
        raise ValueError("API and frontend require different ports")
    for port in ports:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", port))


def launch_python(arguments, cwd, environment, log):
    arguments, environment = python_child(arguments, environment)
    return launch(arguments, cwd, environment, log)


def frontend_environment(environment, api_url):
    """Pass only OS/runtime essentials to Node, never backend secrets or VITE overrides."""
    allowed = {
        "PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "COMSPEC", "TEMP", "TMP", "TMPDIR",
        "USERPROFILE", "HOME", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA",
        "PROGRAMDATA", "PROGRAMFILES", "PROGRAMFILES(X86)", "OS", "SYSTEMDRIVE",
        "NUMBER_OF_PROCESSORS", "PROCESSOR_ARCHITECTURE", "LANG", "LC_ALL", "CI", "NO_COLOR",
    }
    return {**{k: v for k, v in environment.items() if k.upper() in allowed},
            "VITE_API_BASE_URL": api_url}


def launch(arguments, cwd, environment, log):
    with Path(log).open("w", encoding="utf-8") as stream:
        return subprocess.Popen(
            arguments,
            cwd=cwd,
            env=environment,
            stdout=stream,
            stderr=stream,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )


def wait_ready(processes, urls, worker_receipt, *, timeout=120):
    """HTTP success and a fresh worker bootstrap receipt, never a fixed startup sleep."""
    opener = build_opener(ProxyHandler({}))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if any(process.poll() is not None for process in processes):
            raise RuntimeError(
                "An owned service exited before readiness; inspect its log"
            )
        try:
            if worker_receipt.is_file():
                receipt = json.loads(worker_receipt.read_text(encoding="utf-8"))
                if receipt["pid"] != processes[1].pid:
                    raise RuntimeError(
                        "Worker readiness PID is not the owned native interpreter"
                    )
                for url in urls:
                    with opener.open(url, timeout=1) as response:
                        if response.status != 200:
                            raise URLError("not ready")
                return
        except (OSError, ValueError, URLError):
            pass
        time.sleep(0.2)
    raise TimeoutError("Services did not become ready; retained logs describe startup")


def stop_owned(processes):
    receipts = []
    for process in processes:
        if process.poll() is None:
            if os.name == "nt":
                # Popen still owns this live PID. Stop its owned render/SDK descendants too.
                subprocess.run(
                    ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                    capture_output=True,
                    check=False,
                )
            else:
                process.terminate()
            try:
                process.wait(15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(15)
        receipts.append({"pid": process.pid, "exit_code": process.returncode})
    return receipts
