"""Linux PID 1 supervisor: signal the whole role group, kill by nine seconds, reap."""

import argparse
import json
import os
import signal
import subprocess
import sys
import time

GRACE_SECONDS = 9.0


def supervise(command):
    if os.name != "posix":
        raise RuntimeError("The container supervisor requires Linux")
    child = subprocess.Popen(command, start_new_session=True)
    deadline = None

    def signal_group(number, _frame=None):
        nonlocal deadline
        if deadline is None:
            deadline = time.monotonic() + GRACE_SECONDS
            print(json.dumps({"event": "shutdown", "pid": child.pid, "signal": number}), flush=True)
        try:
            os.killpg(child.pid, number)
        except ProcessLookupError:
            pass

    signal.signal(signal.SIGTERM, signal_group)
    signal.signal(signal.SIGINT, signal_group)
    try:
        while child.poll() is None:
            if deadline is not None and time.monotonic() >= deadline:
                signal_group(signal.SIGKILL)
            time.sleep(0.02)
        return child.returncode
    finally:
        # Also terminate SDK/chart descendants if the server exited first.
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait()
        # As PID 1 we adopt orphaned descendants and must reap them.
        until = time.monotonic() + 0.5
        while time.monotonic() < until:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
                if pid == 0:
                    time.sleep(0.01)
            except ChildProcessError:
                break


def build_entrypoint_command(role: str, service: str | None = None) -> list[str]:
    command = [sys.executable, "-m", "app.mfi_entrypoint", role]
    if service is not None:
        command.extend(["--service", service])
    return command


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "role", choices=["api", "vam-api", "worker", "reconciler", "migrate", "preflight"]
    )
    parser.add_argument(
        "--service",
        default=None,
        help="Optional HITL service id forwarded to app.mfi_entrypoint",
    )
    args = parser.parse_args(argv)
    return supervise(build_entrypoint_command(args.role, args.service))


if __name__ == "__main__":
    raise SystemExit(main())
