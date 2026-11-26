"""Launch the actual interpreter so Windows fault kills reach the worker."""

import json
import os
import sys
from pathlib import Path
from uuid import uuid4


def fault_marker(root, environment):
    marker = Path(root).resolve() / ("boundary-" + uuid4().hex + ".txt")
    environment = {**environment, "MFI_QA_BOUNDARY_FILE": str(marker)}
    return marker, environment


def publish_boundary(root, name):
    root = Path(root).resolve()
    marker = Path(os.environ.get("MFI_QA_BOUNDARY_FILE", str(root / "boundary.txt"))).resolve()
    if not marker.is_relative_to(root):
        raise ValueError("Fault marker must stay in the test data directory")
    pending = marker.with_suffix(".pending")
    with pending.open("w") as stream:
        stream.write(name)
        stream.flush()
        os.fsync(stream.fileno())
    pending.replace(marker)
    receipt = marker.with_suffix(".json")
    staged = receipt.with_suffix(".pending-json")
    with staged.open("w", encoding="utf-8") as stream:
        json.dump({"boundary": name, "pid": os.getpid()}, stream)
        stream.flush()
        os.fsync(stream.fileno())
    staged.replace(receipt)


def python_child(arguments, environment):
    executable = Path(sys.executable).resolve()
    environment = dict(environment)
    runtime = executable.parent.parent
    configuration = runtime / "pyvenv.cfg"
    if os.name == "nt" and configuration.is_file():
        values = dict(
            line.split(" = ", 1) for line in configuration.read_text().splitlines() if " = " in line
        )
        executable = Path(values["home"]) / "python.exe"
        environment["PYTHONPATH"] = os.pathsep.join(
            value
            for value in (str(runtime / "Lib/site-packages"), environment.get("PYTHONPATH", ""))
            if value
        )
        return [str(executable), "-S", *arguments], environment
    repo_venv = Path(__file__).resolve().parents[2] / ".venv"
    if (
        os.name == "nt"
        and (repo_venv / "pyvenv.cfg").is_file()
        and (repo_venv / "Lib/site-packages").is_dir()
    ):
        site_pkg = str(repo_venv / "Lib/site-packages")
        existing = [
            part
            for part in environment.get("PYTHONPATH", "").split(os.pathsep)
            if part and part != site_pkg
        ]
        environment["PYTHONPATH"] = os.pathsep.join([site_pkg, *existing])
        return [str(executable), *arguments], environment
    return [str(executable), *arguments], environment
