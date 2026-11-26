"""Actual production entry points with synthetic keys and empty isolated stores."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
from subprocess_support import python_child

from scripts.local_runtime import frontend_environment

BACKEND = Path(__file__).resolve().parents[2]
CHILD = """
import json,sys
from pathlib import Path
from app import environment
environment.BACKEND_DIRECTORY = Path(sys.argv[2])
expected_key = 'synthetic-process-key' if sys.argv[3] == 'yes' else 'synthetic-${literal}'
def inspect(dependencies):
    model = dependencies.model
    payload, env = model.child_configuration('generate')
    assert env['GEMINI_API_KEY'] == expected_key
    print(json.dumps({'backend':model.api_backend,'location':model.profile('mfi_draft').location}))
if sys.argv[1] == 'api':
    from app.api import create_app
    inspect(create_app().state.mfi_http.state.mfi.dependencies)
else:
    from app import worker
    original = worker.bootstrap
    def capture():
        application=original()
        inspect(application.dependencies)
        return application
    worker.bootstrap=capture
    sys.argv=['worker','--once']
    worker.main()
"""


@pytest.mark.parametrize("entry", ["api", "worker"])
@pytest.mark.parametrize("override", [False, True])
def test_same_private_file_and_process_override_without_gcp(tmp_path, entry, override):
    config = tmp_path / "backend"
    config.mkdir()
    (config / ".env").write_text(
        "LOCAL_MODE=true\nLOCAL_DATA_DIR=data\nMFI_MODEL_PROVIDER=gemini\nGEMINI_API_KEY='synthetic-${literal}'\n"
    )
    environment = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(
            ("GEMINI_", "GOOGLE_", "VERTEX_", "GCLOUD_", "MFI_", "LOCAL_", "PYTHON_DOTENV")
        )
    }
    environment.update(
        PYTHONPATH=str(BACKEND),
        APPDATA=str(tmp_path / "no-adc"),
        GOOGLE_GENAI_USE_VERTEXAI="true",
        GOOGLE_API_KEY="ignored",
    )
    if override:
        environment["GEMINI_API_KEY"] = "synthetic-process-key"
    arguments, environment = python_child(
        ["-c", CHILD, entry, str(config), "yes" if override else "no"],
        environment,
    )
    result = subprocess.run(
        arguments,
        env=environment,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert json.loads(result.stdout) == {"backend": "gemini_developer_api", "location": None}
    assert (config / "data/domain.sqlite").is_file()


def test_frontend_gets_only_os_variables_and_explicit_backend_url():
    environment = {
        "PATH": "runtime-path",
        "SystemRoot": "system",
        "TEMP": "temp",
        "GEMINI_API_KEY": "secret",
        "GOOGLE_API_KEY": "secret",
        "VITE_GEMINI_API_KEY": "secret",
        "SEERIST_API_KEY": "source-secret",
        "NODE_OPTIONS": "untrusted",
        "PYTHONPATH": "backend",
    }
    result = frontend_environment(environment, "http://127.0.0.1:8027")
    assert result == {
        "PATH": "runtime-path",
        "SystemRoot": "system",
        "TEMP": "temp",
        "VITE_API_BASE_URL": "http://127.0.0.1:8027",
    }
    assert "secret" not in json.dumps(result)


def test_production_launcher_readiness_and_owned_stop_without_adc(tmp_path):
    import socket

    from scripts.local_runtime import launch, stop_owned

    root = BACKEND
    runtime = root / "qa/p07/gemini-runtime/Scripts/python.exe"
    if not runtime.is_file() or not (root / "frontend/node_modules/vite/bin/vite.js").is_file():
        pytest.skip("Optional SDK/frontend dependencies unavailable")
    # The production launcher requires an ignored QA root, never a real data store.
    if not tmp_path.resolve().is_relative_to(root / "qa"):
        pytest.skip("Use the documented QA --basetemp for the owned launcher test")
    sockets = [socket.socket(), socket.socket()]
    try:
        for value in sockets:
            value.bind(("127.0.0.1", 0))
        ports = [value.getsockname()[1] for value in sockets]
    finally:
        for value in sockets:
            value.close()
    environment = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(
            ("GEMINI_", "GOOGLE_", "VERTEX_", "GCLOUD_", "MFI_", "LOCAL_", "SEERIST_", "RELIEFWEB_")
        )
    }
    environment.update(
        PYTHON_DOTENV_DISABLED="1",
        LOCAL_MODE="true",
        MFI_MODEL_PROVIDER="gemini",
        GEMINI_API_KEY="synthetic-never-transmitted",
        GEMINI_PYTHON=str(runtime),
        SEERIST_API_KEY="synthetic",
        RELIEFWEB_APPNAME="synthetic",
        APPDATA=str(tmp_path / "no-gcloud"),
    )
    run = tmp_path / "owned-launch"
    # Match the documented CLI invocation. The launcher itself owns the native
    # API/worker conversion; converting its supervisor first loses venv identity.
    process = launch(
        [
            sys.executable,
            str(root / "scripts/local_mvp.py"),
            "start",
            "--run-root",
            str(run),
            "--api-port",
            str(ports[0]),
            "--frontend-port",
            str(ports[1]),
        ],
        root,
        environment,
        tmp_path / "launcher.log",
    )
    try:
        deadline = time.monotonic() + 60
        while not (run / "ready.json").is_file():
            assert process.poll() is None, (tmp_path / "launcher.log").read_text(encoding="utf-8")
            assert time.monotonic() < deadline, "Owned launcher readiness deadline"
            time.sleep(0.2)
        check = json.loads((run / "preflight.json").read_text(encoding="utf-8"))
        assert (
            check["ready_for_local_start"]
            and check["provider"]["api_backend"] == "gemini_developer_api"
        )
        assert (
            check["provider"]["network_calls"] == 0
            and not check["provider"]["authentication_verified"]
        )
        import sqlite3

        with sqlite3.connect((run / "data/domain.sqlite").as_uri() + "?mode=ro", uri=True) as db:
            assert (
                db.execute("SELECT count(*) FROM records WHERE collection='operations'").fetchone()[
                    0
                ]
                == 0
            )
        (run / "stop").touch()
        assert process.wait(30) == 0
        assert len(json.loads((run / "stopped.json").read_text())) == 3
        for path in run.glob("*.log"):
            assert "synthetic-never-transmitted" not in path.read_text(encoding="utf-8")
    finally:
        if process.poll() is None:
            (run / "stop").touch()
            try:
                process.wait(30)
            except subprocess.TimeoutExpired:
                stop_owned([process])
