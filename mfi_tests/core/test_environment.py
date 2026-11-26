import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from subprocess_support import python_child

from app import bootstrap as startup
from app import environment
from app.shared.infrastructure.config import Settings

BACKEND = Path(__file__).resolve().parents[2]
CONFIG_KEYS = (
    "LOCAL_MODE",
    "LOCAL_DATA_DIR",
    "FRONTEND_ORIGIN",
    "SEERIST_API_KEY",
    "RELIEFWEB_APPNAME",
    "MFI_MODEL_PROVIDER",
    "PYTHON_DOTENV_DISABLED",
)
CHILD = """
import json, sys
from pathlib import Path
from app import environment
mode, root = sys.argv[1:]
environment.BACKEND_DIRECTORY = Path(root)
def check(settings, dependencies):
    print(json.dumps({
        'mode': settings.mode,
        'data_dir': str(settings.local_data_dir),
        'source_key': dependencies.sources['seerist'].credential,
        'appname': dependencies.sources['reliefweb'].credential,
        'model_configured': dependencies.model is not None,
    }))
if mode == 'api':
    from app.api import create_app
    app = create_app()
    check(app.state.settings, app.state.mfi_http.state.mfi.dependencies)
else:
    from app import worker
    original = worker.bootstrap
    def capture():
        application = original()
        check(application.settings, application.dependencies)
        return application
    worker.bootstrap = capture
    sys.argv = ['worker', '--once']
    worker.main()
"""


@pytest.mark.parametrize("mode", ["api", "worker"])
@pytest.mark.parametrize("override", [False, True])
def test_actual_startup_uses_one_file_and_process_overrides(tmp_path, mode, override):
    backend = tmp_path / "backend"
    backend.mkdir()
    (backend / ".env").write_text(
        "LOCAL_MODE=true\nLOCAL_DATA_DIR=shared-data\n"
        "SEERIST_API_KEY='qa-${literal} # key'\n"
        "RELIEFWEB_APPNAME=qa-approved-name\n",
        encoding="utf-8-sig",
    )
    cwd = tmp_path / (mode + "-cwd")
    cwd.mkdir()
    (cwd / ".env").write_text("LOCAL_MODE=false\nSEERIST_API_KEY=wrong-file\n")
    variables = {k: v for k, v in os.environ.items() if k not in CONFIG_KEYS}
    variables["PYTHONPATH"] = str(BACKEND)
    if override:
        variables["SEERIST_API_KEY"] = "qa-process-override"
    arguments, variables = python_child(["-c", CHILD, mode, str(backend)], variables)
    result = subprocess.run(
        arguments,
        cwd=cwd,
        env=variables,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    state = json.loads(result.stdout)
    assert state == {
        "mode": "local",
        "data_dir": str(backend / "shared-data"),
        "source_key": "qa-process-override" if override else "qa-${literal} # key",
        "appname": "qa-approved-name",
        "model_configured": False,
    }
    assert (backend / "shared-data/domain.sqlite").is_file()
    assert not (cwd / "shared-data").exists()


def test_explicit_settings_bypass_private_file(monkeypatch, tmp_path):
    def forbidden():
        pytest.fail("Explicit settings must not read the private configuration file")

    monkeypatch.setattr(startup, "load_environment", forbidden)
    settings = Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(tmp_path)})
    assert startup.bootstrap(settings).settings is settings


def test_missing_file_does_not_default_mode(monkeypatch, tmp_path):
    monkeypatch.setattr(environment, "BACKEND_DIRECTORY", tmp_path)
    monkeypatch.delenv("LOCAL_MODE", raising=False)
    with pytest.raises(ValueError, match="LOCAL_MODE"):
        startup.bootstrap()


def test_invalid_process_mode_is_not_replaced(monkeypatch, tmp_path):
    monkeypatch.setattr(environment, "BACKEND_DIRECTORY", tmp_path)
    (tmp_path / ".env").write_text("LOCAL_MODE=true\n")
    monkeypatch.setenv("LOCAL_MODE", "")
    with pytest.raises(ValueError, match="LOCAL_MODE"):
        startup.bootstrap()


def test_native_worker_readiness_after_local_composition(tmp_path):
    from subprocess_support import python_child

    receipt = tmp_path / "worker-ready.json"
    env = {
        **os.environ,
        "PYTHONPATH": str(BACKEND),
        "PYTHON_DOTENV_DISABLED": "1",
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(tmp_path / "store"),
        "MFI_MODEL_PROVIDER": "",
        "SEERIST_API_KEY": "",
        "RELIEFWEB_APPNAME": "",
    }
    arguments, env = python_child(["-m", "app.worker", "--once", "--ready-file", str(receipt)], env)
    process = subprocess.Popen(
        arguments, cwd=BACKEND, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    try:
        _, errors = process.communicate(timeout=30)
        assert process.returncode == 0, errors.decode()
        assert json.loads(receipt.read_text()) == {"pid": process.pid, "status": "ready"}
        assert (tmp_path / "store/domain.sqlite").is_file()
        assert (tmp_path / "store/checkpoints").is_dir()
        assert (tmp_path / "store/artifacts").is_dir()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(10)
