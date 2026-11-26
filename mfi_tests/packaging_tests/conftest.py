"""All app imports must resolve to the explicit assembled tree."""

import json
import multiprocessing
import os
import sys
from pathlib import Path
from uuid import uuid4

import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path[:0] = [
    str(BACKEND / "core"),
    str(BACKEND / "prototype_tests"),
    str(BACKEND / "execution_tests"),
    str(Path(__file__).parent),
]
from execution_support import execution, keys  # noqa: E402


@pytest.fixture
def executed(tmp_path):
    previous_children = {p.pid for p in multiprocessing.active_children()}
    keys(tmp_path)
    value = execution(tmp_path, "mfi_p_" + uuid4().hex[:16], migrate=True)
    try:
        yield value
    finally:
        value.close()
        # A startup assertion can fail before historical HTTPWorkers reaches its
        # own try/finally. Reap only children created by this fixture's test.
        cleaned = []
        for process in multiprocessing.active_children():
            if process.pid in previous_children:
                continue
            process.terminate()
            process.join(8)
            if process.is_alive():
                process.kill()
                process.join(1)
            cleaned.append({"pid": process.pid, "exitcode": process.exitcode})
        if cleaned:
            (tmp_path / "orphan-cleanup.json").write_text(json.dumps(cleaned))


@pytest.fixture(autouse=True)
def origin():
    import app

    assert (
        Path(app.__file__).resolve().is_relative_to(Path(os.environ["MFI_PACKAGING_TREE"]) / "app")
    )
