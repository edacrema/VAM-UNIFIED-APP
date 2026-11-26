"""Real PostgreSQL mandatory, signed synthetic OIDC, durable controlled queue."""

import sys
from pathlib import Path
from uuid import uuid4

import pytest

sys.path[:0] = [
    str(Path(__file__).resolve().parents[1] / "core"),
    str(Path(__file__).resolve().parents[1] / "prototype_tests"),
]

from execution_support import execution, keys  # noqa: E402


@pytest.fixture
def executed(tmp_path):
    keys(tmp_path)
    value = execution(tmp_path, "mfi_e_" + uuid4().hex[:16], migrate=True)
    try:
        yield value
    finally:
        value.close()
