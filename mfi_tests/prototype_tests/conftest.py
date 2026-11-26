"""Dedicated real-engine tests fail for a missing prerequisite, never all-skip."""

import sys
from pathlib import Path
from uuid import uuid4

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "core"))

from cloud_support import persistence


@pytest.fixture
def stores(tmp_path):
    value = persistence(tmp_path, "mfi_t_" + uuid4().hex[:16], migrate=True)
    try:
        yield value
    finally:
        value.close()
