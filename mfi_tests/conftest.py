"""Ensure isolated MFI test suites resolve shared MFI test helpers without polluting root `tests/`."""

from __future__ import annotations

import sys
from pathlib import Path

MFI_TESTS_ROOT = Path(__file__).resolve().parent
for subdir in ("core", "execution_tests", "prototype_tests", "packaging_tests", "access_tests"):
    candidate = str(MFI_TESTS_ROOT / subdir)
    if candidate not in sys.path:
        sys.path.insert(0, candidate)
