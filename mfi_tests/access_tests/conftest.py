"""Reuse synthetic domain fixtures without adding OIDC dependencies to core tests."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "core"))
