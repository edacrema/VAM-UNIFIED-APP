"""Offline Developer API checks. Presence never establishes authentication."""

import os
from importlib.metadata import distributions
from pathlib import Path

from app.shared.infrastructure.developer.config import api_key
from app.shared.infrastructure.gemini.model_profiles import profile
from app.shared.infrastructure.gemini.process import runtime_command


def inspect(*, profiles, profile_defaults=None, env_prefix: str = "MFI"):
    defaults_map = dict(profile_defaults or {})
    runtime = Path(os.environ.get("GEMINI_PYTHON", ""))
    try:
        runtime_command(str(runtime), Path(__file__), {})
        isolated = True
    except (OSError, ValueError, KeyError):
        isolated = False
    # Read package metadata only, without importing SDK or launching credentials.
    runtime_root = runtime.resolve().parent.parent
    sites = [runtime_root / "Lib/site-packages", *runtime_root.glob("lib/python*/site-packages")]
    versions = {d.metadata["Name"]: d.version for d in distributions(path=[str(p) for p in sites])}
    try:
        present = bool(api_key())
    except ValueError:
        present = False
    try:
        for logical, suffix in profiles.items():
            if logical in defaults_map:
                profile(suffix, defaults=defaults_map[logical], env_prefix=env_prefix)
            else:
                profile(suffix, env_prefix=env_prefix)
        valid = True
    except ValueError:
        valid = False
    return {
        "api_backend": "gemini_developer_api",
        "isolated_runtime_present": isolated,
        "sdk_version_supported": versions.get("google-genai") == "1.75.0",
        "api_key_present": present,
        "profiles_valid": valid,
        "authentication_verified": False,
        "model_access_verified": False,
        "network_calls": 0,
    }
