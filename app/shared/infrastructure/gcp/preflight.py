"""Presence/configuration checks only. No network, credentials or project values printed."""

import os
from pathlib import Path

from app.shared.infrastructure.gcp.model_profiles import profile, project


def inspect(*, profiles, profile_defaults=None, env_prefix: str = "MFI"):
    defaults_map = dict(profile_defaults or {})
    runtime = Path(os.environ.get("GEMINI_PYTHON", ""))
    credential = Path(
        os.environ.get(
            "GOOGLE_APPLICATION_CREDENTIALS",
            str(
                Path(os.environ.get("APPDATA", "")) / "gcloud/application_default_credentials.json"
            ),
        )
    )
    try:
        project_present = bool(project())
    except (ValueError, OSError):
        project_present = False
    try:
        valid_profiles = all(
            item.model
            and item.location
            and 0 <= item.temperature <= 2
            and item.reasoning_effort in {"low", "medium", "high"}
            for item in (
                profile(suffix, defaults=defaults_map.get(logical), env_prefix=env_prefix)
                if logical in defaults_map
                else profile(suffix, env_prefix=env_prefix)
                for logical, suffix in profiles.items()
            )
        )
    except ValueError:
        valid_profiles = False
    return {
        "isolated_runtime_present": runtime.is_file(),
        "credential_file_present": credential.is_file(),
        "project_configured": project_present,
        "profiles_valid": bool(valid_profiles),
        "authentication_verified": False,
        "network_calls": 0,
    }
