"""Gemini settings/credential discovery only inside the GCP package."""

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Profile:
    model: str
    location: str
    temperature: float
    reasoning_effort: str
    include_thoughts: bool | None = None
    media_resolution: str | None = None
    schema_projection: str = "vertex_subset_v3"


def _parse_optional_bool(raw: str | None, fallback: bool | None) -> bool | None:
    if raw is None or not raw.strip():
        return fallback
    cleaned = raw.strip().lower()
    if cleaned in {"1", "true", "yes"}:
        return True
    if cleaned in {"0", "false", "no"}:
        return False
    raise ValueError("Gemini boolean profile flags must be true or false")


def _first_present(keys: tuple[str, ...], fallback: str) -> str:
    for key in keys:
        if key in os.environ:
            return os.environ[key]
    return fallback


def profile(suffix: str, *, defaults: Any = None, env_prefix: str = "MFI") -> Profile:
    prefix = (env_prefix or "MFI").strip().upper()
    default_model = (
        getattr(defaults, "default_model", None) or "gemini-3.1-pro-preview"
    )
    default_temp = (
        str(defaults.default_temperature)
        if defaults is not None and getattr(defaults, "default_temperature", None) is not None
        else "1.0"
    )
    default_thinking = (
        getattr(defaults, "default_thinking_level", None) or "low"
    )
    resolved_model = _first_present(
        (
            f"GEMINI_{prefix}_{suffix}_MODEL",
            f"GEMINI_{suffix}_MODEL",
            f"{prefix}_{suffix}_MODEL",
            f"{prefix}_MODEL",
            "GEMINI_MODEL",
        ),
        default_model,
    )
    if not resolved_model or not resolved_model.strip() or any(ch.isspace() for ch in resolved_model):
        raise ValueError("Configure a valid GEMINI_MODEL or per-profile Gemini model ID")
    raw_temp = _first_present(
        (
            f"GEMINI_{prefix}_{suffix}_TEMPERATURE",
            f"GEMINI_{suffix}_TEMPERATURE",
            f"{prefix}_{suffix}_TEMPERATURE",
            f"{prefix}_TEMPERATURE",
        ),
        default_temp,
    )
    raw_thinking = _first_present(
        (
            f"GEMINI_{prefix}_{suffix}_THINKING_LEVEL",
            f"GEMINI_{suffix}_THINKING_LEVEL",
            f"{prefix}_{suffix}_REASONING_EFFORT",
            f"{prefix}_REASONING_EFFORT",
        ),
        default_thinking,
    )
    return Profile(
        model=resolved_model,
        location=os.environ.get("VERTEX_LOCATION", "global"),
        temperature=float(raw_temp),
        reasoning_effort=raw_thinking.lower(),
        include_thoughts=_parse_optional_bool(
            os.environ.get(f"GEMINI_{prefix}_{suffix}_INCLUDE_THOUGHTS")
            if f"GEMINI_{prefix}_{suffix}_INCLUDE_THOUGHTS" in os.environ
            else os.environ.get("GEMINI_" + suffix + "_INCLUDE_THOUGHTS"),
            getattr(defaults, "include_thoughts", None) if defaults is not None else None,
        ),
        media_resolution=(
            os.environ.get(f"GEMINI_{prefix}_{suffix}_MEDIA_RESOLUTION")
            or os.environ.get("GEMINI_" + suffix + "_MEDIA_RESOLUTION")
            or (getattr(defaults, "media_resolution", None) if defaults is not None else None)
        ),
        schema_projection=(
            getattr(defaults, "schema_projection", None) or "vertex_subset_v3"
        ),
    )


def project():
    configured = os.environ.get("VERTEX_PROJECT_ID") or os.environ.get("GOOGLE_CLOUD_PROJECT")
    if configured:
        return configured
    path = Path(
        os.environ.get(
            "GOOGLE_APPLICATION_CREDENTIALS",
            str(
                Path(os.environ.get("APPDATA", "")) / "gcloud/application_default_credentials.json"
            ),
        )
    )
    if path.exists():
        settings = json.loads(path.read_text(encoding="utf-8"))
        configured = settings.get("project_id") or settings.get("quota_project_id")
        if configured:
            return configured
    raise ValueError("Configure VERTEX_PROJECT_ID and application-default credentials")
