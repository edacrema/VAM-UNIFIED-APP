"""Service-independent Gemini settings, without SDK or credentials."""

import os
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class Profile:
    model: str
    temperature: float
    reasoning_effort: str
    location: str | None = None


def profile(suffix):
    result = Profile(
        os.environ.get(
            "GEMINI_" + suffix + "_MODEL", os.environ.get("GEMINI_MODEL", "gemini-3.1-pro-preview")
        ),
        float(os.environ.get("GEMINI_" + suffix + "_TEMPERATURE", "1.0")),
        os.environ.get("GEMINI_" + suffix + "_THINKING_LEVEL", "low").lower(),
    )
    # Syntax only: account availability requires an explicit live call.
    if not re.fullmatch(r"(?:models/)?gemini-[a-zA-Z0-9._-]+", result.model):
        raise ValueError("Configure a valid GEMINI_MODEL or per-profile Gemini model ID")
    if not 0 <= result.temperature <= 2 or result.reasoning_effort not in {"low", "medium", "high"}:
        raise ValueError("Gemini profiles require temperature 0..2 and thinking low/medium/high")
    return result
