"""Gemini settings/credential discovery only inside the GCP package."""

import json
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Profile:
    model: str
    location: str
    temperature: float
    reasoning_effort: str


def profile(suffix):
    return Profile(
        os.environ.get(
            "GEMINI_" + suffix + "_MODEL", os.environ.get("GEMINI_MODEL", "gemini-3.1-pro-preview")
        ),
        os.environ.get("VERTEX_LOCATION", "global"),
        float(os.environ.get("GEMINI_" + suffix + "_TEMPERATURE", "1.0")),
        os.environ.get("GEMINI_" + suffix + "_THINKING_LEVEL", "low").lower(),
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
