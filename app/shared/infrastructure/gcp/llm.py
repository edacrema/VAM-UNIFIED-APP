"""Vertex model adapter retained independently of local Developer API routing."""

import os
from pathlib import Path

from app.shared.infrastructure.gcp.model_profiles import profile, project
from app.shared.infrastructure.gcp.response_schema import SCHEMA_PROJECTION_VERSION
from app.shared.infrastructure.gemini.process import GeminiProcessProvider


class GeminiProvider(GeminiProcessProvider):
    api_backend = "vertex_ai"
    api_version = "v1beta1"
    schema_version = SCHEMA_PROJECTION_VERSION
    runner = Path(__file__).with_name("sdk_runner.py")
    resolve_profile = staticmethod(profile)

    def child_configuration(self, mode):
        if mode == "describe":
            return {}, {}
        environment = {
            key: os.environ[key]
            for key in ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_QUOTA_PROJECT")
            if key in os.environ
        }
        return {
            "project": project(),
            "location": os.environ.get("VERTEX_LOCATION", "global"),
        }, environment
