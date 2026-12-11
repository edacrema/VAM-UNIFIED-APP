"""Local Developer API provider; never constructs a Vertex client."""

from pathlib import Path

from app.shared.infrastructure.developer.config import api_key
from app.shared.infrastructure.developer.response_schema import SCHEMA_PROJECTION_VERSION
from app.shared.infrastructure.gemini.model_profiles import profile
from app.shared.infrastructure.gemini.process import GeminiProcessProvider


class GeminiDeveloperProvider(GeminiProcessProvider):
    api_backend = "gemini_developer_api"
    api_version = "v1beta"
    schema_version = SCHEMA_PROJECTION_VERSION
    runner = Path(__file__).with_name("sdk_runner.py")
    resolve_profile = staticmethod(profile)

    def __init__(self, *, profiles, profile_defaults=None, env_prefix: str = "MFI"):
        super().__init__(
            profiles=profiles,
            profile_defaults=profile_defaults,
            env_prefix=env_prefix,
        )
        api_key()
        for name in self.profiles:
            self.profile(name)

    def child_configuration(self, mode):
        return {}, {"GEMINI_API_KEY": api_key()} if mode != "describe" else {}
