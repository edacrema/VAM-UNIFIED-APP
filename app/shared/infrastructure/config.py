"""Read runtime mode once at composition. Never discover provider credentials here."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from app.shared.infrastructure.env import shared_env


@dataclass(frozen=True)
class Settings:
    mode: Literal["local", "gcp", "cloud"]
    frontend_origin: str
    local_data_dir: Path

    @classmethod
    def from_environment(
        cls,
        environment: Mapping[str, str] | None = None,
        *,
        env_prefix: str = "MFI",
    ) -> "Settings":
        values = os.environ if environment is None else environment
        value = values.get("LOCAL_MODE")
        if value not in {"true", "false"}:
            raise ValueError(
                "LOCAL_MODE must be explicitly set to 'true' or 'false'; no fallback is allowed"
            )
        origin = values.get("FRONTEND_ORIGIN", "http://127.0.0.1:5173")
        parsed = urlparse(origin)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.netloc
            or parsed.path
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("FRONTEND_ORIGIN must be one explicit HTTP(S) origin without a path")
        cloud_mode = shared_env(values, env_prefix, "CLOUD_RUNTIME", "gcp").strip().lower()
        if cloud_mode not in {"gcp", "cloud"}:
            raise ValueError(f"{env_prefix}_CLOUD_RUNTIME must be 'gcp' or 'cloud'")
        return cls(
            "local" if value == "true" else cloud_mode,
            origin,
            Path(values.get("LOCAL_DATA_DIR", ".local")),
        )
