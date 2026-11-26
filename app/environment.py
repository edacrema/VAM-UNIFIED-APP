"""Load one backend-local configuration file at production startup."""

from pathlib import Path

from dotenv import load_dotenv

BACKEND_DIRECTORY = Path(__file__).resolve().parents[1]


def load_environment() -> Path:
    # Use this exact file, never search the cwd, ancestors or reference checkout.
    # Keep process overrides and credential characters such as ${...} literal.
    load_dotenv(
        BACKEND_DIRECTORY / ".env",
        override=False,
        interpolate=False,
        encoding="utf-8-sig",
    )
    return BACKEND_DIRECTORY
