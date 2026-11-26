"""Offline model preflight composition; no storage or provider calls."""

import argparse
import json
import os

from app.environment import load_environment
from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
from app.shared.infrastructure.factory import REGISTERED_PROVIDERS, inspect_model_configuration


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--provider",
        choices=sorted(REGISTERED_PROVIDERS),
        default=None,
        help="Explicit provider to inspect; defaults to MFI_MODEL_PROVIDER or --backend",
    )
    parser.add_argument(
        "--backend",
        choices=("developer", "vertex"),
        default="developer",
        help="Legacy alias when --provider and MFI_MODEL_PROVIDER are both unset",
    )
    args = parser.parse_args()
    load_environment()
    selected = args.provider or os.environ.get("MFI_MODEL_PROVIDER", "").strip() or args.backend
    print(json.dumps(inspect_model_configuration(profiles=MODEL_PROFILES, provider=selected)))


if __name__ == "__main__":
    main()
