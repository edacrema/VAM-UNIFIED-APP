"""Offline model preflight composition; no storage or provider calls."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping, Sequence
from typing import Any

from app.environment import load_environment
from app.hitl_runtime import get_hitl_spec, registered_hitl_specs
from app.shared.infrastructure.env import shared_env
from app.shared.infrastructure.factory import REGISTERED_PROVIDERS, inspect_model_configuration


def _inspect_spec(
    spec: Any,
    environment: Mapping[str, str],
    *,
    provider: str | None,
    backend: str,
) -> dict[str, Any]:
    selected = (
        provider
        or shared_env(
            environment, spec.env_prefix, "MODEL_PROVIDER", "", explicit_empty_wins=True
        ).strip()
        or backend
    )
    kwargs: dict[str, Any] = {
        "profiles": spec.model_profiles,
        "provider": selected,
        "environment": environment,
        "env_prefix": spec.env_prefix,
    }
    if getattr(spec, "model_profile_defaults", None):
        kwargs["profile_defaults"] = spec.model_profile_defaults
    return inspect_model_configuration(**kwargs)


def run_preflight(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    specs = registered_hitl_specs()
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--service",
        choices=(*sorted(specs), "all"),
        default="mfi",
        help="Registered HITL service id to inspect (or 'all'); defaults to mfi",
    )
    parser.add_argument(
        "--provider",
        choices=sorted(REGISTERED_PROVIDERS),
        default=None,
        help="Explicit provider to inspect; defaults to <PREFIX>_MODEL_PROVIDER or --backend",
    )
    parser.add_argument(
        "--backend",
        choices=("developer", "vertex"),
        default="developer",
        help="Legacy alias when --provider and <PREFIX>_MODEL_PROVIDER are both unset",
    )
    args = parser.parse_args(argv)
    if env is None:
        load_environment()
        active_env: Mapping[str, str] = os.environ
    else:
        active_env = env
    if args.service == "all":
        reports = {
            sid: _inspect_spec(spec, active_env, provider=args.provider, backend=args.backend)
            for sid, spec in specs.items()
        }
        return {
            "services": reports,
            "ready": all(bool(item.get("ready")) for item in reports.values()),
            "network_calls": sum(int(item.get("network_calls", 0)) for item in reports.values()),
        }
    spec = get_hitl_spec(args.service)
    return _inspect_spec(spec, active_env, provider=args.provider, backend=args.backend)


def main(argv: Sequence[str] | None = None) -> None:
    print(json.dumps(run_preflight(argv)))


if __name__ == "__main__":
    main()
