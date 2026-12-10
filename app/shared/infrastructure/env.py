"""Service-scoped and shared HITL environment lookup helpers.

Storage, schema, prefix, task queue, enablement, and access-policy settings are
strictly service-isolated (`service_env`) and never fall back across services.
Model, credential, and cloud-mode settings use `shared_env` (`{PREFIX}_*` ->
`HITL_*` -> `MFI_*`) so existing local `.env` and MFI setups remain compatible.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

_ENV_PREFIX_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,15}$")


def validate_env_prefix(prefix: str) -> str:
    cleaned = (prefix or "").strip()
    if not _ENV_PREFIX_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid HITL environment prefix: {prefix!r}")
    return cleaned


def service_env_key(prefix: str, key: str) -> str:
    return f"{validate_env_prefix(prefix)}_{key}"


def service_env(
    environment: Mapping[str, str],
    prefix: str,
    key: str,
    default: str = "",
) -> str:
    """Read strictly `{PREFIX}_{KEY}`; never falls back to another service prefix."""
    raw = environment.get(service_env_key(prefix, key))
    return raw if raw is not None else default


def shared_env_keys(prefix: str, key: str) -> tuple[str, ...]:
    validated = validate_env_prefix(prefix)
    ordered: list[str] = []
    for candidate in (f"{validated}_{key}", f"HITL_{key}", f"MFI_{key}"):
        if candidate not in ordered:
            ordered.append(candidate)
    return tuple(ordered)


def shared_env(
    environment: Mapping[str, str],
    prefix: str,
    key: str,
    default: str = "",
    *,
    explicit_empty_wins: bool = False,
) -> str:
    """Resolve `{PREFIX}_{KEY}` -> `HITL_{KEY}` -> `MFI_{KEY}`."""
    keys = shared_env_keys(prefix, key)
    if explicit_empty_wins and keys[0] in environment and environment[keys[0]] == "":
        return ""
    for env_name in keys:
        value = environment.get(env_name)
        if value is not None and value != "":
            return value
    return default


def shared_env_present(environment: Mapping[str, str], prefix: str, key: str) -> bool:
    return bool(shared_env(environment, prefix, key).strip())
