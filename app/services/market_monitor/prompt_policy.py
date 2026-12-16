"""Multilingual HITL Market Bulletin prompt families (`mb-prompt-v1`, `mb-prompt-v2`) and SHA-256 parity manifest validator."""

from __future__ import annotations

import hashlib
import json
import os
import string
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

from app.services.market_monitor.schemas import ReportLanguage, UnitKind
from app.services.market_monitor.i18n import (
    SUPPORTED_REPORT_LANGUAGES,
    normalize_language,
    prompt_base_context,
)
from app.shared.persistence.ports import StorageConflict

PROMPT_FAMILY_V1 = "mb-prompt-v1"
PROMPT_FAMILY_V2 = "mb-prompt-v2"
PROMPT_FAMILY = PROMPT_FAMILY_V1
DEFAULT_PROMPT_FAMILY = PROMPT_FAMILY_V1
SUPPORTED_PROMPT_FAMILIES: tuple[str, ...] = (PROMPT_FAMILY_V1, PROMPT_FAMILY_V2)
LEGACY_PROMPT_FAMILY_ALIASES: dict[str, str] = {"mb-prompts-v1": PROMPT_FAMILY_V1}
PROMPT_FAMILY_ENV_VAR = "MB_PROMPT_FAMILY"

ASSEMBLY_VERSION = "assembly-v1"
REWRITE_VERSION = "rewrite-v1"
REPAIR_VERSION = "structural-repair-v1"

PROMPT_ROOT = Path(__file__).with_name("prompt_templates")
MANIFEST_PATH = PROMPT_ROOT / "manifest.json"
PROMPT_ROOT_V2 = PROMPT_ROOT / "v2"
MANIFEST_PATH_V2 = PROMPT_ROOT_V2 / "manifest.json"

FAMILY_PATHS: dict[str, tuple[Path, Path]] = {
    PROMPT_FAMILY_V1: (PROMPT_ROOT, MANIFEST_PATH),
    PROMPT_FAMILY_V2: (PROMPT_ROOT_V2, MANIFEST_PATH_V2),
}

POLICY_TEMPLATE_IDS: tuple[str, ...] = (
    "system_policy",
    "integrated_context_policy",
    "rewrite_policy",
    "repair_policy",
)
UNIT_TEMPLATE_IDS: tuple[UnitKind, ...] = (
    "commodity_analysis",
    "regional_highlights",
    "exchange_rate",
    "fuel_energy",
    "livestock_animal_products",
    "labour_market",
    "market_overview",
    "highlights",
)
ALL_TEMPLATE_IDS: tuple[str, ...] = (*POLICY_TEMPLATE_IDS, *UNIT_TEMPLATE_IDS)


class HitlPromptRegistryError(RuntimeError):
    """Raised when localized HITL prompt templates or `manifest.json` fail parity validation."""


def normalize_prompt_family(family: str | None) -> str:
    """Resolve supported prompt family names, mapping legacy `mb-prompts-v1` to `mb-prompt-v1`."""
    raw = str(family or "").strip()
    if not raw:
        return DEFAULT_PROMPT_FAMILY
    normalized = LEGACY_PROMPT_FAMILY_ALIASES.get(raw, raw)
    if normalized not in SUPPORTED_PROMPT_FAMILIES:
        raise StorageConflict("unsupported_prompt_family")
    return normalized


def default_prompt_family(environ: Mapping[str, str] | None = None) -> str:
    """Return the configured creation-time prompt family (defaults to `mb-prompt-v1`)."""
    source = os.environ if environ is None else environ
    configured = str(source.get(PROMPT_FAMILY_ENV_VAR) or "").strip()
    return normalize_prompt_family(configured or DEFAULT_PROMPT_FAMILY)


def prompt_paths_for_family(family: str = PROMPT_FAMILY) -> tuple[Path, Path]:
    normalized = normalize_prompt_family(family)
    return FAMILY_PATHS[normalized]


def _prompt_path(
    prompt_id: str,
    language: str,
    *,
    prompt_root: Path | None = None,
    family: str = PROMPT_FAMILY,
) -> Path:
    safe_id = str(prompt_id or "").strip()
    if not safe_id or safe_id not in ALL_TEMPLATE_IDS:
        raise HitlPromptRegistryError(f"Unknown HITL prompt template id: {prompt_id!r}")
    lang = normalize_language(language)
    root = prompt_root if prompt_root is not None else prompt_paths_for_family(family)[0]
    return root / lang / f"{safe_id}.txt"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def template_placeholders(template_text: str) -> set[str]:
    """Extract top-level format placeholder names, rejecting unescaped invalid format braces."""
    placeholders: set[str] = set()
    formatter = string.Formatter()
    try:
        for _literal, field_name, _format_spec, _conversion in formatter.parse(template_text):
            if field_name:
                placeholders.add(field_name.split(".", 1)[0].split("[", 1)[0])
    except ValueError as exc:
        raise HitlPromptRegistryError(f"Malformed template braces: {exc}") from exc
    return placeholders


@lru_cache(maxsize=128)
def get_hitl_prompt_template(
    prompt_id: str,
    language: str,
    *,
    family: str = PROMPT_FAMILY,
) -> str:
    normalized = normalize_prompt_family(family)
    path = _prompt_path(prompt_id, language, family=normalized)
    if not path.is_file():
        raise HitlPromptRegistryError(f"Missing HITL prompt template: {path}")
    return path.read_text(encoding="utf-8")


def render_hitl_prompt(
    prompt_id: str,
    language: str,
    context: dict[str, Any] | None = None,
    *,
    family: str = PROMPT_FAMILY,
) -> str:
    raw = get_hitl_prompt_template(prompt_id, language, family=family)
    ctx = dict(context or {})
    missing = sorted(template_placeholders(raw) - set(ctx))
    if missing:
        raise HitlPromptRegistryError(
            f"Missing prompt placeholders for {prompt_id}.{language}: {missing}"
        )
    try:
        return raw.format(**ctx) if ctx or template_placeholders(raw) else raw.format()
    except (KeyError, ValueError) as exc:
        raise HitlPromptRegistryError(
            f"Failed rendering HITL prompt {prompt_id}.{language}: {exc}"
        ) from exc


def load_hitl_prompt_manifest(
    *,
    manifest_path: Path | None = None,
    family: str = PROMPT_FAMILY,
) -> dict[str, Any]:
    target = manifest_path if manifest_path is not None else prompt_paths_for_family(family)[1]
    if not target.is_file():
        raise HitlPromptRegistryError(f"Missing HITL prompt manifest: {target}")
    return json.loads(target.read_text(encoding="utf-8"))


def validate_hitl_prompt_manifest(
    *,
    strict_hashes: bool = True,
    manifest_path: Path | None = None,
    prompt_root: Path | None = None,
    family: str = PROMPT_FAMILY,
) -> list[str]:
    """Validate placeholder parity, SHA-256 hashes, and `fr`/`es` -> `en` translation sync across all 36 files."""
    normalized = normalize_prompt_family(family)
    default_root, default_manifest = prompt_paths_for_family(normalized)
    effective_root = prompt_root if prompt_root is not None else default_root
    effective_manifest = manifest_path if manifest_path is not None else default_manifest

    if not effective_manifest.is_file():
        return [f"Missing prompt manifest: {effective_manifest}"]

    try:
        manifest = json.loads(effective_manifest.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return [f"Invalid JSON in prompt manifest: {exc}"]

    errors: list[str] = []
    if manifest.get("prompt_family") != normalized:
        errors.append(
            f"Expected prompt_family={normalized!r}, got {manifest.get('prompt_family')!r}"
        )

    expected_langs = sorted(SUPPORTED_REPORT_LANGUAGES)
    manifest_langs = manifest.get("languages")
    if not isinstance(manifest_langs, list) or sorted(manifest_langs) != expected_langs:
        errors.append(f"Manifest languages mismatch: expected {expected_langs}, got {manifest_langs}")

    prompts = manifest.get("prompts")
    if not isinstance(prompts, dict):
        return [*errors, "Manifest 'prompts' must be an object"]

    unexpected_ids = sorted(set(prompts) - set(ALL_TEMPLATE_IDS))
    if unexpected_ids:
        errors.append(f"Unexpected template IDs in manifest: {unexpected_ids}")

    for prompt_id in ALL_TEMPLATE_IDS:
        entry = prompts.get(prompt_id)
        if not isinstance(entry, dict):
            errors.append(f"Missing manifest entry for prompt: {prompt_id}")
            continue

        entry_langs = entry.get("languages")
        if not isinstance(entry_langs, list) or set(entry_langs) != SUPPORTED_REPORT_LANGUAGES:
            errors.append(
                f"{prompt_id}: expected languages {expected_langs}, got {entry_langs}"
            )
            continue

        expected_placeholders = set(entry.get("placeholders") or [])
        hashes = entry.get("hashes") or {}
        translations_of = entry.get("translations_of") or {}
        current_en_hash: str | None = None

        for language in expected_langs:
            path = effective_root / language / f"{prompt_id}.txt"
            if not path.is_file():
                errors.append(f"{prompt_id}.{language}: missing template file")
                continue

            content = path.read_text(encoding="utf-8")
            if not content.strip():
                errors.append(f"{prompt_id}.{language}: template file is empty")
                continue

            try:
                actual_placeholders = template_placeholders(content)
            except HitlPromptRegistryError as exc:
                errors.append(f"{prompt_id}.{language}: {exc}")
                continue

            if actual_placeholders != expected_placeholders:
                errors.append(
                    f"{prompt_id}.{language}: placeholder mismatch "
                    f"expected={sorted(expected_placeholders)} actual={sorted(actual_placeholders)}"
                )

            if strict_hashes:
                current_hash = _sha256(path)
                if hashes.get(language) != current_hash:
                    errors.append(f"{prompt_id}.{language}: hash mismatch")
                if language == "en":
                    current_en_hash = current_hash

        if strict_hashes and current_en_hash:
            for language in ("es", "fr"):
                if translations_of.get(language) != current_en_hash:
                    errors.append(
                        f"{prompt_id}.{language}: translation is not synced to current English hash"
                    )

    return errors


def assert_hitl_prompt_manifest_valid(*, family: str | None = None) -> None:
    families = (
        (normalize_prompt_family(family),)
        if family is not None
        else SUPPORTED_PROMPT_FAMILIES
    )
    errors: list[str] = []
    for fam in families:
        fam_errors = validate_hitl_prompt_manifest(strict_hashes=True, family=fam)
        errors.extend(f"[{fam}] {err}" for err in fam_errors)
    if errors:
        raise HitlPromptRegistryError("; ".join(errors))


def template(
    *,
    language: ReportLanguage,
    integrated: bool = True,
    rewrite: bool = False,
    repair: bool = False,
    family: str = PROMPT_FAMILY,
) -> str:
    """Return the versioned HITL prompt template identifier."""
    fam = normalize_prompt_family(family)
    lang = normalize_language(language)
    context_mode = "integrated" if integrated else "quantitative"
    op_ver = REWRITE_VERSION if rewrite else ASSEMBLY_VERSION
    base = f"{fam}/full/{lang}/{context_mode}/{op_ver}"
    return f"{base}+{REPAIR_VERSION}" if repair else base


def identity(template_version: str) -> dict[str, str | None]:
    """Parse and validate a persisted `mb-prompt-v1` or `mb-prompt-v2` template version string."""
    for fam in SUPPORTED_PROMPT_FAMILIES:
        for lang in ("en", "fr", "es"):
            for integrated in (False, True):
                for rewrite in (False, True):
                    for repair in (False, True):
                        candidate = template(
                            language=lang,  # type: ignore[arg-type]
                            integrated=integrated,
                            rewrite=rewrite,
                            repair=repair,
                            family=fam,
                        )
                        if template_version == candidate:
                            return {
                                "prompt_family": fam,
                                "review_policy": "full",
                                "language": lang,
                                "context_mode": "integrated" if integrated else "quantitative",
                                "operation_version": REWRITE_VERSION if rewrite else ASSEMBLY_VERSION,
                                "repair_version": REPAIR_VERSION if repair else None,
                                "template_version": template_version,
                            }
    raise StorageConflict("unsupported_prompt_template")


def instructions(
    kind: UnitKind,
    *,
    language: ReportLanguage,
    integrated: bool = True,
    rewrite: bool = False,
    repair: bool = False,
    family: str = PROMPT_FAMILY,
) -> str:
    """Compose localized system, context, section-guidance, rewrite, and repair prompt blocks."""
    fam = normalize_prompt_family(family)
    assert_hitl_prompt_manifest_valid(family=fam)
    lang = normalize_language(language)
    parts = [
        render_hitl_prompt("system_policy", lang, prompt_base_context(lang), family=fam).strip(),
    ]
    if integrated:
        parts.append(render_hitl_prompt("integrated_context_policy", lang, family=fam).strip())
    parts.append(render_hitl_prompt(kind, lang, family=fam).strip())
    if rewrite:
        parts.append(render_hitl_prompt("rewrite_policy", lang, family=fam).strip())
    if repair:
        parts.append(render_hitl_prompt("repair_policy", lang, family=fam).strip())
    return "\n\n".join(parts) + "\n"


def repair_instructions(
    language: ReportLanguage,
    *,
    family: str = PROMPT_FAMILY,
) -> str:
    """Return the localized structural repair block appended on attempt 2."""
    fam = normalize_prompt_family(family)
    assert_hitl_prompt_manifest_valid(family=fam)
    lang = normalize_language(language)
    return "\n" + render_hitl_prompt("repair_policy", lang, family=fam).strip() + "\n"
