"""Value-free error classification shared by in-process LLM provider adapters."""

from __future__ import annotations

import re

import httpx

from app.shared.llm.structured import ModelFailure

_STATUS_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")


def sanitize_provider_status(value: object) -> str | None:
    """Retain only short machine error codes; drop sentences, URLs, and raw payloads."""
    if isinstance(value, str) and _STATUS_PATTERN.fullmatch(value):
        return value
    return None


def make_failure(
    code: str,
    *,
    api_backend: str,
    phase: str,
    category: str,
    outcome: str,
    retryable: bool = False,
    http_status: int | None = None,
    provider_status: object = None,
) -> ModelFailure:
    status = http_status if type(http_status) is int and 100 <= http_status <= 599 else None
    return ModelFailure(
        code,
        retryable=retryable,
        diagnostic={
            "api_backend": api_backend,
            "phase": phase,
            "category": category,
            "outcome": outcome,
            "http_status": status,
            "provider_status": sanitize_provider_status(provider_status),
        },
    )


def classify_http_failure(
    *,
    api_backend: str,
    phase: str,
    sent: bool,
    http_status: int | None = None,
    provider_status: object = None,
    is_timeout: bool = False,
    is_transport: bool = False,
) -> ModelFailure:
    code = http_status if type(http_status) is int and 100 <= http_status <= 599 else None
    if code in (401, 403):
        category, normalized = "authorization", "model_authorization_failed"
    elif code == 404:
        category, normalized = "model_unavailable", "model_unavailable"
    elif code == 429:
        category, normalized = "quota", "model_quota_exceeded"
    elif code in (408, 504) or is_timeout:
        category, normalized = "timeout", "model_timeout"
    elif (code is not None and code >= 500) or is_transport:
        category, normalized = "transport", "model_transport_failed"
    elif code is not None and 400 <= code < 500:
        category, normalized = "request_rejected", "model_configuration_failed"
    else:
        category, normalized = "configuration", "model_configuration_failed"

    outcome = (
        "not_sent"
        if not sent
        else "rejected"
        if code is not None and 400 <= code < 500 and code != 408
        else "unknown"
    )
    return make_failure(
        normalized,
        api_backend=api_backend,
        phase=phase,
        category=category,
        outcome=outcome,
        retryable=category in {"transport", "timeout"},
        http_status=code,
        provider_status=provider_status,
    )


def extract_openai_error_status(response: httpx.Response) -> str | None:
    """Extract only a sanitized machine error code/type/status from a JSON error envelope."""
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    error = body.get("error")
    if isinstance(error, dict):
        for field in ("code", "status", "type"):
            cleaned = sanitize_provider_status(error.get(field))
            if cleaned is not None:
                return cleaned
    return sanitize_provider_status(body.get("code") or body.get("status"))
