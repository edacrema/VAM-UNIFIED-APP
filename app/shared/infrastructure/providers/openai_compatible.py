"""In-process OpenAI-compatible Chat Completions transport and HITL ModelProvider.

Zero extra dependencies beyond core httpx. Enforces single-attempt semantics, explicit
timeouts, value-free sanitized diagnostics, and explicit structured-output modes without
silent fallback. The low-level OpenAICompatibleTransport is also reusable by VAM drafters.
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import httpx

from app.shared.infrastructure.env import shared_env, validate_env_prefix
from app.shared.infrastructure.providers.errors import (
    classify_http_failure,
    extract_openai_error_status,
    make_failure,
)
from app.shared.infrastructure.providers.schema_compiler import (
    JSON_OBJECT_SCHEMA_VERSION,
    OPENAI_STRICT_SCHEMA_VERSION,
    PROMPT_JSON_SCHEMA_VERSION,
    bounded_json_schema,
    schema_instruction_appendix,
    strip_markdown_json_fence,
)
from app.shared.llm.structured import ModelFailure
from app.shared.llm.structured_types import ModelResponse, extract_request_parts

STRUCTURED_OUTPUT_MODES = frozenset({"json_schema_strict", "json_object", "prompt_json"})
TOKEN_COUNT_MODES = frozenset({"utf8_upper_bound", "local_tokenizer"})
REASONING_EFFORTS = frozenset({"none", "minimal", "low", "medium", "high"})

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_FRAMING_TOKEN_MARGIN = 256
_IMAGE_TOKEN_UPPER_BOUND = 4096


def _serialize_openai_payload_for_count(payload: dict[str, Any]) -> tuple[str, int]:
    messages = payload.get("messages")
    if not isinstance(messages, list):
        return (
            json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            0,
        )
    image_count = 0
    sanitized_messages = []
    changed = False
    for msg in messages:
        if isinstance(msg, dict) and isinstance(msg.get("content"), list):
            new_content = []
            for block in msg["content"]:
                if (
                    isinstance(block, dict)
                    and block.get("type") == "image_url"
                    and isinstance(block.get("image_url"), dict)
                ):
                    image_count += 1
                    changed = True
                    new_content.append(
                        {"type": "image_url", "image_url": {"url": "data:<multimodal_image>"}}
                    )
                else:
                    new_content.append(block)
            sanitized_messages.append({**msg, "content": new_content})
        else:
            sanitized_messages.append(msg)
    target = {**payload, "messages": sanitized_messages} if changed else payload
    serialized = json.dumps(target, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return serialized, image_count * _IMAGE_TOKEN_UPPER_BOUND


@dataclass(frozen=True)
class ProviderProfile:
    model: str
    temperature: float
    reasoning_effort: str | None = None
    structured_output_mode: str = "json_schema_strict"
    token_count_mode: str = "utf8_upper_bound"
    location: str | None = None


@dataclass(frozen=True)
class TransportResult:
    text: str
    finish_reason: str
    raw_finish_reason: str | None
    input_tokens: int | None
    output_tokens: int | None
    latency_ms: int
    provider_response_id: str | None = None


def validate_base_url(raw_url: str) -> str:
    cleaned = raw_url.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if not parsed.scheme or not parsed.hostname:
        raise ValueError("Configure a valid HTTPS base URL for the OpenAI-compatible endpoint")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError(
            "OpenAI-compatible base URL must not contain credentials, query or fragment"
        )
    if parsed.scheme == "http" and parsed.hostname not in _LOOPBACK_HOSTS:
        raise ValueError("Plain HTTP base URL is permitted only for loopback hosts")
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("OpenAI-compatible base URL must use https (or loopback http)")
    return cleaned


def resolve_neutral_profile(
    suffix: str,
    environment: Mapping[str, str],
    *,
    default_temperature: float = 0.0,
    default_reasoning_effort: str | None = None,
    max_temperature: float = 2.0,
    default_structured_mode: str = "json_schema_strict",
    allowed_structured_modes: frozenset[str] = STRUCTURED_OUTPUT_MODES,
    default_token_count_mode: str = "utf8_upper_bound",
    allowed_token_count_modes: frozenset[str] = TOKEN_COUNT_MODES,
    location: str | None = None,
    env_prefix: str = "MFI",
) -> ProviderProfile:
    prefix = validate_env_prefix(env_prefix)
    model = (
        shared_env(environment, prefix, f"{suffix}_MODEL")
        or shared_env(environment, prefix, "MODEL")
        or ""
    ).strip()
    if not model or any(ch.isspace() for ch in model):
        raise ValueError(f"Configure a valid {prefix}_MODEL or {prefix}_{suffix}_MODEL identifier")

    raw_temp = (
        shared_env(environment, prefix, f"{suffix}_TEMPERATURE")
        or shared_env(environment, prefix, "TEMPERATURE")
        or str(default_temperature)
    ).strip()
    try:
        temperature = float(raw_temp)
    except ValueError as exc:
        raise ValueError("Model temperature must be a finite number") from exc
    if not (0.0 <= temperature <= max_temperature):
        raise ValueError(f"Model temperature must be between 0 and {max_temperature:g}")

    raw_effort = (
        (
            shared_env(environment, prefix, f"{suffix}_REASONING_EFFORT")
            or shared_env(environment, prefix, "REASONING_EFFORT")
            or (default_reasoning_effort or "")
        )
        .strip()
        .lower()
    )
    reasoning_effort: str | None = None
    if raw_effort:
        if raw_effort not in REASONING_EFFORTS:
            raise ValueError("Reasoning effort must be one of none, minimal, low, medium, high")
        reasoning_effort = None if raw_effort == "none" else raw_effort

    structured_mode = (
        (
            shared_env(environment, prefix, f"{suffix}_STRUCTURED_OUTPUT_MODE")
            or shared_env(environment, prefix, "STRUCTURED_OUTPUT_MODE")
            or default_structured_mode
        )
        .strip()
        .lower()
    )
    if structured_mode not in allowed_structured_modes:
        raise ValueError(
            "Unsupported structured output mode; allowed: "
            + ", ".join(sorted(allowed_structured_modes))
        )

    token_count_mode = (
        (shared_env(environment, prefix, "TOKEN_COUNT_MODE") or default_token_count_mode)
        .strip()
        .lower()
    )
    if token_count_mode not in allowed_token_count_modes:
        raise ValueError(
            "Unsupported token count mode; allowed: " + ", ".join(sorted(allowed_token_count_modes))
        )

    return ProviderProfile(
        model=model,
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        structured_output_mode=structured_mode,
        token_count_mode=token_count_mode,
        location=location,
    )


def _normalize_finish_reason(raw: object) -> tuple[str, str | None]:
    if not isinstance(raw, str) or not raw.strip():
        return "missing", None
    cleaned = raw.strip()
    mapped = {
        "stop": "stop",
        "length": "length",
        "max_tokens": "length",
        "content_filter": "content_filter",
        "tool_calls": "tool_calls",
        "function_call": "tool_calls",
    }.get(cleaned.lower(), cleaned)
    return mapped, cleaned


def _extract_message_text(message: Mapping[str, Any]) -> str:
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        chunks = []
        for part in content:
            if isinstance(part, dict) and part.get("type") in {"text", "output_text"}:
                text = part.get("text")
                if isinstance(text, str):
                    chunks.append(text)
        return "".join(chunks)
    return ""


def _int_or_none(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


_SCHEMA_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")


class OpenAICompatibleTransport:
    """Low-level single-attempt Chat Completions transport over httpx."""

    def __init__(
        self,
        *,
        base_url: str,
        api_backend: str = "openai_compatible",
        token_provider: Callable[[], str | None],
        extra_headers: Mapping[str, str] | None = None,
        transport: httpx.BaseTransport | None = None,
        max_tokens_field: str = "max_tokens",
        schema_name: str = "mfi_structured_output",
    ) -> None:
        if not _SCHEMA_NAME_RE.fullmatch(schema_name):
            raise ValueError(f"Invalid structured output schema_name: {schema_name!r}")
        self.base_url = validate_base_url(base_url)
        self.api_backend = api_backend
        self.token_provider = token_provider
        self.extra_headers = dict(extra_headers or {})
        self.transport = transport
        self.max_tokens_field = max_tokens_field
        self.schema_name = schema_name

    def build_payload(
        self,
        *,
        instructions: str,
        input_text: str,
        response_schema: dict[str, Any] | None,
        model: str,
        temperature: float,
        max_output_tokens: int,
        reasoning_effort: str | None = None,
        structured_output_mode: str = "json_schema_strict",
        user_parts: Sequence[dict[str, Any]] | None = None,
    ) -> tuple[dict[str, Any], str]:
        if structured_output_mode not in STRUCTURED_OUTPUT_MODES:
            raise ValueError("Unsupported structured_output_mode")

        system_text = instructions
        response_format: dict[str, Any] | None = None
        if response_schema is None:
            schema_version = "unconstrained-v1"
        elif structured_output_mode == "json_schema_strict":
            projected = bounded_json_schema(response_schema)
            response_format = {
                "type": "json_schema",
                "json_schema": {
                    "name": self.schema_name,
                    "strict": True,
                    "schema": projected,
                },
            }
            schema_version = OPENAI_STRICT_SCHEMA_VERSION
        elif structured_output_mode == "json_object":
            system_text = instructions + schema_instruction_appendix(response_schema)
            response_format = {"type": "json_object"}
            schema_version = JSON_OBJECT_SCHEMA_VERSION
        else:
            system_text = instructions + schema_instruction_appendix(response_schema)
            schema_version = PROMPT_JSON_SCHEMA_VERSION

        user_content: Any = list(user_parts) if user_parts is not None else input_text
        payload: dict[str, Any] = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_text},
                {"role": "user", "content": user_content},
            ],
            "temperature": temperature,
            self.max_tokens_field: max_output_tokens,
        }
        if response_format is not None:
            payload["response_format"] = response_format
        if reasoning_effort is not None:
            payload["reasoning_effort"] = reasoning_effort
        return payload, schema_version

    def count_tokens(self, payload: dict[str, Any], *, token_count_mode: str) -> int:
        serialized, image_margin = _serialize_openai_payload_for_count(payload)
        if token_count_mode == "utf8_upper_bound":
            return len(serialized.encode("utf-8")) + _FRAMING_TOKEN_MARGIN + image_margin
        if token_count_mode == "local_tokenizer":
            try:
                import tiktoken
            except ImportError as exc:
                raise make_failure(
                    "model_configuration_failed",
                    api_backend=self.api_backend,
                    phase="count",
                    category="configuration",
                    outcome="not_sent",
                ) from exc
            encoding = tiktoken.get_encoding("cl100k_base")
            return len(encoding.encode(serialized)) + _FRAMING_TOKEN_MARGIN + image_margin
        raise make_failure(
            "model_configuration_failed",
            api_backend=self.api_backend,
            phase="count",
            category="configuration",
            outcome="not_sent",
        )

    def generate(
        self,
        payload: dict[str, Any],
        *,
        timeout_seconds: int,
        structured_output_mode: str,
    ) -> TransportResult:
        sent = False
        try:
            token = self.token_provider()
        except ModelFailure:
            raise
        except Exception:
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="configuration",
                category="configuration",
                outcome="not_sent",
            ) from None

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            **self.extra_headers,
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"

        url = self.base_url + "/chat/completions"
        started = time.monotonic()
        try:
            with httpx.Client(
                timeout=httpx.Timeout(timeout_seconds),
                trust_env=False,
                follow_redirects=False,
                transport=self.transport,
            ) as client:
                sent = True
                response = client.post(url, json=payload, headers=headers)
        except httpx.TimeoutException:
            raise classify_http_failure(
                api_backend=self.api_backend,
                phase="generate",
                sent=sent,
                is_timeout=True,
            ) from None
        except httpx.TransportError:
            raise classify_http_failure(
                api_backend=self.api_backend,
                phase="generate",
                sent=sent,
                is_transport=True,
            ) from None
        except Exception:
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="configuration",
                outcome="unknown" if sent else "not_sent",
            ) from None

        latency_ms = max(0, int((time.monotonic() - started) * 1000))
        if response.status_code < 200 or response.status_code >= 300:
            raise classify_http_failure(
                api_backend=self.api_backend,
                phase="generate",
                sent=True,
                http_status=response.status_code,
                provider_status=extract_openai_error_status(response),
            )

        try:
            body = response.json()
        except ValueError:
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="invalid_response",
                outcome="received",
                http_status=response.status_code,
            ) from None

        if not isinstance(body, dict):
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="invalid_response",
                outcome="received",
                http_status=response.status_code,
            )

        choices = body.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="invalid_response",
                outcome="received",
                http_status=response.status_code,
            )

        choice = choices[0]
        message = choice.get("message")
        if not isinstance(message, dict):
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="invalid_response",
                outcome="received",
                http_status=response.status_code,
            )

        text = _extract_message_text(message)
        if structured_output_mode in {"json_object", "prompt_json"} and text:
            text = strip_markdown_json_fence(text)

        finish_reason, raw_finish_reason = _normalize_finish_reason(choice.get("finish_reason"))
        usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
        input_tokens = _int_or_none(usage.get("prompt_tokens"))
        output_tokens = _int_or_none(usage.get("completion_tokens"))
        response_id = body.get("id") if isinstance(body.get("id"), str) else None

        return TransportResult(
            text=text,
            finish_reason=finish_reason,
            raw_finish_reason=raw_finish_reason,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            latency_ms=latency_ms,
            provider_response_id=response_id,
        )


def _schema_version_for_mode(mode: str) -> str:
    return {
        "json_schema_strict": OPENAI_STRICT_SCHEMA_VERSION,
        "json_object": JSON_OBJECT_SCHEMA_VERSION,
        "prompt_json": PROMPT_JSON_SCHEMA_VERSION,
    }[mode]


class OpenAICompatibleProvider:
    """HITL ModelProvider over an OpenAI-compatible Chat Completions endpoint."""

    api_backend = "openai_compatible"
    api_version = "chat.completions"

    def __init__(
        self,
        *,
        profiles: Mapping[str, str],
        environment: Mapping[str, str] | None = None,
        profile_overrides: Mapping[str, ProviderProfile] | None = None,
        profile_defaults: Mapping[str, Any] | None = None,
        base_url: str | None = None,
        token_provider: Callable[[], str | None] | None = None,
        transport: httpx.BaseTransport | None = None,
        env_prefix: str = "MFI",
        schema_name: str = "mfi_structured_output",
    ) -> None:
        env = os.environ if environment is None else environment
        self.env_prefix = validate_env_prefix(env_prefix)
        self.profiles = dict(profiles)
        self._profile_defaults = dict(profile_defaults or {})
        self._resolved: dict[str, ProviderProfile] = {}
        overrides = dict(profile_overrides or {})
        for logical, suffix in self.profiles.items():
            if logical in overrides:
                self._resolved[logical] = overrides[logical]
            else:
                self._resolved[logical] = self._resolve_profile(
                    suffix, env, defaults=self._profile_defaults.get(logical)
                )

        resolved_url = (
            base_url
            if base_url is not None
            else shared_env(env, self.env_prefix, "OPENAI_BASE_URL", "")
        )
        resolved_token_provider = (
            token_provider
            if token_provider is not None
            else self._build_token_provider(env, env_prefix=self.env_prefix)
        )
        self._transport = OpenAICompatibleTransport(
            base_url=resolved_url,
            api_backend=self.api_backend,
            token_provider=resolved_token_provider,
            transport=transport,
            schema_name=schema_name,
        )

    def _resolve_profile(
        self, suffix: str, env: Mapping[str, str], *, defaults: Any = None
    ) -> ProviderProfile:
        default_temp = (
            float(defaults.default_temperature)
            if defaults is not None and getattr(defaults, "default_temperature", None) is not None
            else 0.0
        )
        default_effort = (
            str(defaults.default_thinking_level)
            if defaults is not None
            and getattr(defaults, "default_thinking_level", None) is not None
            else None
        )
        return resolve_neutral_profile(
            suffix,
            env,
            default_temperature=default_temp,
            default_reasoning_effort=default_effort,
            env_prefix=self.env_prefix,
        )

    @staticmethod
    def _build_token_provider(
        env: Mapping[str, str], *, env_prefix: str = "MFI"
    ) -> Callable[[], str | None]:
        prefix = validate_env_prefix(env_prefix)
        auth_mode = shared_env(env, prefix, "OPENAI_AUTH_MODE", "bearer").strip().lower()
        if auth_mode == "none":
            return lambda: None
        if auth_mode != "bearer":
            raise ValueError(f"{prefix}_OPENAI_AUTH_MODE must be 'bearer' or 'none'")
        key = shared_env(env, prefix, "OPENAI_API_KEY", "").strip()
        if not key:
            raise ValueError(
                f"Set {prefix}_OPENAI_API_KEY (or explicitly {prefix}_OPENAI_AUTH_MODE=none for local servers)"
            )
        return lambda: key

    def profile(self, task: str) -> ProviderProfile:
        if task not in self._resolved:
            raise ValueError(f"Unknown model profile: {task}")
        return self._resolved[task]

    def describe(self, request) -> dict[str, Any]:
        settings = self.profile(request.profile)
        return {
            "profile": request.profile,
            "provider_version": "httpx/" + httpx.__version__,
            "api_backend": self.api_backend,
            "api_version": self.api_version,
            "model_id": settings.model,
            "temperature": settings.temperature,
            "max_output_tokens": request.max_output_tokens,
            "location": settings.location,
            "timeout_seconds": request.timeout_seconds,
            "sdk_attempts": 1,
            "reasoning_effort": settings.reasoning_effort,
            "response_schema_version": _schema_version_for_mode(settings.structured_output_mode),
        }

    def _build_wire(self, request):
        settings = self.profile(request.profile)
        try:
            raw_parts = extract_request_parts(request)
            user_parts = None
            if raw_parts is not None:
                user_parts = [
                    {"type": "text", "text": part["text"]}
                    if part["type"] == "text"
                    else {
                        "type": "image_url",
                        "image_url": {
                            "url": f"data:{part['mime_type']};base64,{part['data_b64']}"
                        },
                    }
                    for part in raw_parts
                ]
            payload, _ = self._transport.build_payload(
                instructions=request.instructions,
                input_text=request.input_text,
                response_schema=request.response_schema,
                model=settings.model,
                temperature=settings.temperature,
                max_output_tokens=request.max_output_tokens,
                reasoning_effort=settings.reasoning_effort,
                structured_output_mode=settings.structured_output_mode,
                user_parts=user_parts,
            )
        except ValueError:
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="configuration",
                category="configuration",
                outcome="not_sent",
            ) from None
        return settings, payload

    def count_tokens(self, request) -> int:
        settings, payload = self._build_wire(request)
        return self._transport.count_tokens(payload, token_count_mode=settings.token_count_mode)

    def generate(self, request) -> ModelResponse:
        settings, payload = self._build_wire(request)
        result = self._transport.generate(
            payload,
            timeout_seconds=request.timeout_seconds,
            structured_output_mode=settings.structured_output_mode,
        )
        return ModelResponse(
            text=result.text,
            input_tokens=result.input_tokens,
            output_tokens=result.output_tokens,
            finish_reason=result.finish_reason,
            raw_finish_reason=result.raw_finish_reason,
            latency_ms=result.latency_ms,
        )


def inspect_openai_compatible(
    *,
    profiles: Mapping[str, str],
    environment: Mapping[str, str] | None = None,
    env_prefix: str = "MFI",
    profile_defaults: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Offline configuration check for openai_compatible; zero network calls."""
    env = os.environ if environment is None else environment
    prefix = validate_env_prefix(env_prefix)
    defaults_map = dict(profile_defaults or {})
    try:
        validate_base_url(shared_env(env, prefix, "OPENAI_BASE_URL", ""))
        endpoint_ok = True
    except ValueError:
        endpoint_ok = False
    try:
        OpenAICompatibleProvider._build_token_provider(env, env_prefix=prefix)
        credentials_ok = True
    except ValueError:
        credentials_ok = False
    try:
        for logical, suffix in profiles.items():
            defaults = defaults_map.get(logical)
            default_temp = (
                float(defaults.default_temperature)
                if defaults is not None
                and getattr(defaults, "default_temperature", None) is not None
                else 0.0
            )
            default_effort = (
                str(defaults.default_thinking_level)
                if defaults is not None
                and getattr(defaults, "default_thinking_level", None) is not None
                else None
            )
            resolve_neutral_profile(
                suffix,
                env,
                default_temperature=default_temp,
                default_reasoning_effort=default_effort,
                env_prefix=prefix,
            )
        profiles_ok = True
    except ValueError:
        profiles_ok = False
    return {
        "api_backend": "openai_compatible",
        "provider": "openai_compatible",
        "ready": bool(endpoint_ok and credentials_ok and profiles_ok),
        "checks": {
            "endpoint_configured": endpoint_ok,
            "credentials_present": credentials_ok,
            "profiles_valid": profiles_ok,
        },
        "authentication_verified": False,
        "model_access_verified": False,
        "network_calls": 0,
    }
