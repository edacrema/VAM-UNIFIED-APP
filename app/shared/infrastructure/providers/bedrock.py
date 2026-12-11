"""In-process AWS Bedrock Converse transport and HITL ModelProvider.

boto3/botocore are imported lazily only when aws_bedrock is invoked, keeping the core
package completely independent of AWS SDKs. Enforces single-attempt semantics
(max_attempts=1), explicit timeouts, sanitized diagnostics, and explicit structured-output
modes (native Converse json_schema, forced tool_use, or explicit json_object/prompt_json).
"""

from __future__ import annotations

import base64
import json
import os
import re
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from app.shared.infrastructure.env import shared_env, validate_env_prefix
from app.shared.infrastructure.providers.errors import (
    classify_http_failure,
    make_failure,
    sanitize_provider_status,
)
from app.shared.infrastructure.providers.openai_compatible import (
    ProviderProfile,
    TransportResult,
    resolve_neutral_profile,
)
from app.shared.infrastructure.providers.schema_compiler import (
    BEDROCK_CONVERSE_SCHEMA_VERSION,
    BEDROCK_TOOL_SCHEMA_VERSION,
    JSON_OBJECT_SCHEMA_VERSION,
    PROMPT_JSON_SCHEMA_VERSION,
    bounded_json_schema,
    schema_instruction_appendix,
    strip_markdown_json_fence,
)
from app.shared.llm.structured import ModelFailure
from app.shared.llm.structured_types import ModelResponse, extract_request_parts

BEDROCK_STRUCTURED_MODES = frozenset(
    {"json_schema_strict", "tool_use", "json_object", "prompt_json"}
)
BEDROCK_TOKEN_COUNT_MODES = frozenset({"utf8_upper_bound", "provider_api", "local_tokenizer"})

_AWS_REGION_PATTERN = re.compile(r"^[a-z]{2}(?:-[a-z]+)+-\d+$")
_TOOL_NAME = "emit_structured_output"
_FRAMING_TOKEN_MARGIN = 256
_IMAGE_TOKEN_UPPER_BOUND = 4096
_BEDROCK_IMAGE_FORMATS = {
    "image/png": "png",
    "image/jpeg": "jpeg",
    "image/webp": "webp",
}


def _serialize_converse_payload_for_count(payload: dict[str, Any]) -> tuple[str, int]:
    messages = payload.get("messages")
    if not isinstance(messages, list):
        return (
            json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            0,
        )
    image_count = 0
    changed = False
    sanitized_messages = []
    for msg in messages:
        if isinstance(msg, dict) and isinstance(msg.get("content"), list):
            new_content = []
            for block in msg["content"]:
                if isinstance(block, dict) and isinstance(block.get("image"), dict):
                    img = block["image"]
                    src = img.get("source") if isinstance(img.get("source"), dict) else {}
                    raw_bytes = src.get("bytes")
                    if isinstance(raw_bytes, (bytes, bytearray)):
                        image_count += 1
                        changed = True
                        new_content.append(
                            {
                                "image": {
                                    "format": img.get("format", ""),
                                    "source": {"bytes_len": len(raw_bytes)},
                                }
                            }
                        )
                        continue
                new_content.append(block)
            sanitized_messages.append({**msg, "content": new_content})
        else:
            sanitized_messages.append(msg)
    target = {**payload, "messages": sanitized_messages} if changed else payload
    serialized = json.dumps(target, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return serialized, image_count * _IMAGE_TOKEN_UPPER_BOUND


def validate_aws_region(raw_region: str) -> str:
    region = raw_region.strip()
    if not _AWS_REGION_PATTERN.fullmatch(region):
        raise ValueError("Configure a valid AWS_REGION (e.g., eu-west-1 or us-east-1)")
    return region


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes"}


def _schema_version_for_mode(mode: str) -> str:
    return {
        "json_schema_strict": BEDROCK_CONVERSE_SCHEMA_VERSION,
        "tool_use": BEDROCK_TOOL_SCHEMA_VERSION,
        "json_object": JSON_OBJECT_SCHEMA_VERSION,
        "prompt_json": PROMPT_JSON_SCHEMA_VERSION,
    }[mode]


def _int_or_none(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _normalize_stop_reason(raw: object, *, forced_tool_complete: bool) -> tuple[str, str | None]:
    if not isinstance(raw, str) or not raw.strip():
        return "missing", None
    cleaned = raw.strip()
    lower = cleaned.lower()
    if lower in {"end_turn", "stop_sequence"}:
        return "stop", cleaned
    if lower == "tool_use" and forced_tool_complete:
        return "stop", cleaned
    if lower == "max_tokens":
        return "length", cleaned
    if lower in {"guardrail_intervened", "content_filtered"}:
        return "content_filter", cleaned
    return cleaned, cleaned


def _bedrock_error_code_and_status(error: Exception) -> tuple[int | None, str | None]:
    response = getattr(error, "response", None)
    if not isinstance(response, dict):
        return None, None
    err = response.get("Error") if isinstance(response.get("Error"), dict) else {}
    meta = (
        response.get("ResponseMetadata")
        if isinstance(response.get("ResponseMetadata"), dict)
        else {}
    )
    status = meta.get("HTTPStatusCode")
    http_status = status if type(status) is int and 100 <= status <= 599 else None
    code = sanitize_provider_status(err.get("Code"))
    if http_status is None and code:
        http_status = {
            "AccessDeniedException": 403,
            "UnrecognizedClientException": 401,
            "ResourceNotFoundException": 404,
            "ThrottlingException": 429,
            "ServiceQuotaExceededException": 429,
            "ValidationException": 400,
            "ModelTimeoutException": 504,
            "ServiceUnavailableException": 503,
            "InternalServerException": 500,
            "ModelErrorException": 502,
        }.get(code)
    return http_status, code


class BedrockConverseTransport:
    """Low-level single-attempt AWS Bedrock Converse transport.

    Reusable by HITL MFI and future VAM-UNIFIED-APP services (supports optional
    multimodal user_parts blocks alongside text).
    """

    def __init__(
        self,
        *,
        region: str,
        api_backend: str = "aws_bedrock",
        profile_name: str | None = None,
        prompt_cache: bool = False,
        client_factory: Callable[[int], Any] | None = None,
    ) -> None:
        self.region = validate_aws_region(region)
        self.api_backend = api_backend
        self.profile_name = (profile_name or "").strip() or None
        self.prompt_cache = prompt_cache
        self._client_factory = client_factory

    def _create_client(self, timeout_seconds: int) -> Any:
        if self._client_factory is not None:
            return self._client_factory(timeout_seconds)
        try:
            import boto3
            from botocore.config import Config
        except ImportError as exc:
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="configuration",
                category="configuration",
                outcome="not_sent",
            ) from exc
        session = (
            boto3.Session(profile_name=self.profile_name, region_name=self.region)
            if self.profile_name
            else boto3.Session(region_name=self.region)
        )
        return session.client(
            "bedrock-runtime",
            region_name=self.region,
            config=Config(
                retries={"max_attempts": 1, "mode": "standard"},
                connect_timeout=min(10, timeout_seconds),
                read_timeout=timeout_seconds,
            ),
        )

    def build_converse_request(
        self,
        *,
        instructions: str,
        input_text: str,
        response_schema: dict[str, Any] | None,
        model: str,
        temperature: float,
        max_output_tokens: int,
        reasoning_effort: str | None = None,
        structured_output_mode: str = "tool_use",
        user_parts: Sequence[dict[str, Any]] | None = None,
    ) -> tuple[dict[str, Any], str]:
        if structured_output_mode not in BEDROCK_STRUCTURED_MODES:
            raise ValueError("Unsupported Bedrock structured_output_mode")

        system_text = instructions
        extra_kwargs: dict[str, Any] = {}
        if response_schema is None:
            schema_version = "unconstrained-v1"
        elif structured_output_mode == "json_schema_strict":
            projected = bounded_json_schema(response_schema)
            extra_kwargs["outputConfig"] = {
                "textFormat": {
                    "type": "json_schema",
                    "structure": {
                        "jsonSchema": {
                            "name": _TOOL_NAME,
                            "schema": json.dumps(
                                projected, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                            ),
                        }
                    },
                }
            }
            schema_version = BEDROCK_CONVERSE_SCHEMA_VERSION
        elif structured_output_mode == "tool_use":
            projected = bounded_json_schema(response_schema)
            extra_kwargs["toolConfig"] = {
                "tools": [
                    {
                        "toolSpec": {
                            "name": _TOOL_NAME,
                            "description": "Emit the complete structured JSON response matching the contract.",
                            "inputSchema": {"json": projected},
                        }
                    }
                ],
                "toolChoice": {"tool": {"name": _TOOL_NAME}},
            }
            schema_version = BEDROCK_TOOL_SCHEMA_VERSION
        elif structured_output_mode == "json_object":
            system_text = instructions + schema_instruction_appendix(response_schema)
            schema_version = JSON_OBJECT_SCHEMA_VERSION
        else:
            system_text = instructions + schema_instruction_appendix(response_schema)
            schema_version = PROMPT_JSON_SCHEMA_VERSION

        system_blocks: list[dict[str, Any]] = [{"text": system_text}]
        if self.prompt_cache:
            system_blocks.append({"cachePoint": {"type": "default"}})

        content_blocks = list(user_parts) if user_parts is not None else [{"text": input_text}]
        payload: dict[str, Any] = {
            "modelId": model,
            "system": system_blocks,
            "messages": [{"role": "user", "content": content_blocks}],
            "inferenceConfig": {
                "maxTokens": max_output_tokens,
                "temperature": temperature,
            },
            **extra_kwargs,
        }
        if reasoning_effort is not None:
            payload["additionalModelRequestFields"] = {"reasoning_effort": reasoning_effort}
        return payload, schema_version

    def count_tokens(
        self,
        payload: dict[str, Any],
        *,
        token_count_mode: str,
        timeout_seconds: int,
    ) -> int:
        if token_count_mode == "utf8_upper_bound":
            serialized, image_margin = _serialize_converse_payload_for_count(payload)
            return len(serialized.encode("utf-8")) + _FRAMING_TOKEN_MARGIN + image_margin
        if token_count_mode == "local_tokenizer":
            serialized, image_margin = _serialize_converse_payload_for_count(payload)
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
        if token_count_mode == "provider_api":
            sent = False
            try:
                client = self._create_client(timeout_seconds)
                converse_input = {
                    key: payload[key]
                    for key in ("messages", "system", "toolConfig", "outputConfig")
                    if key in payload
                }
                sent = True
                result = client.count_tokens(
                    modelId=payload["modelId"], input={"converse": converse_input}
                )
            except ModelFailure:
                raise
            except Exception as error:
                raise self._classify_exception(error, phase="count", sent=sent) from None
            tokens = result.get("inputTokens") if isinstance(result, dict) else None
            if type(tokens) is not int or tokens < 0:
                raise make_failure(
                    "model_configuration_failed",
                    api_backend=self.api_backend,
                    phase="count",
                    category="invalid_response",
                    outcome="received",
                )
            return tokens
        raise make_failure(
            "model_configuration_failed",
            api_backend=self.api_backend,
            phase="count",
            category="configuration",
            outcome="not_sent",
        )

    def _classify_exception(self, error: Exception, *, phase: str, sent: bool) -> ModelFailure:
        http_status, provider_status = _bedrock_error_code_and_status(error)
        name = type(error).__name__
        is_timeout = isinstance(error, TimeoutError) or name in {
            "ReadTimeoutError",
            "ConnectTimeoutError",
        }
        is_transport = name in {
            "EndpointConnectionError",
            "ConnectionClosedError",
            "HTTPClientError",
        }
        return classify_http_failure(
            api_backend=self.api_backend,
            phase=phase,
            sent=sent,
            http_status=http_status,
            provider_status=provider_status or sanitize_provider_status(name),
            is_timeout=is_timeout,
            is_transport=is_transport,
        )

    def generate(
        self,
        payload: dict[str, Any],
        *,
        timeout_seconds: int,
        structured_output_mode: str,
    ) -> TransportResult:
        sent = False
        started = time.monotonic()
        try:
            client = self._create_client(timeout_seconds)
            sent = True
            response = client.converse(**payload)
        except ModelFailure:
            raise
        except Exception as error:
            raise self._classify_exception(error, phase="generate", sent=sent) from None

        latency_ms = max(0, int((time.monotonic() - started) * 1000))
        if not isinstance(response, dict):
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="invalid_response",
                outcome="received",
            )

        output = response.get("output") if isinstance(response.get("output"), dict) else {}
        message = output.get("message") if isinstance(output.get("message"), dict) else None
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, list):
            raise make_failure(
                "model_configuration_failed",
                api_backend=self.api_backend,
                phase="generate",
                category="invalid_response",
                outcome="received",
            )

        forced_tool_complete = False
        if structured_output_mode == "tool_use":
            tool_input = None
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("toolUse"), dict):
                    tool_use = block["toolUse"]
                    if tool_use.get("name") == _TOOL_NAME and isinstance(
                        tool_use.get("input"), dict
                    ):
                        tool_input = tool_use["input"]
                        forced_tool_complete = True
                        break
            if tool_input is not None:
                text = json.dumps(tool_input, ensure_ascii=False, sort_keys=True)
            else:
                text = "".join(
                    block["text"]
                    for block in content
                    if isinstance(block, dict) and isinstance(block.get("text"), str)
                )
        else:
            # Ignore reasoningContent blocks; retain only final text blocks.
            text = "".join(
                block["text"]
                for block in content
                if isinstance(block, dict) and isinstance(block.get("text"), str)
            )
            if structured_output_mode in {"json_object", "prompt_json"} and text:
                text = strip_markdown_json_fence(text)

        finish_reason, raw_finish_reason = _normalize_stop_reason(
            response.get("stopReason"), forced_tool_complete=forced_tool_complete
        )
        usage = response.get("usage") if isinstance(response.get("usage"), dict) else {}
        meta = (
            response.get("ResponseMetadata")
            if isinstance(response.get("ResponseMetadata"), dict)
            else {}
        )
        return TransportResult(
            text=text,
            finish_reason=finish_reason,
            raw_finish_reason=raw_finish_reason,
            input_tokens=_int_or_none(usage.get("inputTokens")),
            output_tokens=_int_or_none(usage.get("outputTokens")),
            latency_ms=latency_ms,
            provider_response_id=meta.get("RequestId")
            if isinstance(meta.get("RequestId"), str)
            else None,
        )


def _boto3_version() -> str:
    try:
        import importlib.metadata

        return "boto3/" + importlib.metadata.version("boto3")
    except Exception:
        return "boto3/uninstalled"


class BedrockConverseProvider:
    """HITL ModelProvider backed by AWS Bedrock Converse API."""

    api_backend = "aws_bedrock"
    api_version = "converse"

    def __init__(
        self,
        *,
        profiles: Mapping[str, str],
        environment: Mapping[str, str] | None = None,
        profile_overrides: Mapping[str, ProviderProfile] | None = None,
        profile_defaults: Mapping[str, Any] | None = None,
        client_factory: Callable[[int], Any] | None = None,
        env_prefix: str = "MFI",
    ) -> None:
        env = os.environ if environment is None else environment
        self.env_prefix = validate_env_prefix(env_prefix)
        region = validate_aws_region(env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or "")
        self.profiles = dict(profiles)
        self._profile_defaults = dict(profile_defaults or {})
        self._resolved: dict[str, ProviderProfile] = {}
        overrides = dict(profile_overrides or {})
        for logical, suffix in self.profiles.items():
            if logical in overrides:
                self._resolved[logical] = overrides[logical]
            else:
                defaults = self._profile_defaults.get(logical)
                default_temp = (
                    min(1.0, float(defaults.default_temperature))
                    if defaults is not None
                    and getattr(defaults, "default_temperature", None) is not None
                    else 0.0
                )
                self._resolved[logical] = resolve_neutral_profile(
                    suffix,
                    env,
                    default_temperature=default_temp,
                    max_temperature=1.0,
                    default_structured_mode="tool_use",
                    allowed_structured_modes=BEDROCK_STRUCTURED_MODES,
                    default_token_count_mode="utf8_upper_bound",
                    allowed_token_count_modes=BEDROCK_TOKEN_COUNT_MODES,
                    location=region,
                    env_prefix=self.env_prefix,
                )
        self._transport = BedrockConverseTransport(
            region=region,
            api_backend=self.api_backend,
            profile_name=env.get("AWS_PROFILE"),
            prompt_cache=_truthy(shared_env(env, self.env_prefix, "BEDROCK_PROMPT_CACHE")),
            client_factory=client_factory,
        )

    def profile(self, task: str) -> ProviderProfile:
        if task not in self._resolved:
            raise ValueError(f"Unknown model profile: {task}")
        return self._resolved[task]

    def describe(self, request) -> dict[str, Any]:
        settings = self.profile(request.profile)
        return {
            "profile": request.profile,
            "provider_version": _boto3_version(),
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
                    {"text": part["text"]}
                    if part["type"] == "text"
                    else {
                        "image": {
                            "format": _BEDROCK_IMAGE_FORMATS[part["mime_type"]],
                            "source": {
                                "bytes": base64.b64decode(part["data_b64"], validate=True)
                            },
                        }
                    }
                    for part in raw_parts
                ]
            payload, _ = self._transport.build_converse_request(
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
        return self._transport.count_tokens(
            payload,
            token_count_mode=settings.token_count_mode,
            timeout_seconds=request.timeout_seconds,
        )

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


def inspect_aws_bedrock(
    *,
    profiles: Mapping[str, str],
    environment: Mapping[str, str] | None = None,
    env_prefix: str = "MFI",
    profile_defaults: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Offline configuration check for aws_bedrock; zero network calls."""
    import importlib.util

    env = os.environ if environment is None else environment
    prefix = validate_env_prefix(env_prefix)
    defaults_map = dict(profile_defaults or {})
    try:
        region = validate_aws_region(env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or "")
        region_ok = True
    except ValueError:
        region = None
        region_ok = False
    sdk_installed = importlib.util.find_spec("boto3") is not None
    try:
        for logical, suffix in profiles.items():
            defaults = defaults_map.get(logical)
            default_temp = (
                min(1.0, float(defaults.default_temperature))
                if defaults is not None
                and getattr(defaults, "default_temperature", None) is not None
                else 0.0
            )
            resolve_neutral_profile(
                suffix,
                env,
                default_temperature=default_temp,
                max_temperature=1.0,
                default_structured_mode="tool_use",
                allowed_structured_modes=BEDROCK_STRUCTURED_MODES,
                default_token_count_mode="utf8_upper_bound",
                allowed_token_count_modes=BEDROCK_TOKEN_COUNT_MODES,
                location=region,
                env_prefix=prefix,
            )
        profiles_ok = True
    except ValueError:
        profiles_ok = False
    return {
        "api_backend": "aws_bedrock",
        "provider": "aws_bedrock",
        "ready": bool(region_ok and sdk_installed and profiles_ok),
        "checks": {
            "region_configured": region_ok,
            "sdk_installed": sdk_installed,
            "profiles_valid": profiles_ok,
        },
        "authentication_verified": False,
        "model_access_verified": False,
        "network_calls": 0,
    }
