"""SDK-only call implementation. Executed solely in the isolated interpreter."""

import asyncio
import importlib.metadata
import json
import logging
import sys
import time

import httpx
from google.genai import types


def failure(error, backend, phase, sent):
    code = getattr(error, "code", None)
    code = code if type(code) is int and 100 <= code <= 599 else None
    status = getattr(error, "status", None)
    allowed = {
        "INVALID_ARGUMENT",
        "UNAUTHENTICATED",
        "PERMISSION_DENIED",
        "NOT_FOUND",
        "RESOURCE_EXHAUSTED",
        "DEADLINE_EXCEEDED",
        "INTERNAL",
        "UNAVAILABLE",
        "UNKNOWN",
    }
    status = status if isinstance(status, str) and status in allowed else None
    if code in (401, 403):
        category, normalized = "authorization", "model_authorization_failed"
    elif code == 404:
        category, normalized = "model_unavailable", "model_unavailable"
    elif code == 429:
        category, normalized = "quota", "model_quota_exceeded"
    elif code in (408, 504) or isinstance(error, (TimeoutError, httpx.TimeoutException)):
        category, normalized = "timeout", "model_timeout"
    elif code is not None and code >= 500 or isinstance(error, httpx.TransportError):
        category, normalized = "transport", "model_transport_failed"
    elif code is not None and 400 <= code < 500:
        category, normalized = "request_rejected", "model_configuration_failed"
    else:
        category, normalized = "configuration", "model_configuration_failed"
    outcome = (
        "not_sent"
        if not sent
        else "rejected"
        if code and 400 <= code < 500 and code != 408
        else "unknown"
    )
    return {
        "failure": normalized,
        "retryable": category in {"transport", "timeout"},
        "diagnostic": {
            "api_backend": backend,
            "phase": phase,
            "category": category,
            "outcome": outcome,
            "http_status": code,
            "provider_status": status,
        },
    }


async def invoke(payload, create_client, schema_config, count_envelope, backend):
    phase, sent, client = "configuration", False, None
    try:
        request = payload["request"]
        options = types.HttpOptions(
            timeout=request["timeout_seconds"] * 1000,
            retry_options=types.HttpRetryOptions(attempts=1),
            client_args={"trust_env": False},
            async_client_args={"trust_env": False},
        )
        # Validate/project before client creation and before any request is sent.
        serialized = count_envelope(request)
        config = types.GenerateContentConfig(
            system_instruction=request["instructions"],
            temperature=payload["temperature"],
            thinking_config=types.ThinkingConfig(thinking_level=payload["thinking_level"].upper()),
            max_output_tokens=request["max_output_tokens"],
            candidate_count=1,
            response_mime_type="application/json",
            **schema_config(request["response_schema"]),
            http_options=options,
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
        )
        client = create_client(payload, options)
        phase = payload["mode"]
        sent = True  # Once dispatched, a transport failure may have reached the service.
        if phase == "count":
            response = await client.aio.models.count_tokens(
                model=payload["model"],
                contents=serialized,
                config=types.CountTokensConfig(http_options=options),
            )
            return {"tokens": response.total_tokens}
        started = time.monotonic()
        response = await client.aio.models.generate_content(
            model=payload["model"],
            contents=request["input_text"],
            config=config,
        )
        usage = response.usage_metadata
        candidates = response.candidates or []
        reason = candidates[0].finish_reason if candidates else "missing_candidate"
        feedback = response.prompt_feedback
        if not candidates and feedback and feedback.block_reason:
            reason = "SAFETY"
        return {
            "schema_version": "1",
            "text": response.text or "",
            "finish_reason": getattr(reason, "value", str(reason)),
            "input_tokens": usage.prompt_token_count if usage else None,
            "output_tokens": (usage.candidates_token_count or 0) + (usage.thoughts_token_count or 0)
            if usage
            else None,
            "latency_ms": int((time.monotonic() - started) * 1000),
        }
    except Exception as error:
        return failure(error, backend, phase, sent)
    finally:
        if client is not None:
            # Closing failures must not replace a received result or leak raw errors.
            try:
                await client.aio.aclose()
            except Exception:
                pass
            finally:
                try:
                    client.close()
                except Exception:
                    pass


def main(create_client, schema_config, count_envelope, backend):
    logging.disable(logging.CRITICAL)
    try:
        payload = json.load(sys.stdin)
        if payload["mode"] == "describe":
            output = {"version": importlib.metadata.version("google-genai")}
        else:
            output = asyncio.run(
                invoke(payload, create_client, schema_config, count_envelope, backend)
            )
    except Exception as error:
        output = failure(error, backend, "configuration", False)
    print(json.dumps(output, ensure_ascii=False))
