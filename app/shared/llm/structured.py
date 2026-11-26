"""Single-call neutral boundary. Adapters must honor timeouts and disable SDK retries."""

import json

from app.shared.llm.diagnostics import ModelFailureDiagnostic
from app.shared.llm.structured_types import ModelResponse

COMPLETE_FINISH_REASONS = frozenset({"stop", "STOP", "completed", "end_turn"})


def is_complete_finish_reason(reason: str | None) -> bool:
    return reason in COMPLETE_FINISH_REASONS


class ModelFailure(RuntimeError):
    def __init__(self, code, *, retryable=False, diagnostic=None):
        self.code, self.retryable = code, retryable
        self.diagnostic = (
            ModelFailureDiagnostic.model_validate(diagnostic).model_dump(mode="json")
            if diagnostic is not None
            else None
        )
        super().__init__(code)


def serialized_request(request):
    return json.dumps(
        request.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


def request_size(request):
    # UTF-8 bytes provide a conservative token upper bound, including the entire
    # instructions/input/schema envelope. Provider count can only tighten it.
    serialized = serialized_request(request)
    return len(serialized), len(serialized.encode("utf-8"))


def count(provider, request):
    try:
        tokens = provider.count_tokens(request)
        if not isinstance(tokens, int) or isinstance(tokens, bool) or tokens < 0:
            raise ModelFailure("model_configuration_failed")
        return tokens
    except ModelFailure:
        raise
    except Exception as exc:
        raise ModelFailure("model_configuration_failed") from exc


def describe(provider, request):
    try:
        return provider.describe(request)
    except ModelFailure:
        raise
    except Exception as exc:
        raise ModelFailure("model_configuration_failed") from exc


def generate(provider, request):
    if provider is None:
        raise ModelFailure("model_unavailable")
    try:
        return ModelResponse.model_validate(provider.generate(request))
    except ModelFailure:
        raise
    except TimeoutError as exc:
        raise ModelFailure("model_timeout", retryable=True) from exc
    except Exception as exc:
        raise ModelFailure("model_transport_failed") from exc
