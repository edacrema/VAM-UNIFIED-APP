"""Closed, value-free diagnostics: no provider messages, URLs, headers or bodies."""

from typing import Annotated, Literal

from pydantic import Field

from app.shared.types import Record

BackendSlug = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{1,63}$")]
ProviderStatusSlug = Annotated[str, Field(pattern=r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")]


class ModelFailureDiagnostic(Record):
    api_backend: BackendSlug
    phase: Literal["configuration", "count", "generate"]
    category: Literal[
        "configuration",
        "authorization",
        "model_unavailable",
        "request_rejected",
        "quota",
        "timeout",
        "transport",
        "invalid_response",
    ]
    outcome: Literal["not_sent", "rejected", "unknown", "received"]
    http_status: int | None = Field(default=None, ge=100, le=599)
    provider_status: ProviderStatusSlug | None = None
