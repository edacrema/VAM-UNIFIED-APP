"""Neutral structured model capabilities; product profiles are supplied explicitly."""

from typing import Protocol

from pydantic import Field, JsonValue

from app.shared.types import Record


class StructuredRequest(Protocol):
    """Shape consumed by providers; product request models own validation."""

    profile: str
    instructions: str
    input_text: str
    response_schema: dict[str, JsonValue]
    max_output_tokens: int
    timeout_seconds: int

    def model_dump(self, *, mode: str = "python") -> dict[str, JsonValue]: ...


class ModelResponse(Record):
    text: str
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    finish_reason: str
    raw_finish_reason: str | None = None
    latency_ms: int = Field(ge=0)


class ModelProvider(Protocol):
    def describe(self, request: StructuredRequest) -> dict[str, JsonValue]:
        """Non-secret effective settings; honor timeout and disable SDK retries."""
        ...

    def count_tokens(self, request: StructuredRequest) -> int: ...
    def generate(self, request: StructuredRequest) -> ModelResponse: ...
