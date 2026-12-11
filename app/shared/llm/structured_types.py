"""Neutral structured model capabilities; product profiles are supplied explicitly."""

import base64
import hashlib
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Protocol

from pydantic import Field, JsonValue, model_validator

from app.shared.types import Record


class TextContentPart(Record):
    type: Literal["text"] = "text"
    text: str = Field(min_length=1)


class ImageContentPart(Record):
    type: Literal["image"] = "image"
    mime_type: Literal["image/png", "image/jpeg", "image/webp"]
    data_b64: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[0-9a-fA-F]{64}$")

    @model_validator(mode="after")
    def verify_image_digest(self) -> "ImageContentPart":
        try:
            decoded = base64.b64decode(self.data_b64, validate=True)
        except Exception as exc:  # noqa: BLE001
            raise ValueError("ImageContentPart.data_b64 must be valid base64") from exc
        if not decoded:
            raise ValueError("ImageContentPart.data_b64 must not decode to empty bytes")
        digest = hashlib.sha256(decoded).hexdigest()
        if digest != self.sha256.lower():
            raise ValueError(
                f"ImageContentPart sha256 mismatch: expected {self.sha256.lower()}, got {digest}"
            )
        return self


ContentPart = Annotated[TextContentPart | ImageContentPart, Field(discriminator="type")]


@dataclass(frozen=True)
class ModelProfileDefaults:
    default_model: str | None = None
    default_temperature: float | None = None
    default_thinking_level: Literal["low", "medium", "high"] | None = None
    include_thoughts: bool | None = None
    media_resolution: str | None = None
    schema_projection: Literal["vertex_subset_v3", "seasonal_vertex_v1"] = "vertex_subset_v3"


def extract_request_parts(request: Any) -> list[dict[str, str]] | None:
    """Return validated multimodal parts as plain dicts when present on `request`, else None."""
    raw = getattr(request, "parts", None)
    if not raw:
        return None
    normalized: list[dict[str, str]] = []
    for item in raw:
        if isinstance(item, (TextContentPart, ImageContentPart)):
            normalized.append(item.model_dump(mode="json"))
        elif isinstance(item, dict):
            part_type = item.get("type")
            if part_type == "text":
                normalized.append(TextContentPart.model_validate(item).model_dump(mode="json"))
            elif part_type == "image":
                normalized.append(ImageContentPart.model_validate(item).model_dump(mode="json"))
            else:
                raise ValueError(f"Unsupported multimodal content part type: {part_type!r}")
        else:
            raise ValueError(f"Unsupported multimodal content part: {type(item).__name__}")
    return normalized or None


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
