"""Closed MFI model request contract and logical-to-technical profile mapping."""

from typing import Literal

from pydantic import Field, JsonValue

from app.shared.types import Record

MODEL_PROFILES = {"mfi_draft": "DRAFT", "mfi_rewrite": "REWRITE"}


class ModelRequest(Record):
    profile: Literal["mfi_draft", "mfi_rewrite"]
    instructions: str
    input_text: str
    response_schema: dict[str, JsonValue]
    max_output_tokens: int = Field(gt=0)
    timeout_seconds: int = Field(gt=0)
