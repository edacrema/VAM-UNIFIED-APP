"""Closed Market Bulletin HITL model request contract and logical-to-technical profile mapping."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, JsonValue

from app.shared.types import Record

MODEL_PROFILES: dict[str, str] = {
    "mb_draft": "DRAFT",
    "mb_rewrite": "REWRITE",
}


class ModelRequest(Record):
    profile: Literal["mb_draft", "mb_rewrite"]
    instructions: str
    input_text: str
    response_schema: dict[str, JsonValue]
    max_output_tokens: int = Field(gt=0)
    timeout_seconds: int = Field(gt=0)
