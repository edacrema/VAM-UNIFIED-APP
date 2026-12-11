"""Neutral model profiles, sampling defaults, and multimodal request contract for Seasonal Outlook."""

from __future__ import annotations

from typing import Any

from pydantic import Field, JsonValue

from app.shared.llm.structured_types import ContentPart, ModelProfileDefaults
from app.shared.types import Record

VISION_MAX_OUTPUT_TOKENS = 32768
REPORT_MAX_OUTPUT_TOKENS = 65536

DEFAULT_TIMEOUT_SECONDS = 600
ALLOWED_TIMEOUT_SECONDS: tuple[int, ...] = (600, 1200, 1800)
LEASE_MARGIN_SECONDS = 60

# Packaged Cloud Run / Cloud Tasks 30-minute ceiling envelope:
# delivery_budget (1750s) < host_timeout (1785s) < task_dispatch_deadline (1800s) < lease (1860s).
# Multi-stage chains exceeding 30 minutes resume idempotently from persisted `stage_receipts`.
DELIVERY_BUDGET_SECONDS = 1750
HOST_TIMEOUT_SECONDS = 1785
TASK_DISPATCH_DEADLINE_SECONDS = 1800
DEFAULT_LEASE_SECONDS = 1860

MODEL_PROFILES: dict[str, str] = {
    "so_vision": "VISION",
    "so_report": "REPORT",
    "so_rewrite": "REWRITE",
}

MODEL_PROFILE_DEFAULTS: dict[str, ModelProfileDefaults] = {
    "so_vision": ModelProfileDefaults(
        default_model="gemini-3.1-pro-preview",
        default_temperature=1.0,
        default_thinking_level="high",
        include_thoughts=False,
        media_resolution="MEDIA_RESOLUTION_HIGH",
        schema_projection="seasonal_vertex_v1",
    ),
    "so_report": ModelProfileDefaults(
        default_model="gemini-3.1-pro-preview",
        default_temperature=1.0,
        default_thinking_level="high",
        include_thoughts=False,
        media_resolution=None,
        schema_projection="seasonal_vertex_v1",
    ),
    "so_rewrite": ModelProfileDefaults(
        default_model="gemini-3.1-pro-preview",
        default_temperature=1.0,
        default_thinking_level="high",
        include_thoughts=False,
        media_resolution=None,
        schema_projection="vertex_subset_v3",
    ),
}


def lease_seconds_for_operation(stage_count: int, timeout_seconds: int) -> int:
    if timeout_seconds not in ALLOWED_TIMEOUT_SECONDS:
        raise ValueError(
            f"Unsupported Seasonal timeout_seconds {timeout_seconds}; allowed: {ALLOWED_TIMEOUT_SECONDS}"
        )
    desired = max(1, stage_count) * timeout_seconds + LEASE_MARGIN_SECONDS
    return min(DEFAULT_LEASE_SECONDS, desired)


class SeasonalModelRequest(Record):
    """Cloud-neutral structured request supporting interleaved multimodal map parts."""

    profile: str
    stage: str
    instructions: str = Field(min_length=1)
    input_text: str = Field(min_length=1)
    parts: tuple[ContentPart, ...] | None = None
    response_schema: dict[str, JsonValue]
    max_output_tokens: int = Field(gt=0)
    timeout_seconds: int = Field(gt=0)

    def audit_envelope(self, *, metadata: dict[str, Any] | None = None) -> dict[str, Any]:
        """Return size-bounded audit payload without duplicating multi-MB base64 map bytes."""
        part_summaries = None
        if self.parts is not None:
            part_summaries = [
                {"type": "text", "text": p.text}
                if p.type == "text"
                else {
                    "type": "image",
                    "mime_type": p.mime_type,
                    "sha256": p.sha256,
                    "base64_length": len(p.data_b64),
                }
                for p in self.parts
            ]
        return {
            "profile": self.profile,
            "stage": self.stage,
            "instructions": self.instructions,
            "input_text": self.input_text,
            "parts_summary": part_summaries,
            "response_schema": self.response_schema,
            "max_output_tokens": self.max_output_tokens,
            "timeout_seconds": self.timeout_seconds,
            **(metadata or {}),
        }
