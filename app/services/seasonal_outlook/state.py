"""Thin routing-only LangGraph state dictionaries; domain truth lives in Repository + ArtifactStore."""

from __future__ import annotations

from typing import Any, TypedDict


class PreparationState(TypedDict, total=False):
    session_id: str
    latest_version: int
    decision: str | None
    resume: dict[str, Any] | None


class DraftState(TypedDict, total=False):
    session_id: str
    unit_id: str | None
    prompt_ready: bool
    draft_ready: bool
    resume: dict[str, Any] | None
