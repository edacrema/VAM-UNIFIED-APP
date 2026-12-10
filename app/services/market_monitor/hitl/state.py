"""Authoritative state schemas for the versioned HITL Market Bulletin graphs."""

from __future__ import annotations

from typing import TypedDict


class PreparationState(TypedDict, total=False):
    session_id: str
    decision: str


class DraftState(TypedDict, total=False):
    session_id: str
    unit_id: str | None
    resume: dict
