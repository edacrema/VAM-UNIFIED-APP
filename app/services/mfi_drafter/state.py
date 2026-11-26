"""Authoritative state schemas for the versioned MFI graphs."""

from typing import TypedDict


class PreparationState(TypedDict):
    session_id: str
    decision: str


class DraftState(TypedDict, total=False):
    session_id: str
    unit_id: str | None
    resume: dict
