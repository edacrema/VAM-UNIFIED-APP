"""Structured telemetry port, independent of dispatch and storage."""

import json
import logging
from typing import Protocol

from pydantic import JsonValue


class Telemetry(Protocol):
    def emit(self, event: str, fields: dict[str, JsonValue]) -> None:
        """Structured non-secret metadata, no source or prompt bodies by default."""
        ...


def emit(exporter, event, *, level=logging.INFO, logger_name: str = "mfi.execution", **fields):
    """Best effort, metadata allowlist; telemetry never changes command outcomes."""
    allowed = {
        "service",
        "operation_id",
        "session_id",
        "status",
        "attempt",
        "reason",
        "duration_ms",
        "oldest_seconds",
        "pending",
    }
    safe = {k: v for k, v in fields.items() if k in allowed}
    try:
        logging.getLogger(logger_name).log(level, json.dumps({"event": event, **safe}))
        if exporter is not None:
            exporter.emit(event, safe)
    except Exception:
        pass
