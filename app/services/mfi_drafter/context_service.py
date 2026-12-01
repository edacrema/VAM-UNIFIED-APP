"""Canonical JSON digest helper and integrated-drafting context status read."""

import hashlib
import json

from app.services.mfi_drafter.context_schemas import ContextStatus, PublicContextStatus
from app.shared.persistence.ports import StorageConflict


def digest(value):
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def read_context(deps, session_id):
    if deps.repository.read("sessions", session_id) is None:
        raise StorageConflict("record_not_found")
    return ContextStatus.model_validate(
        deps.repository.read("context_status", session_id) or {"session_id": str(session_id)}
    )


def read_public_context(deps, session_id) -> PublicContextStatus:
    status = read_context(deps, session_id)
    return PublicContextStatus(
        session_id=status.session_id,
        revision=status.revision,
        status=status.status,
        failure_code=status.failure_code,
    )
