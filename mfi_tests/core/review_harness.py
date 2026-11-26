"""Explicit test-only in-memory revision/command harness. NOT a P03 implementation.

No web route uses this. It proves pure command semantics and exact text handling,
not process restart, durable transactions, checkpoint reconciliation or dispatch.
"""

from datetime import UTC, datetime
from uuid import uuid4

from app.services.mfi_drafter.contracts import (
    command_hash,
    validate_action,
    validate_confirmation,
    validate_expected,
)
from app.services.mfi_drafter.schemas import ConfirmationEvent, TextRevision
from app.shared.documents.rich_text.codec import content_hash, projections


class ReviewHarness:
    def __init__(self, session, unit, evidence):
        self.session, self.unit, self.evidence = session, unit, evidence
        self.revisions = {}
        self.ledger = {}
        self.confirmations = []
        self.successor_intents = []

    def revision(self, document, origin="human_edit"):
        plain, markdown = projections(document)
        value = TextRevision(
            revision_id=uuid4(),
            unit_id=self.unit.unit_id,
            parent_revision_id=self.unit.working_revision_id,
            origin=origin,
            document=document,
            plain_text=plain,
            markdown=markdown,
            content_sha256=content_hash(document),
            created_at=datetime.now(UTC),
        )
        self.revisions[value.revision_id] = value
        return value

    def save(self, command):
        validate_expected(command, self.session, self.unit)
        validate_action("save", self.session, self.unit)
        value = self.revision(command.document)
        self.unit = self.unit.model_copy(
            update={"working_revision_id": value.revision_id, "revision": self.unit.revision + 1}
        )
        self.session = self.session.model_copy(update={"revision": self.session.revision + 1})
        return value

    def confirm(self, command):
        fingerprint = command_hash(command, action="confirm", target_id=self.unit.unit_id)
        if command.request_id in self.ledger:
            prior_hash, outcome = self.ledger[command.request_id]
            if fingerprint != prior_hash:
                raise ValueError("idempotency_conflict")
            return outcome
        validate_confirmation(
            command, self.session, self.unit, self.evidence, current_dependencies=()
        )
        value = self.revision(command.document)
        self.unit = self.unit.model_copy(
            update={
                "confirmed_revision_id": value.revision_id,
                "working_revision_id": value.revision_id,
                "revision": self.unit.revision + 1,
                "status": "confirmed",
            }
        )
        self.session = self.session.model_copy(update={"revision": self.session.revision + 1})
        event = ConfirmationEvent(
            confirmation_id=uuid4(),
            request_id=command.request_id,
            session_id=self.session.session_id,
            unit_id=self.unit.unit_id,
            revision_id=value.revision_id,
            content_sha256=value.content_sha256,
            session_revision=self.session.revision,
            evidence_version_id=self.evidence.evidence_version_id,
            dependencies=self.unit.dependencies,
            confirmed_at=datetime.now(UTC),
        )
        self.confirmations.append(event)
        self.successor_intents.append(uuid4())
        self.ledger[command.request_id] = (fingerprint, event)
        return event
