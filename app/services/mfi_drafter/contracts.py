"""Pure command/state validation. These functions do not persist or dispatch work."""

import hashlib
import json
from collections.abc import Sequence
from typing import Literal
from uuid import UUID

from app.services.mfi_drafter.schemas import (
    ApiError,
    Command,
    ConfirmUnit,
    EvidenceManifest,
    ReportSession,
    ReviewUnit,
    RevisionRef,
    SessionStatus,
    SourceDecision,
    UnitCommand,
    UnitStatus,
)
from app.shared.documents.rich_text.codec import has_prose, validate_citations

API_VERSION = "1"
DOMAIN_SCHEMA_VERSION = "1"
DOCUMENT_SCHEMA_VERSION = "1"


class ContractError(Exception):
    def __init__(self, status: int, error: ApiError):
        self.status, self.error = status, error
        super().__init__(error.message)


def conflict(code: str, message: str, session: ReportSession, unit: ReviewUnit | None = None):
    raise ContractError(
        409,
        ApiError(
            code=code,
            message=message,
            latest_session_revision=session.revision,
            latest_unit_revision=unit.revision if unit else None,
        ),
    )


def command_hash(command: Command, *, action: str, target_id: UUID | None) -> str:
    """Fingerprint the command body and route intent within the session ledger.

    Target is the unit or operation UUID when one is present in the route. The
    same body sent to a different target/action must never replay another result.
    """
    raw = json.dumps(
        {
            "api_version": API_VERSION,
            "action": action,
            "target_id": str(target_id) if target_id is not None else None,
            "body": command.model_dump(mode="json"),
        },
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(raw.encode()).hexdigest()


def validate_expected(
    command: Command, session: ReportSession, unit: ReviewUnit | None = None
) -> None:
    if command.expected_session_revision != session.revision:
        conflict(
            "stale_session_revision",
            "Reload the authoritative session before retrying this action",
            session,
            unit,
        )
    if isinstance(command, UnitCommand):
        if (
            unit is None
            or unit.session_id != session.session_id
            or unit.unit_id not in session.ordered_unit_ids
        ):
            conflict("unit_not_in_session", "Unit is outside this session", session, unit)
        if command.expected_unit_revision != unit.revision:
            conflict(
                "stale_unit_revision",
                "The working unit changed; preserve local text and reload its revision",
                session,
                unit,
            )


def validate_action(
    action: Literal["save", "confirm", "rewrite", "reopen"],
    session: ReportSession,
    unit: ReviewUnit,
) -> None:
    if session.active_operation_id is not None:
        conflict(
            "operation_in_progress",
            "Wait for the active operation before changing report text",
            session,
            unit,
        )
    if action == "reopen":
        if (
            session.status
            not in {
                SessionStatus.REVIEW,
                SessionStatus.NEEDS_REVIEW,
                SessionStatus.COMPLETED,
                SessionStatus.QUEUE_COMPLETE,
            }
            or unit.status != UnitStatus.CONFIRMED
        ):
            conflict(
                "invalid_transition",
                "Reopen requires a confirmed unit at a review boundary or completed report",
                session,
                unit,
            )
        return
    if (
        session.status not in {SessionStatus.REVIEW, SessionStatus.NEEDS_REVIEW}
        or unit.status not in {UnitStatus.REVIEW, UnitStatus.NEEDS_REVIEW}
        or session.active_unit_id != unit.unit_id
    ):
        conflict(
            "invalid_transition",
            "Only the active review unit can be edited, confirmed or rewritten",
            session,
            unit,
        )


def validate_confirmation(
    command: ConfirmUnit,
    session: ReportSession,
    unit: ReviewUnit,
    evidence: EvidenceManifest,
    *,
    current_dependencies: tuple[RevisionRef, ...],
) -> None:
    """The caller supplies dependencies read from domain authority in its transaction."""
    validate_expected(command, session, unit)
    validate_action("confirm", session, unit)
    if (
        command.expected_evidence_version_id != evidence.evidence_version_id
        or unit.evidence_version_id != evidence.evidence_version_id
        or session.evidence_version_id != evidence.evidence_version_id
        or evidence.session_id != session.session_id
    ):
        conflict(
            "stale_evidence", "Confirmation must use the session's frozen evidence", session, unit
        )
    if command.dependencies != unit.dependencies or unit.dependencies != current_dependencies:
        conflict(
            "stale_dependencies",
            "Review the current narrative dependencies before confirming",
            session,
            unit,
        )
    if not has_prose(command.document):
        raise ContractError(
            422,
            ApiError(
                code="empty_content",
                message="Confirmation requires nonempty prose",
                request_id=command.request_id,
            ),
        )
    try:
        validate_citations(command.document, evidence.citations)
    except ValueError as error:
        raise ContractError(
            422,
            ApiError(code="invalid_citation", message=str(error), request_id=command.request_id),
        ) from error


def validate_source_decision(command: SourceDecision, session: ReportSession, outcomes) -> None:
    validate_expected(command, session)
    if session.status != SessionStatus.CONTEXT_DECISION or session.active_operation_id:
        conflict(
            "invalid_transition",
            "Source decisions are accepted only at the source failure pause",
            session,
        )
    failures = {(o.outcome_id, o.revision) for o in outcomes if o.status == "failed"}
    submitted = {(s.outcome_id, s.revision) for s in command.failed_sources}
    if not failures or failures != submitted or len(submitted) != len(command.failed_sources):
        conflict(
            "stale_source_outcomes",
            "Acknowledge exactly the current failed source versions",
            session,
        )


def validate_unit_plan(units: Sequence[ReviewUnit]) -> None:
    ordered = sorted(units, key=lambda unit: unit.drafting_position)
    if (
        not ordered
        or len({u.unit_id for u in ordered}) != len(ordered)
        or [u.drafting_position for u in ordered] != list(range(len(ordered)))
        or len({u.document_position for u in ordered}) != len(ordered)
    ):
        raise ValueError(
            "Queue identities and positions must be unique and drafting positions contiguous"
        )
    kinds = [u.kind for u in ordered]
    if (
        kinds[-2:] != ["country_context", "executive_summary"]
        or kinds.count("country_context") != 1
        or kinds.count("executive_summary") != 1
    ):
        raise ValueError("Country context and executive summary must be separate final units")
    rank = {"dimension": 0, "market": 1, "country_context": 2, "executive_summary": 3}
    if [rank[k] for k in kinds] != sorted(rank[k] for k in kinds):
        raise ValueError("Draft dimensions, selected markets, country context, then summary")


def validate_completion(units: Sequence[ReviewUnit]) -> None:
    validate_unit_plan(units)
    if any(u.status != UnitStatus.CONFIRMED or u.invalidation_reasons for u in units):
        raise ValueError("Every required unit must have a current confirmation before assembly")
    body = {u.unit_id: u.confirmed_revision_id for u in units if u.kind != "executive_summary"}
    summary = next(u for u in units if u.kind == "executive_summary")
    if {d.unit_id: d.revision_id for d in summary.dependencies} != body:
        raise ValueError("Summary must reference the exact current confirmed body")


SESSION_TRANSITIONS = {
    (SessionStatus.PREPARING, "source_failed"): SessionStatus.CONTEXT_DECISION,
    (SessionStatus.CONTEXT_DECISION, "retry_failed"): SessionStatus.PREPARING,
    (SessionStatus.CONTEXT_DECISION, "continue_available"): SessionStatus.PREPARING,
    (SessionStatus.PREPARING, "prepared"): SessionStatus.DRAFTING,
    (SessionStatus.DRAFTING, "candidate_saved"): SessionStatus.REVIEW,
    (SessionStatus.REVIEW, "save"): SessionStatus.REVIEW,
    (SessionStatus.NEEDS_REVIEW, "save"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.REVIEW, "rewrite"): SessionStatus.DRAFTING,
    (SessionStatus.NEEDS_REVIEW, "rewrite"): SessionStatus.DRAFTING,
    (SessionStatus.REVIEW, "confirmed_next"): SessionStatus.DRAFTING,
    (SessionStatus.NEEDS_REVIEW, "confirmed_next"): SessionStatus.DRAFTING,
    (SessionStatus.REVIEW, "confirmed_affected"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.NEEDS_REVIEW, "confirmed_affected"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.REVIEW, "all_confirmed"): SessionStatus.ASSEMBLING,
    (SessionStatus.NEEDS_REVIEW, "all_confirmed"): SessionStatus.ASSEMBLING,
    (SessionStatus.ASSEMBLING, "assembled"): SessionStatus.COMPLETED,
    (SessionStatus.COMPLETED, "reopen"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.REVIEW, "reopen"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.NEEDS_REVIEW, "reopen"): SessionStatus.NEEDS_REVIEW,
}
for status in (SessionStatus.PREPARING, SessionStatus.DRAFTING, SessionStatus.ASSEMBLING):
    SESSION_TRANSITIONS[status, "failed"] = SessionStatus.FAILED

UNIT_TRANSITIONS = {
    (UnitStatus.PENDING, "draft"): UnitStatus.DRAFTING,
    (UnitStatus.DRAFTING, "candidate_saved"): UnitStatus.REVIEW,
    (UnitStatus.REVIEW, "save"): UnitStatus.REVIEW,
    (UnitStatus.NEEDS_REVIEW, "save"): UnitStatus.NEEDS_REVIEW,
    (UnitStatus.REVIEW, "confirm"): UnitStatus.CONFIRMED,
    (UnitStatus.NEEDS_REVIEW, "confirm"): UnitStatus.CONFIRMED,
    (UnitStatus.REVIEW, "rewrite"): UnitStatus.DRAFTING,
    (UnitStatus.NEEDS_REVIEW, "rewrite"): UnitStatus.DRAFTING,
    (UnitStatus.CONFIRMED, "reopen"): UnitStatus.REVIEW,
    (UnitStatus.CONFIRMED, "dependency_changed"): UnitStatus.NEEDS_REVIEW,
    (UnitStatus.REVIEW, "dependency_changed"): UnitStatus.NEEDS_REVIEW,
    (UnitStatus.DRAFTING, "failed"): UnitStatus.FAILED,
    (UnitStatus.FAILED, "retry"): UnitStatus.DRAFTING,
    (UnitStatus.FAILED, "return_to_saved_review"): UnitStatus.REVIEW,
}


def transition_session(
    status: SessionStatus,
    event: str,
    *,
    evidence_ready=False,
    completion_valid=False,
    retry_target: SessionStatus | None = None,
) -> SessionStatus:
    if (
        event == "retry"
        and status == SessionStatus.FAILED
        and retry_target
        in {SessionStatus.PREPARING, SessionStatus.DRAFTING, SessionStatus.ASSEMBLING}
    ):
        return retry_target
    if event == "return_to_saved_review" and status == SessionStatus.FAILED:
        return SessionStatus.REVIEW
    if event == "prepared" and not evidence_ready:
        raise ValueError("Frozen ready evidence is required before drafting")
    if event == "all_confirmed" and not completion_valid:
        raise ValueError("Current complete confirmation vector is required")
    try:
        return SESSION_TRANSITIONS[status, event]
    except KeyError as error:
        raise ValueError(f"Invalid session transition: {status} / {event}") from error


def transition_unit(status: UnitStatus, event: str) -> UnitStatus:
    try:
        return UNIT_TRANSITIONS[status, event]
    except KeyError as error:
        raise ValueError(f"Invalid unit transition: {status} / {event}") from error
