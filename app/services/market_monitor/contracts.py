"""Pure command/state/plan validation for HITL Market Bulletin (no I/O or dispatch)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from typing import Any, Literal, NoReturn
from uuid import UUID

from pydantic import BaseModel

from app.services.market_monitor.schemas import (
    CANONICAL_MODULE_ORDER,
    ApiError,
    Command,
    ConfirmUnitCommand,
    EvidenceManifest,
    PlannedUnitDescriptor,
    ReportSession,
    ReviewUnit,
    RevisionRef,
    SessionStatus,
    SourceDecisionCommand,
    SourceOutcome,
    UnitCommand,
    UnitStatus,
)
from app.shared.documents.rich_text.codec import has_prose, validate_citations
from app.shared.documents.rich_text.schema import SourceCitation
from app.shared.documents.rich_text.warnings import (
    find_insert_graph_tokens,
    find_raw_citation_markers,
)

API_VERSION = "1"
DOMAIN_SCHEMA_VERSION = "1"
DOCUMENT_SCHEMA_VERSION = "1"


class ContractError(Exception):
    """Structured domain contract error carrying HTTP status and `ApiError` envelope."""

    def __init__(
        self,
        status: int,
        error: ApiError,
        *,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.status = int(status)
        self.error = error
        self.details = dict(details or {})
        super().__init__(error.message)


def conflict(
    code: str,
    message: str,
    session: ReportSession,
    unit: ReviewUnit | None = None,
) -> NoReturn:
    """Raise a 409 `ContractError` carrying the authoritative session/unit revision."""
    raise ContractError(
        409,
        ApiError(
            code=code,
            message=message,
            latest_session_revision=session.revision,
            latest_unit_revision=unit.revision if unit is not None else None,
        ),
    )


def command_hash(
    command: BaseModel,
    *,
    action: str,
    target_id: UUID | None,
) -> str:
    """Fingerprint command body and route intent within the repository ledger."""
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
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def validate_expected(
    command: Command,
    session: ReportSession,
    unit: ReviewUnit | None = None,
) -> None:
    if command.expected_session_revision != session.revision:
        conflict(
            "stale_session_revision",
            "Reload the authoritative session before retrying this action.",
            session,
            unit,
        )
    if isinstance(command, UnitCommand):
        if (
            unit is None
            or unit.session_id != session.session_id
            or unit.unit_id not in session.ordered_unit_ids
        ):
            conflict("unit_not_in_session", "Unit is outside this session.", session, unit)
        if command.expected_unit_revision != unit.revision:
            conflict(
                "stale_unit_revision",
                "The working unit changed; preserve local text and reload its revision.",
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
            "Wait for the active operation before changing report text.",
            session,
            unit,
        )
    if action == "reopen":
        if (
            session.status
            not in {
                SessionStatus.REVIEW,
                SessionStatus.NEEDS_REVIEW,
                SessionStatus.QUEUE_COMPLETE,
                SessionStatus.COMPLETED,
            }
            or unit.status != UnitStatus.CONFIRMED
        ):
            conflict(
                "invalid_transition",
                "Reopen requires a confirmed unit at a review boundary or completed report.",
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
            "Only the active review unit can be edited, confirmed, or rewritten.",
            session,
            unit,
        )


def validate_confirmation(
    command: ConfirmUnitCommand,
    session: ReportSession,
    unit: ReviewUnit,
    evidence: EvidenceManifest,
    *,
    current_dependencies: tuple[RevisionRef, ...],
    allowed_citations: tuple[SourceCitation, ...] | None = None,
) -> None:
    """Validate confirmation or review submission against frozen evidence and current dependencies."""
    validate_expected(command, session, unit)
    validate_action("confirm", session, unit)
    if (
        command.expected_evidence_version_id != evidence.evidence_version_id
        or unit.evidence_version_id != evidence.evidence_version_id
        or session.evidence_version_id != evidence.evidence_version_id
        or evidence.session_id != session.session_id
    ):
        conflict(
            "stale_evidence",
            "Confirmation must use the session's frozen evidence.",
            session,
            unit,
        )
    if command.dependencies != unit.dependencies or unit.dependencies != current_dependencies:
        conflict(
            "stale_dependencies",
            "Review the current narrative dependencies before confirming.",
            session,
            unit,
        )
    if not has_prose(command.document):
        raise ContractError(
            422,
            ApiError(
                code="empty_content",
                message="Confirmation requires nonempty prose.",
                request_id=command.request_id,
            ),
        )
    graph_placeholders = find_insert_graph_tokens(command.document)
    if graph_placeholders:
        raise ContractError(
            422,
            ApiError(
                code="invalid_confirmation_content",
                message=(
                    "Remove literal [INSERT GRAPH: ...] placeholders before confirming; "
                    "charts are placed automatically during assembly."
                ),
                request_id=command.request_id,
            ),
        )
    raw_markers = find_raw_citation_markers(command.document)
    if raw_markers:
        raise ContractError(
            422,
            ApiError(
                code="invalid_confirmation_content",
                message=(
                    "Remove literal textual citation markers such as [S#] or [@source:...] "
                    "before confirming; insert structured citations from the Evidence panel."
                ),
                request_id=command.request_id,
            ),
        )
    permitted_citations = (
        allowed_citations if allowed_citations is not None else evidence.citations
    )
    try:
        validate_citations(command.document, permitted_citations)
    except ValueError as error:
        raise ContractError(
            422,
            ApiError(
                code="invalid_citation",
                message=str(error),
                request_id=command.request_id,
            ),
        ) from error


def validate_source_decision(
    command: SourceDecisionCommand,
    session: ReportSession,
    outcomes: Sequence[SourceOutcome],
) -> None:
    validate_expected(command, session)
    if session.status != SessionStatus.CONTEXT_DECISION or session.active_operation_id is not None:
        conflict(
            "invalid_transition",
            "Source decisions are accepted only while paused at a source failure decision.",
            session,
        )
    failures = {(o.outcome_id, o.revision) for o in outcomes if o.status == "failed"}
    submitted = {(s.outcome_id, s.revision) for s in command.failed_sources}
    if not failures or failures != submitted or len(submitted) != len(command.failed_sources):
        conflict(
            "stale_source_outcomes",
            "Acknowledge exactly the current failed source outcome versions.",
            session,
        )


def validate_unit_plan(
    units: Sequence[PlannedUnitDescriptor | ReviewUnit],
) -> None:
    """Enforce bottom-up Market Bulletin drafting order and final document order.

    Drafting order (`drafting_position = 0..N-1`):
      0: `commodity_analysis`
      1: `regional_highlights`
      2..k+1: 0..4 eligible optional modules in canonical order
      N-2: `market_overview`
      N-1: `highlights`

    Final document order (`document_position = 0..N-1`):
      0: `highlights`
      1: `market_overview`
      2: `commodity_analysis`
      3: `regional_highlights`
      4..k+3: eligible optional modules in canonical order
    """
    ordered = sorted(units, key=lambda unit: unit.drafting_position)
    count = len(ordered)
    if count < 4:
        raise ValueError("Market Bulletin requires at least the four core sections")
    if [u.drafting_position for u in ordered] != list(range(count)):
        raise ValueError("Drafting positions must be contiguous 0..N-1")
    doc_positions = [u.document_position for u in ordered]
    if sorted(doc_positions) != list(range(count)):
        raise ValueError("Document positions must be unique and contiguous 0..N-1")

    unit_ids = [u.unit_id for u in ordered if u.unit_id is not None]
    if unit_ids and (len(unit_ids) != count or len(set(unit_ids)) != count):
        raise ValueError("All planned units must have distinct unit_ids when assigned")
    section_ids = [u.section_id for u in ordered]
    if len(set(section_ids)) != count:
        raise ValueError("Section IDs must be unique across the unit plan")

    kinds = [u.kind for u in ordered]
    if kinds[0] != "commodity_analysis" or kinds[1] != "regional_highlights":
        raise ValueError(
            "Drafting must start with commodity_analysis (0) then regional_highlights (1)"
        )
    if kinds[-2:] != ["market_overview", "highlights"]:
        raise ValueError(
            "Drafting must end with market_overview (N-2) then highlights (N-1)"
        )

    middle = kinds[2:-2]
    module_rank = {mod: idx for idx, mod in enumerate(CANONICAL_MODULE_ORDER)}
    if any(kind not in module_rank for kind in middle):
        raise ValueError("Only eligible optional modules may appear between core units")
    if len(set(middle)) != len(middle):
        raise ValueError("Each optional module may appear at most once")
    if [module_rank[k] for k in middle] != sorted(module_rank[k] for k in middle):
        raise ValueError("Optional modules must follow canonical module order")

    by_kind = {u.kind: u for u in ordered}
    if (
        by_kind["highlights"].document_position != 0
        or by_kind["market_overview"].document_position != 1
        or by_kind["commodity_analysis"].document_position != 2
        or by_kind["regional_highlights"].document_position != 3
    ):
        raise ValueError(
            "Core sections must map to document positions: highlights=0, "
            "market_overview=1, commodity_analysis=2, regional_highlights=3"
        )
    for idx, mod_kind in enumerate(middle, start=4):
        if by_kind[mod_kind].document_position != idx:
            raise ValueError(
                f"Optional module {mod_kind!r} must have document_position={idx}"
            )


def validate_completion(units: Sequence[ReviewUnit]) -> None:
    """Verify every section is confirmed without invalidation and synthesis sections match exact upstream vectors."""
    validate_unit_plan(units)
    ordered = sorted(units, key=lambda unit: unit.drafting_position)
    if any(
        u.status != UnitStatus.CONFIRMED
        or bool(u.invalidation_reasons)
        or u.summary_refresh_required
        or u.confirmed_revision_id is None
        for u in ordered
    ):
        raise ValueError(
            "Every required unit must have a current confirmation before completion"
        )

    analytical_units = [
        u for u in ordered if u.kind not in {"market_overview", "highlights"}
    ]
    if any(u.dependencies for u in analytical_units):
        raise ValueError("Analytical units must not carry upstream narrative dependencies")

    analytical_revs = {u.unit_id: u.confirmed_revision_id for u in analytical_units}
    overview = next(u for u in ordered if u.kind == "market_overview")
    if (
        {d.unit_id: d.revision_id for d in overview.dependencies} != analytical_revs
        or [d.unit_id for d in overview.dependencies]
        != [u.unit_id for u in analytical_units]
    ):
        raise ValueError(
            "Market Overview must reference the exact confirmed analytical sections"
        )

    non_highlights = [u for u in ordered if u.kind != "highlights"]
    body_revs = {u.unit_id: u.confirmed_revision_id for u in non_highlights}
    highlights = next(u for u in ordered if u.kind == "highlights")
    if (
        {d.unit_id: d.revision_id for d in highlights.dependencies} != body_revs
        or [d.unit_id for d in highlights.dependencies]
        != [u.unit_id for u in non_highlights]
    ):
        raise ValueError(
            "Highlights must reference the exact confirmed analytical and Market Overview sections"
        )


SESSION_TRANSITIONS: dict[tuple[SessionStatus, str], SessionStatus] = {
    (SessionStatus.PREPARING, "source_failed"): SessionStatus.CONTEXT_DECISION,
    (SessionStatus.CONTEXT_DECISION, "retry_failed"): SessionStatus.PREPARING,
    (SessionStatus.CONTEXT_DECISION, "continue_available"): SessionStatus.PREPARING,
    (SessionStatus.PREPARING, "prepared"): SessionStatus.READY_FOR_DRAFTING,
    (SessionStatus.READY_FOR_DRAFTING, "start_drafting"): SessionStatus.DRAFTING,
    (SessionStatus.DRAFTING, "candidate_saved"): SessionStatus.REVIEW,
    (SessionStatus.REVIEW, "save"): SessionStatus.REVIEW,
    (SessionStatus.NEEDS_REVIEW, "save"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.REVIEW, "rewrite"): SessionStatus.DRAFTING,
    (SessionStatus.NEEDS_REVIEW, "rewrite"): SessionStatus.DRAFTING,
    (SessionStatus.REVIEW, "confirmed_next"): SessionStatus.DRAFTING,
    (SessionStatus.NEEDS_REVIEW, "confirmed_next"): SessionStatus.DRAFTING,
    (SessionStatus.REVIEW, "confirmed_affected"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.NEEDS_REVIEW, "confirmed_affected"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.REVIEW, "all_confirmed"): SessionStatus.QUEUE_COMPLETE,
    (SessionStatus.NEEDS_REVIEW, "all_confirmed"): SessionStatus.QUEUE_COMPLETE,
    (SessionStatus.QUEUE_COMPLETE, "assemble"): SessionStatus.ASSEMBLING,
    (SessionStatus.ASSEMBLING, "assembled"): SessionStatus.COMPLETED,
    (SessionStatus.COMPLETED, "reopen"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.QUEUE_COMPLETE, "reopen"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.REVIEW, "reopen"): SessionStatus.NEEDS_REVIEW,
    (SessionStatus.NEEDS_REVIEW, "reopen"): SessionStatus.NEEDS_REVIEW,
}
for _active_status in (
    SessionStatus.PREPARING,
    SessionStatus.DRAFTING,
    SessionStatus.ASSEMBLING,
):
    SESSION_TRANSITIONS[_active_status, "failed"] = SessionStatus.FAILED

UNIT_TRANSITIONS: dict[tuple[UnitStatus, str], UnitStatus] = {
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
    evidence_ready: bool = False,
    completion_valid: bool = False,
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
        raise ValueError("Frozen ready evidence is required before ready_for_drafting")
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
