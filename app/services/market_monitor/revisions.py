"""Transactional draft saving, citation subset resolution, and unit confirmation."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal
from uuid import UUID, uuid4

from app.services.market_monitor import dependencies as dep_graph
from app.services.market_monitor import schemas as s
from app.services.market_monitor.contracts import (
    ApiError,
    ContractError,
    command_hash,
    conflict,
    validate_action,
    validate_confirmation,
    validate_expected,
)
from app.services.market_monitor.identity import confirmation_uuid
from app.services.market_monitor.preparation import json_artifact, read_json
from app.services.market_monitor.preparation_service import new_operation
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.workspace import readiness
from app.shared.documents.rich_text.codec import (
    content_hash,
    projections,
    source_ids,
    validate_citations,
)
from app.shared.documents.rich_text.schema import CanonicalDocument, SourceCitation
from app.shared.infrastructure.operation_runtime import now
from app.shared.persistence.ports import ArtifactScope
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def new_revision(
    unit: s.ReviewUnit,
    document: CanonicalDocument,
    origin: Literal["initial_model", "rewrite", "human_edit", "reopen"] = "human_edit",
    *,
    comment: str | None = None,
) -> s.TextRevision:
    """Construct an immutable `TextRevision` with canonical projections and SHA-256."""
    plain, markdown = projections(document)
    return s.TextRevision(
        revision_id=uuid4(),
        unit_id=unit.unit_id,
        parent_revision_id=unit.working_revision_id,
        origin=origin,
        document=document,
        plain_text=plain,
        markdown=markdown,
        content_sha256=content_hash(document),
        created_at=now(),
        comment=comment,
    )


def record_revision_artifact(
    tx: Any,
    session_id: UUID | str,
    revision_id: UUID | str,
    reference: ArtifactRef,
) -> None:
    """Associate a server-only revision document artifact with `session_id` for scoped receipts.

    Unlike `publish_artifact` (which writes `"artifacts"` for user downloads),
    `"revision_artifacts"` is strictly internal and never exposed via `read_session_artifact`.
    """
    identity = f"{session_id}:{revision_id}"
    if tx.get("revision_artifacts", identity) is None:
        tx.put(
            "revision_artifacts",
            identity,
            {
                "session_id": str(session_id),
                "revision_id": str(revision_id),
                "artifact": record(reference),
            },
            immutable=True,
        )


def usable_full_text_source_ids(manifest: s.EvidenceManifest) -> frozenset[UUID]:
    """Return `source_id`s from frozen outcomes that carry usable `full_text` article content."""
    return frozenset(
        src.source_id
        for outcome in manifest.source_outcomes
        for src in outcome.sources
        if src.article is not None and src.quality == "full_text"
    )


def usable_citations_for_unit(
    manifest: s.EvidenceManifest,
    unit: s.ReviewUnit,
    *,
    upstream_revisions: Sequence[s.TextRevision] = (),
) -> tuple[SourceCitation, ...]:
    """Return the permitted `SourceCitation` subset for `unit`.

    - Non-`highlights` sections may cite any `RelevanceMapping`-scoped `full_text` source.
    - `highlights` may cite ONLY `full_text` sources already cited in confirmed upstream sections.
    """
    usable_ids = usable_full_text_source_ids(manifest)
    if unit.kind == "highlights":
        body_cited: set[UUID] = set()
        for rev in upstream_revisions:
            body_cited.update(source_ids(rev.document))
        allowed_ids = body_cited & usable_ids
        return tuple(c for c in manifest.citations if c.source_id in allowed_ids)

    mapping = next((m for m in manifest.relevance if m.unit_id == unit.unit_id), None)
    mapped_ids = (
        set(mapping.source_ids)
        if mapping is not None
        else {c.source_id for c in manifest.citations}
    )
    allowed_ids = mapped_ids & usable_ids
    return tuple(c for c in manifest.citations if c.source_id in allowed_ids)


def commit_editor(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.SaveDraftCommand | s.ConfirmUnitCommand,
    *,
    confirm: bool = False,
) -> dict[str, Any]:
    """Persist a verbatim human draft save or confirmation (never runs locale normalization)."""
    from app.services.market_monitor.review_flow import (
        current_dependencies,
        verified_revision,
    )

    document_ref = json_artifact(deps.artifacts, record(command.document))

    def accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        if session.evidence_version_id is None:
            conflict("evidence_not_frozen", "Session evidence is not frozen.", session, unit)
        evidence = s.EvidenceManifest.model_validate(
            require(tx, "evidence", session.evidence_version_id)
        )
        validate_expected(command, session, unit)
        validate_action("confirm" if confirm else "save", session, unit)
        readiness(tx, deps, record(session))

        review = tx.get("reviews", unit_id)
        if unit.working_revision_id is not None:
            verified_revision(tx, deps, unit.working_revision_id)
        if (
            not review
            or review["status"] != "pending"
            or str(command.expected_review_id) != review["review_id"]
        ):
            conflict(
                "stale_review",
                "Restore the current review identity before saving or confirming.",
                session,
                unit,
            )

        if confirm:
            assert isinstance(command, s.ConfirmUnitCommand)
            deps_now = current_dependencies(tx, deps, session, unit)
            upstream_revs = (
                tuple(verified_revision(tx, deps, dep.revision_id) for dep in deps_now)
                if unit.kind == "highlights"
                else ()
            )
            allowed_citations = usable_citations_for_unit(
                evidence,
                unit,
                upstream_revisions=upstream_revs,
            )
            validate_confirmation(
                command,
                session,
                unit,
                evidence,
                current_dependencies=deps_now,
                allowed_citations=allowed_citations,
            )
        else:
            upstream_revs_for_save = (
                tuple(
                    verified_revision(tx, deps, dep.revision_id)
                    for dep in unit.dependencies
                )
                if unit.kind == "highlights"
                else ()
            )
            allowed_for_save = usable_citations_for_unit(
                evidence,
                unit,
                upstream_revisions=upstream_revs_for_save,
            )
            try:
                validate_citations(command.document, allowed_for_save)
            except ValueError as error:
                raise ContractError(
                    422,
                    ApiError(
                        code="invalid_citation",
                        message=str(error),
                        request_id=command.request_id,
                    ),
                ) from error

        revision = new_revision(unit, command.document, "human_edit").model_copy(
            update={
                "comment": command.comment,
                "document_artifact": document_ref,
            }
        )
        tx.put("revisions", revision.revision_id, record(revision), immutable=True)
        record_revision_artifact(tx, session_id, revision.revision_id, document_ref)

        changes: dict[str, Any] = {
            "working_comment": command.comment,
            "working_revision_id": str(revision.revision_id),
            "history_revision_ids": [
                *map(str, unit.history_revision_ids),
                str(revision.revision_id),
            ],
        }
        confirmed_revision = revision
        if confirm:
            previous = (
                verified_revision(tx, deps, unit.confirmed_revision_id)
                if unit.confirmed_revision_id is not None
                else None
            )
            if previous is not None and previous.content_sha256 == revision.content_sha256:
                # Equivalent supported content retains its confirmed revision identity
                # and does NOT invalidate downstream synthesis units.
                confirmed_revision = previous
            elif previous is not None:
                dep_graph.invalidate(
                    tx,
                    session,
                    unit,
                    previous.revision_id,
                    revision.revision_id,
                )
            changes.update(
                confirmed_revision_id=str(confirmed_revision.revision_id),
                status=s.UnitStatus.CONFIRMED.value,
                invalidation_reasons=[],
                summary_refresh_required=False,
                dependency_tracking_complete=True,
            )

        saved_unit = update(tx, "units", unit_id, record(unit), **changes)
        saved_session: dict[str, Any] = {
            **record(session),
            "revision": session.revision + 1,
            "updated_at": now().isoformat(),
        }
        if not confirm:
            tx.put("sessions", session_id, saved_session, expected=session.revision)
            return record(
                s.SavedDraft(
                    request_id=command.request_id,
                    session_revision=saved_session["revision"],
                    unit_revision=saved_unit["revision"],
                    working_revision=revision,
                )
            )

        event = s.ConfirmationEvent(
            confirmation_id=confirmation_uuid(
                session.session_id,
                unit.unit_id,
                command.request_id,
            ),
            request_id=command.request_id,
            session_id=session.session_id,
            unit_id=unit.unit_id,
            revision_id=confirmed_revision.revision_id,
            content_sha256=confirmed_revision.content_sha256,
            session_revision=saved_session["revision"],
            evidence_version_id=evidence.evidence_version_id,
            dependencies=unit.dependencies,
            confirmed_at=now(),
        )
        successor = new_operation(
            s.ReportSession.model_validate(saved_session),
            command.request_id,
            "confirm",
        )
        saved_session["active_operation_id"] = str(successor.operation_id)
        saved_session["status"] = s.SessionStatus.DRAFTING.value
        saved_session["available_actions"] = []
        update(
            tx,
            "reviews",
            unit_id,
            review,
            status="accepted",
            confirmation_request_id=str(command.request_id),
            confirmed_revision_id=str(confirmed_revision.revision_id),
            confirmation_id=str(event.confirmation_id),
        )
        tx.put("sessions", session_id, saved_session, expected=session.revision)
        tx.put("confirmations", event.confirmation_id, record(event), immutable=True)
        tx.put("operations", successor.operation_id, record(successor))
        return record(
            s.ConfirmedUnit(
                request_id=command.request_id,
                session_revision=saved_session["revision"],
                unit_revision=saved_unit["revision"],
                confirmed_revision=confirmed_revision,
                confirmation=event,
                next_operation_id=successor.operation_id,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="confirm" if confirm else "save", target_id=unit_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    return {**outcome, "replayed": replayed}


def save_draft(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.SaveDraftCommand,
) -> s.SavedDraft:
    """Synchronous optimistic-locked human draft save preserving exact analyst text."""
    from app.services.market_monitor.reviewer_warnings import (
        detect_market_bulletin_reviewer_warnings,
    )
    from app.services.market_monitor.workspace import read_evidence

    result = commit_editor(deps, session_id, unit_id, command, confirm=False)
    saved = s.SavedDraft.model_validate(result)
    unit_row = deps.repository.read("units", unit_id) or {}
    manifest = read_evidence(deps, session_id)
    profile_payload = read_json(deps.artifacts, manifest.analytical_profile)
    warnings = detect_market_bulletin_reviewer_warnings(
        saved.working_revision.document,
        unit_kind=str(unit_row.get("kind") or ""),
        profile=profile_payload,
    )
    return saved.model_copy(update={"reviewer_warnings": warnings})


def confirm_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: s.ConfirmUnitCommand,
) -> s.ConfirmedUnit:
    """Confirm the exact visible unit text and dispatch queue advancement."""
    raw = commit_editor(deps, session_id, unit_id, command, confirm=True)
    result = s.ConfirmedUnit.model_validate(raw)
    if result.next_operation_id is not None:
        deps.executor.submit(session_id, result.next_operation_id)
    return result
