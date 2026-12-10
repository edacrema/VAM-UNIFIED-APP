"""Reusable transactional save/confirmation; production review routing starts at P07."""

from uuid import UUID, uuid4

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.contracts import (
    command_hash,
    validate_action,
    validate_confirmation,
    validate_expected,
)
from app.services.mfi_drafter.operation_runtime import now
from app.shared.documents.rich_text.codec import content_hash, projections, validate_citations
from app.shared.persistence.ports import ArtifactScope
from app.shared.persistence.records import record, require, update


def new_revision(unit, document, origin="human_edit"):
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
    )


def new_operation(session, request_id, kind, **kwargs):
    return s.Operation(
        operation_id=uuid4(),
        session_id=session.session_id,
        request_id=request_id,
        kind=kind,
        status="pending",
        attempt=1,
        expected_session_revision=session.revision,
        evidence_version_id=session.evidence_version_id,
        **kwargs,
    )


def commit_editor(repository, session_id, unit_id, command, *, confirm=False, deps=None):
    from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact

    document_ref = json_artifact(deps.artifacts, record(command.document)) if deps else None

    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        unit = s.ReviewUnit.model_validate(require(tx, "units", unit_id))
        evidence = s.EvidenceManifest.model_validate(
            require(tx, "evidence", session.evidence_version_id)
        )
        validate_expected(command, session, unit)
        validate_action("confirm" if confirm else "save", session, unit)
        review = tx.get("reviews", unit_id)
        if deps:
            from app.services.mfi_drafter.workspace import readiness

            readiness(tx, deps, record(session))
            current_revision = s.TextRevision.model_validate(
                require(tx, "revisions", unit.working_revision_id)
            )
            if current_revision.document_artifact:
                deps.artifacts.read_verified(current_revision.document_artifact)
            if (
                not review
                or review["status"] != "pending"
                or str(command.expected_review_id) != review["review_id"]
            ):
                from app.services.mfi_drafter.contracts import conflict

                conflict(
                    "stale_review",
                    "Restore the current review identity before saving",
                    session,
                    unit,
                )
        if confirm:
            dependencies = []
            for dep in unit.dependencies:
                upstream = s.ReviewUnit.model_validate(require(tx, "units", dep.unit_id))
                revision = s.TextRevision.model_validate(
                    require(tx, "revisions", upstream.confirmed_revision_id)
                )
                if deps and revision.document_artifact:
                    deps.artifacts.read_verified(revision.document_artifact)
                if (
                    upstream.status != s.UnitStatus.CONFIRMED
                    or upstream.session_id != session.session_id
                ):
                    from app.services.mfi_drafter.contracts import conflict

                    conflict(
                        "stale_dependencies",
                        "An upstream confirmation is no longer current",
                        session,
                        unit,
                    )
                dependencies.append(
                    s.RevisionRef(
                        unit_id=upstream.unit_id,
                        revision_id=revision.revision_id,
                        content_sha256=revision.content_sha256,
                    )
                )
            if deps and session.review_policy == "full":
                from app.services.mfi_drafter.review_flow import current_dependencies

                dependencies = list(current_dependencies(tx, deps, session, unit, all_earlier=True))
            validate_confirmation(
                command, session, unit, evidence, current_dependencies=tuple(dependencies)
            )
        else:
            try:
                validate_citations(command.document, evidence.citations)
            except ValueError as error:
                from app.services.mfi_drafter.contracts import ContractError

                raise ContractError(
                    422,
                    s.ApiError(
                        code="invalid_citation", message=str(error), request_id=command.request_id
                    ),
                ) from error
        revision = new_revision(unit, command.document).model_copy(
            update={"comment": command.comment}
        )
        if document_ref:
            revision = revision.model_copy(update={"document_artifact": document_ref})
            publish_artifact(tx, session_id, document_ref)
        tx.put("revisions", revision.revision_id, record(revision), immutable=True)
        changes = {
            "working_comment": command.comment,
            "working_revision_id": str(revision.revision_id),
            "history_revision_ids": [
                *map(str, unit.history_revision_ids),
                str(revision.revision_id),
            ],
        }
        confirmed_revision = revision
        if confirm:
            previous = None
            if unit.confirmed_revision_id and deps:
                from app.services.mfi_drafter.review_flow import verified_revision

                previous = verified_revision(tx, deps, unit.confirmed_revision_id)
            if previous and previous.content_sha256 == revision.content_sha256:
                # Equivalent supported content retains its identity. The new event
                # records explicit approval of current dependencies, not new content.
                confirmed_revision = previous
            elif previous and session.review_policy == "full":
                from app.services.mfi_drafter.dependencies import invalidate

                invalidate(tx, session, unit, previous.revision_id, revision.revision_id)
            changes.update(
                confirmed_revision_id=str(confirmed_revision.revision_id),
                status="confirmed",
                invalidation_reasons=[],
                summary_refresh_required=False,
                dependency_tracking_complete=session.review_policy == "full"
                or unit.dependency_tracking_complete,
            )
        saved_unit = update(tx, "units", unit_id, record(unit), **changes)
        saved_session = {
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
            confirmation_id=uuid4(),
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
            s.ReportSession.model_validate(saved_session), command.request_id, "confirm"
        )
        saved_session["active_operation_id"] = str(successor.operation_id)
        if review:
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
            saved_session["status"] = "drafting"
            saved_session["available_actions"] = []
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

    outcome, replayed = repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="confirm" if confirm else "save", target_id=unit_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    if confirm and deps is not None:
        deps.executor.submit(UUID(str(session_id)), UUID(str(outcome["next_operation_id"])))
    return {**outcome, "replayed": replayed}
