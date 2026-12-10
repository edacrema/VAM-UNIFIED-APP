"""Immutable Market Bulletin report acceptance, deterministic assembly/export, and preview/download views."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from app.services.market_monitor.hitl import schemas as s
from app.services.market_monitor.hitl.contracts import (
    command_hash,
    conflict,
    validate_expected,
    validate_unit_plan,
)
from app.services.market_monitor.hitl.identity import canonical_sha256
from app.services.market_monitor.hitl.preparation import (
    json_artifact,
    publish_artifact,
    read_json,
)
from app.services.market_monitor.hitl.preparation_service import new_operation
from app.services.market_monitor.hitl.report_models import ReportDocument
from app.services.market_monitor.hitl.review_flow import verified_revision
from app.services.market_monitor.hitl.revisions import usable_citations_for_unit
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.i18n import format_month_label, t
from app.shared.documents.rich_text.codec import source_ids, validate_citations
from app.shared.infrastructure.operation_runtime import OperationContext, now
from app.shared.persistence.ports import ArtifactScope, StorageConflict, StorageError
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef

DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


def scan_all(
    tx: Any,
    collection: str,
    session_id: UUID | str,
    key: str,
) -> list[dict[str, Any]]:
    values: list[dict[str, Any]] = []
    after = ""
    while True:
        page = tx.scan(collection, session_id=session_id, after=after)
        values.extend(page)
        if len(page) < 100:
            return values
        after = str(page[-1][key])


def authority(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: s.ReportSession,
    *,
    verify: bool = True,
) -> tuple[
    s.EvidenceManifest,
    s.AnalyticalPreparation,
    tuple[s.ReportUnitInput, ...],
    str,
]:
    """Validate persisted confirmations and frozen evidence against Market Bulletin bottom-up dependencies."""
    if not tx.get("full_review", session.session_id):
        raise StorageConflict("full_review_required")
    if session.active_unit_id is not None or session.status not in {
        s.SessionStatus.QUEUE_COMPLETE,
        s.SessionStatus.COMPLETED,
        s.SessionStatus.ASSEMBLING,
        s.SessionStatus.FAILED,
    }:
        raise StorageConflict("review_incomplete")
    if session.evidence_version_id is None:
        raise StorageConflict("evidence_not_frozen")

    evidence = s.EvidenceManifest.model_validate(
        require(tx, "evidence", session.evidence_version_id)
    )
    if (
        evidence.session_id != session.session_id
        or tuple(u.unit_id for u in evidence.unit_plan) != session.ordered_unit_ids
    ):
        raise StorageConflict("report_queue_changed")

    full_policy = require(tx, "full_review", session.session_id)
    if full_policy.get("eligible_unit_ids") != list(map(str, session.ordered_unit_ids)):
        raise StorageConflict("report_queue_changed")

    try:
        validate_unit_plan(evidence.unit_plan)
    except ValueError as exc:
        raise StorageConflict("report_queue_incomplete") from exc

    units: list[s.ReportUnitInput] = []
    analytical_vector: list[s.RevisionRef] = []
    full_body_vector: list[s.RevisionRef] = []
    body_revisions: list[s.TextRevision] = []

    for identity in session.ordered_unit_ids:
        unit = s.ReviewUnit.model_validate(require(tx, "units", identity))
        planned = next(v for v in evidence.unit_plan if v.unit_id == identity)
        if any(
            getattr(unit, key) != getattr(planned, key)
            for key in (
                "kind",
                "section_id",
                "title",
                "module_id",
                "drafting_position",
                "document_position",
            )
        ):
            raise StorageConflict("report_unit_identity_changed")
        if (
            unit.status != s.UnitStatus.CONFIRMED
            or bool(unit.invalidation_reasons)
            or unit.summary_refresh_required
            or unit.evidence_version_id != evidence.evidence_version_id
            or unit.session_id != session.session_id
            or unit.confirmed_revision_id is None
        ):
            raise StorageConflict("report_unit_not_current")

        revision = (
            verified_revision(tx, deps, unit.confirmed_revision_id)
            if verify
            else s.TextRevision.model_validate(
                require(tx, "revisions", unit.confirmed_revision_id)
            )
        )
        review = require(tx, "reviews", identity)
        if review.get("status") != "accepted" or not review.get("confirmation_id"):
            raise StorageConflict("report_confirmation_missing")

        event = s.ConfirmationEvent.model_validate(
            require(tx, "confirmations", review["confirmation_id"])
        )
        if (
            event.unit_id != unit.unit_id
            or event.session_id != session.session_id
            or event.revision_id != unit.confirmed_revision_id
            or event.content_sha256 != revision.content_sha256
            or event.evidence_version_id != evidence.evidence_version_id
            or event.dependencies != unit.dependencies
            or str(event.request_id) != str(review.get("confirmation_request_id"))
            or event.session_revision > session.revision
            or revision.unit_id != unit.unit_id
            or revision.document_artifact is None
        ):
            raise StorageConflict("report_confirmation_changed")

        if unit.kind not in {"market_overview", "highlights"}:
            if event.dependencies != ():
                raise StorageConflict("report_dependencies_changed")
        elif unit.kind == "market_overview":
            if event.dependencies != tuple(analytical_vector):
                raise StorageConflict("report_dependencies_changed")
        else:
            if event.dependencies != tuple(full_body_vector):
                raise StorageConflict("report_summary_not_current")

        allowed_citations = usable_citations_for_unit(
            evidence,
            unit,
            upstream_revisions=tuple(body_revisions) if unit.kind == "highlights" else (),
        )
        try:
            validate_citations(revision.document, allowed_citations)
        except ValueError as exc:
            raise StorageConflict("report_invalid_citation") from exc

        units.append(
            s.ReportUnitInput(
                unit=unit,
                confirmation=event,
                canonical_document=revision.document_artifact,
            )
        )
        rev_ref = s.RevisionRef(
            unit_id=identity,
            revision_id=revision.revision_id,
            content_sha256=revision.content_sha256,
        )
        if unit.kind not in {"market_overview", "highlights"}:
            analytical_vector.append(rev_ref)
            full_body_vector.append(rev_ref)
            body_revisions.append(revision)
        elif unit.kind == "market_overview":
            full_body_vector.append(rev_ref)
            body_revisions.append(revision)

    if (
        len(units) < 4
        or [v.unit.kind for v in units][:2]
        != ["commodity_analysis", "regional_highlights"]
        or [v.unit.kind for v in units][-2:] != ["market_overview", "highlights"]
    ):
        raise StorageConflict("report_queue_incomplete")

    prep = s.AnalyticalPreparation.model_validate(
        require(tx, "preparation", session.session_id)
    )
    if (
        not prep.frozen_evidence_ready
        or prep.status != "ready"
        or prep.profile != evidence.analytical_profile
        or prep.basket_definitions_table != evidence.basket_definitions_table
        or prep.basket_definitions_table is None
        or prep.figure_jobs is None
        or prep.selected_units is None
        or prep.numerical_tables != evidence.numerical_tables
        or [
            (f.figure_id, f.image, f.input_data, f.metadata, f.status)
            for f in prep.figures
        ]
        != [
            (f.figure_id, f.image, f.input_data, f.metadata, f.status)
            for f in evidence.figures
        ]
    ):
        raise StorageConflict("report_evidence_incomplete")

    if verify:
        deps.artifacts.verify_references(record(evidence))
        deps.artifacts.verify_references(record(prep))

    fingerprint = canonical_sha256(
        {
            "evidence": canonical_sha256(record(evidence)),
            "approvals": [record(v.confirmation) for v in units],
            "preparation": record(prep),
        }
    )
    return evidence, prep, tuple(units), fingerprint


def is_current(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: s.ReportSession,
    inputs: s.ReportInputs,
) -> bool:
    try:
        return authority(tx, deps, session, verify=False)[3] == inputs.identity_sha256
    except (StorageConflict, ValueError):
        return False


def inputs_for(
    tx: Any,
    session_id: UUID | str,
    snapshot_id: UUID | str | None,
) -> s.ReportInputs:
    if snapshot_id is None:
        raise StorageConflict("record_not_found")
    inputs = s.ReportInputs.model_validate(require(tx, "report_inputs", snapshot_id))
    if str(inputs.session_id) != str(session_id):
        raise StorageConflict("record_not_found")
    return inputs


def verify_accepted(deps: MarketBulletinRuntime, operation_id: UUID | str) -> None:
    op = deps.repository.read("operations", operation_id)
    if op is None or not op.get("report_snapshot_id"):
        raise StorageConflict("record_not_found")
    inputs = deps.repository.read("report_inputs", op["report_snapshot_id"])
    if inputs is None:
        raise StorageConflict("record_not_found")
    deps.artifacts.verify_references(inputs)
    snapshot = deps.repository.read("report_snapshots", op["report_snapshot_id"])
    if snapshot is not None:
        deps.artifacts.verify_references(snapshot)


def assemble(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: s.Command,
) -> s.AcceptedOperation:
    """Accept an immutable `ReportInputs` snapshot and dispatch deterministic assembly."""

    def accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        if session.active_operation_id is not None:
            conflict(
                "operation_in_progress",
                "Wait for the active operation before assembling the report.",
                session,
            )
        evidence, prep, units, identity = authority(tx, deps, session)
        existing = scan_all(tx, "report_inputs", session_id, "snapshot_id")
        if any(v["identity_sha256"] == identity for v in existing):
            conflict(
                "report_already_accepted",
                "Open the saved report or retry its failed operation.",
                session,
            )

        cited_ids = {
            sid
            for item in units
            for sid in source_ids(
                s.TextRevision.model_validate(
                    require(tx, "revisions", item.confirmation.revision_id)
                ).document
            )
        }
        cited_citations = tuple(
            c for c in evidence.citations if c.source_id in cited_ids
        )
        display_period = (
            session.time_period
            if session.language == "en"
            else format_month_label(session.time_period, session.language)
        )
        default_title = (
            f"{t(session.language, 'report.title')} - {session.country} - {display_period}"
        )
        report_title = (session.report_title or "").strip() or default_title

        inputs = s.ReportInputs(
            snapshot_id=uuid4(),
            session_id=session.session_id,
            report_version=max((int(v["report_version"]) for v in existing), default=0)
            + 1,
            session_revision=session.revision,
            evidence_version_id=evidence.evidence_version_id,
            evidence_sha256=canonical_sha256(record(evidence)),
            title=report_title,
            country=session.country,
            iso3=session.iso3,
            time_period=session.time_period,
            language=session.language,
            currency_code=session.currency_code,
            retrieval_period=session.retrieval_period,
            configuration_version=session.configuration_version,
            analytical_version=session.analytical_version,
            units=units,
            preparation=prep,
            citations=cited_citations,
            acknowledged_failures=evidence.acknowledged_failures,
            limitations=evidence.limitations,
            identity_sha256=identity,
            created_at=now(),
        )
        tx.put("report_inputs", inputs.snapshot_id, record(inputs), immutable=True)
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "status": s.SessionStatus.ASSEMBLING,
                "available_actions": (),
            }
        )
        op = new_operation(revised, command.request_id, "assemble").model_copy(
            update={
                "report_snapshot_id": inputs.snapshot_id,
                "report_job_id": command.request_id,
            }
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=revised.session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="assemble_report", target_id=None),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    verify_accepted(deps, outcome["operation_id"])
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def export(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: s.ExportRequestCommand,
) -> s.AcceptedOperation:
    """Enqueue a snapshot-bound `.docx` export operation."""

    def accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        inputs_for(tx, session_id, command.report_snapshot_id)
        if session.active_unit_id is not None:
            conflict(
                "review_incomplete",
                "Finish the active review before creating another file; saved downloads remain available.",
                session,
            )
        snapshot = require(tx, "report_snapshots", command.report_snapshot_id)
        deps.artifacts.verify_references(snapshot)
        if session.active_operation_id is not None:
            conflict(
                "operation_in_progress",
                "Wait for the active operation before exporting.",
                session,
            )
        revised = session.model_copy(
            update={"revision": session.revision + 1, "updated_at": now()}
        )
        op = new_operation(revised, command.request_id, "export").model_copy(
            update={
                "report_snapshot_id": command.report_snapshot_id,
                "report_job_id": command.request_id,
            }
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=revised.session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="export_report", target_id=command.report_snapshot_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    verify_accepted(deps, outcome["operation_id"])
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def restore_output_status(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: dict[str, Any],
) -> None:
    if session.get("status") not in {"assembling", "operation_failed"}:
        return
    current_id = session.get("current_report_snapshot_id")
    valid = bool(
        current_id
        and is_current(
            tx,
            deps,
            s.ReportSession.model_validate(session),
            inputs_for(tx, session["session_id"], current_id),
        )
    )
    update(
        tx,
        "sessions",
        session["session_id"],
        session,
        status="completed" if valid else "review_complete",
        available_actions=["reopen", "export"] if valid else ["reopen"],
        updated_at=now().isoformat(),
    )


def save_result(
    tx: Any,
    context: OperationContext,
    inputs: s.ReportInputs,
    ref: ArtifactRef,
) -> None:
    if not tx.get("operation_results", context.operation_id):
        tx.put(
            "operation_results",
            context.operation_id,
            {
                "session_id": str(context.session_id),
                "snapshot_id": str(inputs.snapshot_id),
                "output_artifacts": [record(ref)],
            },
            immutable=True,
        )


def run_assembly(deps: MarketBulletinRuntime, context: OperationContext) -> str:
    """Worker handler for deterministic `"assemble"` operations."""
    from app.services.market_monitor.hitl.nodes.assemble_report import assemble_report

    op = s.OperationRecord.model_validate(
        deps.repository.read("operations", context.operation_id)
    )
    if op.report_snapshot_id is None:
        raise StorageConflict("record_not_found")
    inputs = s.ReportInputs.model_validate(
        deps.repository.read("report_inputs", op.report_snapshot_id)
    )
    deps.artifacts.verify_references(record(inputs))
    saved = deps.repository.read("report_snapshots", inputs.snapshot_id)
    if saved is not None:
        deps.artifacts.verify_references(saved)
        existing_snap = s.ReportSnapshot.model_validate(saved)
        ref = existing_snap.report_blocks
        cited_citations = existing_snap.citations
    else:
        document = assemble_report(deps, inputs)
        ref = json_artifact(deps.artifacts, record(document))
        cited_citations = tuple(
            block.source for block in document.blocks if block.kind == "reference"
        )
    deps.artifacts.read_verified(ref)

    def publish(tx: Any, operation: Any, session: Any) -> None:
        snapshot = tx.get("report_snapshots", inputs.snapshot_id)
        if snapshot is None:
            assert inputs.preparation.basket_definitions_table is not None
            snapshot = record(
                s.ReportSnapshot(
                    snapshot_id=inputs.snapshot_id,
                    session_id=inputs.session_id,
                    report_version=inputs.report_version,
                    session_revision=inputs.session_revision,
                    evidence_version_id=inputs.evidence_version_id,
                    confirmed_revisions=tuple(
                        s.RevisionRef(
                            unit_id=v.unit.unit_id,
                            revision_id=v.confirmation.revision_id,
                            content_sha256=v.confirmation.content_sha256,
                        )
                        for v in inputs.units
                    ),
                    report_blocks=ref,
                    basket_definitions_table=inputs.preparation.basket_definitions_table,
                    citations=cited_citations,
                    created_at=inputs.created_at,
                    provenance=inputs,
                )
            )
            tx.put("report_snapshots", inputs.snapshot_id, snapshot, immutable=True)
        current = is_current(
            tx, deps, s.ReportSession.model_validate(session), inputs
        )
        if current:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status=s.SessionStatus.COMPLETED.value,
                current_report_snapshot_id=str(inputs.snapshot_id),
                available_actions=["reopen", "export"],
                updated_at=now().isoformat(),
            )
        else:
            restore_output_status(tx, deps, session)
        save_result(tx, context, inputs, ref)

    context.publish(publish)
    return "succeeded"


def run_export(deps: MarketBulletinRuntime, context: OperationContext) -> str:
    """Worker handler for deterministic `"export"` DOCX rendering operations."""
    from app.services.market_monitor.hitl.report_docx import render_report_docx

    op = s.OperationRecord.model_validate(
        deps.repository.read("operations", context.operation_id)
    )
    if op.report_snapshot_id is None or op.report_job_id is None:
        raise StorageConflict("record_not_found")
    inputs = s.ReportInputs.model_validate(
        deps.repository.read("report_inputs", op.report_snapshot_id)
    )
    snapshot = s.ReportSnapshot.model_validate(
        deps.repository.read("report_snapshots", inputs.snapshot_id)
    )
    deps.artifacts.verify_references(record(snapshot))
    document = ReportDocument.model_validate(
        read_json(deps.artifacts, snapshot.report_blocks)
    )
    staged = deps.repository.read("report_export_bytes", op.report_job_id)
    if staged is not None:
        ref = s.ReportExport.model_validate(staged).artifact
        deps.artifacts.read_verified(ref)
    else:
        content = render_report_docx(document, deps.artifacts, str(op.report_job_id))
        ref = deps.artifacts.put_immutable(content, DOCX_MIME)
        deps.artifacts.read_verified(ref)
        staged = record(
            s.ReportExport(
                export_id=op.report_job_id,
                session_id=inputs.session_id,
                snapshot_id=inputs.snapshot_id,
                operation_id=op.operation_id,
                artifact=ref,
                filename=f"market-bulletin-v{inputs.report_version}-{inputs.snapshot_id}.docx",
                created_at=now(),
            )
        )
        context.publish(
            lambda tx, _op, _session: tx.put(
                "report_export_bytes",
                op.report_job_id,
                staged,
                immutable=True,
            )
        )

    def publish(tx: Any, operation: Any, session: Any) -> None:
        current = is_current(
            tx, deps, s.ReportSession.model_validate(session), inputs
        )
        if not tx.get("report_exports", op.report_job_id):
            tx.put("report_exports", op.report_job_id, staged, immutable=True)
            publish_artifact(tx, inputs.session_id, ref)
        if current:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status=s.SessionStatus.COMPLETED.value,
                current_report_snapshot_id=str(inputs.snapshot_id),
                available_actions=["reopen", "export"],
                updated_at=now().isoformat(),
            )
        else:
            restore_output_status(tx, deps, session)
        save_result(tx, context, inputs, ref)

    context.publish(publish)
    return "succeeded"


def output(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: s.ReportSession,
    inputs: s.ReportInputs,
) -> s.ReportOutput:
    snapshot = tx.get("report_snapshots", inputs.snapshot_id)
    exports = [
        s.ReportExport.model_validate(v)
        for v in scan_all(tx, "report_exports", inputs.session_id, "export_id")
        if v["snapshot_id"] == str(inputs.snapshot_id)
    ]
    if snapshot is not None:
        deps.artifacts.verify_references(snapshot)
    verified: list[s.ReportExport] = []
    unavailable: list[UUID] = []
    for value in exports:
        try:
            deps.artifacts.read_verified(value.artifact)
            verified.append(value)
        except StorageError:
            unavailable.append(value.export_id)
    return s.ReportOutput(
        inputs=inputs,
        snapshot=s.ReportSnapshot.model_validate(snapshot) if snapshot else None,
        current=is_current(tx, deps, session, inputs),
        exports=tuple(verified),
        unavailable_export_ids=tuple(unavailable),
    )


def status(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    cursor: str = "",
    limit: int = 20,
) -> s.ReportStatus:
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        blocking: str | None = None
        current_identity: str | None = None
        try:
            current_identity = authority(tx, deps, session)[3]
        except StorageConflict as error:
            blocking = str(error)
        if session.active_operation_id is not None:
            blocking = "operation_in_progress"
        page = tx.scan(
            "report_inputs", session_id=session_id, after=cursor, limit=limit
        )
        outputs = tuple(
            output(tx, deps, session, s.ReportInputs.model_validate(v)) for v in page
        )
        current_id: UUID | None = None
        if session.current_report_snapshot_id is not None:
            current_input = inputs_for(
                tx, session_id, session.current_report_snapshot_id
            )
            if is_current(tx, deps, session, current_input):
                current_id = current_input.snapshot_id
        if current_id is not None and blocking is None:
            blocking = "report_already_assembled"
        operations = scan_all(tx, "operations", session_id, "operation_id")
        retried = {v.get("retry_of") for v in operations}
        retries = (
            tuple(
                s.OperationRecord.model_validate(v)
                for v in operations
                if v["kind"] in {"assemble", "export"}
                and v["status"] in {"failed", "uncertain", "obsolete"}
                and v["operation_id"] not in retried
            )
            if session.active_operation_id is None and session.active_unit_id is None
            else ()
        )
        if blocking is None and any(
            v.kind == "assemble"
            and inputs_for(tx, session_id, v.report_snapshot_id).identity_sha256
            == current_identity
            for v in retries
        ):
            blocking = "assembly_retry_required"
        return s.ReportStatus(
            retry_operations=tuple(s.to_public_operation(v) for v in retries),
            eligible=blocking is None,
            blocking_reason=blocking,
            current_snapshot_id=current_id,
            outputs=outputs,
            next_cursor=str(page[-1]["snapshot_id"]) if len(page) == limit else None,
            active_operation=(
                s.to_public_operation(
                    s.OperationRecord.model_validate(
                        require(tx, "operations", session.active_operation_id)
                    )
                )
                if session.active_operation_id is not None
                else None
            ),
        )


def preview(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    snapshot_id: UUID,
) -> s.ReportPreview:
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        inputs = inputs_for(tx, session_id, snapshot_id)
        value = output(tx, deps, session, inputs)
        if value.snapshot is None:
            raise StorageConflict("report_not_assembled")
        document = ReportDocument.model_validate(
            read_json(deps.artifacts, value.snapshot.report_blocks)
        )
        if document.snapshot_id != inputs.snapshot_id:
            raise StorageConflict("report_snapshot_changed")
        return s.ReportPreview(output=value, document=document)


def download_report(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    export_id: UUID,
) -> s.Download:
    export_raw = deps.repository.read("report_exports", export_id)
    if export_raw is None or export_raw.get("session_id") != str(session_id):
        raise StorageConflict("record_not_found")
    value = s.ReportExport.model_validate(export_raw)
    snapshot_raw = deps.repository.read("report_snapshots", value.snapshot_id)
    if snapshot_raw is None or snapshot_raw.get("session_id") != str(session_id):
        raise StorageConflict("record_not_found")
    return s.Download(
        content=deps.artifacts.read_verified(value.artifact),
        mime_type=DOCX_MIME,
        sha256=value.artifact.sha256,
        filename=value.filename,
    )
