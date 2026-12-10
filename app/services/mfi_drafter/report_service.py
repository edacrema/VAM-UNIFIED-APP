"""Immutable report acceptance, deterministic publication and read-only output views.

Review graphs keep their original topology. Output intent uses the same durable
queue, claims, command ledger and immutable artifact store as preparation/review.
"""

import hashlib
import json
from uuid import UUID, uuid4

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.contracts import command_hash, conflict, validate_expected
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.preparation import AnalyticalPreparation
from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact, read_json
from app.services.mfi_drafter.report_models import ReportDocument
from app.services.mfi_drafter.review_flow import accepted, verified_revision
from app.services.mfi_drafter.revisions import new_operation
from app.shared.documents.rich_text.codec import source_ids, validate_citations
from app.shared.persistence.ports import ArtifactScope, StorageConflict, StorageError
from app.shared.persistence.records import record, require, update

DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def scan_all(tx, collection, session_id, key):
    values, after = [], ""
    while True:
        page = tx.scan(collection, session_id=session_id, after=after)
        values.extend(page)
        if len(page) < 100:
            return values
        after = page[-1][key]


def authority(tx, deps, session, *, verify=True):
    """Validate persisted approvals, including event identity on equivalent content.

    This never calls readiness(), which reruns context/coverage analysis. The
    immutable frozen barrier and its exact artifacts are the preparation authority.
    """
    if session.review_policy != "full" or not tx.get("full_review", session.session_id):
        raise StorageConflict("full_review_required")
    if session.active_unit_id or session.status not in {
        s.SessionStatus.QUEUE_COMPLETE,
        s.SessionStatus.COMPLETED,
        s.SessionStatus.ASSEMBLING,
        s.SessionStatus.FAILED,
    }:
        raise StorageConflict("review_incomplete")
    evidence = s.EvidenceManifest.model_validate(
        require(tx, "evidence", session.evidence_version_id)
    )
    if (
        evidence.session_id != session.session_id
        or tuple(u.unit_id for u in evidence.unit_plan) != session.ordered_unit_ids
    ):
        raise StorageConflict("report_queue_changed")
    policy = require(tx, "full_review", session.session_id)
    if policy["eligible_unit_ids"] != list(map(str, session.ordered_unit_ids)):
        raise StorageConflict("report_queue_changed")
    units, vector = [], []
    for identity in session.ordered_unit_ids:
        unit = s.ReviewUnit.model_validate(require(tx, "units", identity))
        planned = next(v for v in evidence.unit_plan if v.unit_id == identity)
        if any(
            getattr(unit, key) != getattr(planned, key)
            for key in (
                "kind",
                "title",
                "dimension_id",
                "market_key",
                "drafting_position",
                "document_position",
            )
        ):
            raise StorageConflict("report_unit_identity_changed")
        if (
            unit.status != s.UnitStatus.CONFIRMED
            or unit.invalidation_reasons
            or unit.summary_refresh_required
            or unit.evidence_version_id != evidence.evidence_version_id
            or unit.session_id != session.session_id
        ):
            raise StorageConflict("report_unit_not_current")
        revision = (
            verified_revision(tx, deps, unit.confirmed_revision_id)
            if verify
            else s.TextRevision.model_validate(require(tx, "revisions", unit.confirmed_revision_id))
        )
        review = require(tx, "reviews", identity)
        if review["status"] != "accepted" or not review.get("confirmation_id"):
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
            or str(event.request_id) != review["confirmation_request_id"]
            or event.session_revision > session.revision
            or revision.unit_id != unit.unit_id
            or not revision.document_artifact
        ):
            raise StorageConflict("report_confirmation_changed")
        current = {v.unit_id: v for v in vector}
        if any(current.get(d.unit_id) != d for d in event.dependencies):
            raise StorageConflict("report_dependencies_changed")
        if unit.kind == "executive_summary" and event.dependencies != tuple(vector):
            raise StorageConflict("report_summary_not_current")
        validate_citations(revision.document, evidence.citations)
        units.append(
            s.ReportUnitInput(
                unit=unit, confirmation=event, canonical_document=revision.document_artifact
            )
        )
        vector.append(
            s.RevisionRef(
                unit_id=identity,
                revision_id=revision.revision_id,
                content_sha256=revision.content_sha256,
            )
        )
    if not units or [v.unit.kind for v in units][-2:] != ["country_context", "executive_summary"]:
        raise StorageConflict("report_queue_incomplete")
    prep = AnalyticalPreparation.model_validate(require(tx, "preparation", session.session_id))
    if (
        not prep.frozen_evidence_ready
        or prep.status != "ready"
        or prep.profile != evidence.analytical_profile
        or not prep.annex
        or not prep.annex_coverage
        or not prep.figure_jobs
        or not prep.selected_units
        or tuple(v.artifact for v in prep.numerical_tables) != evidence.numerical_tables
        or [(f.figure_id, f.image, f.input_data, f.status) for f in prep.figures]
        != [(f.figure_id, f.image, f.input_data, f.status) for f in evidence.figures]
    ):
        raise StorageConflict("report_evidence_incomplete")
    if verify:
        deps.artifacts.verify_references(record(evidence))
        deps.artifacts.verify_references(record(prep))
        coverage = read_json(deps.artifacts, prep.annex_coverage)
        if not coverage.get("complete"):
            raise StorageConflict("report_annex_incomplete")
    fingerprint = digest(
        {
            "evidence": digest(record(evidence)),
            "approvals": [record(v.confirmation) for v in units],
            "preparation": record(prep),
        }
    )
    return evidence, prep, tuple(units), fingerprint


def is_current(tx, deps, session, inputs):
    try:
        return authority(tx, deps, session, verify=False)[3] == inputs.identity_sha256
    except (StorageConflict, ValueError):
        return False


def inputs_for(tx, session_id, snapshot_id):
    inputs = s.ReportInputs.model_validate(require(tx, "report_inputs", snapshot_id))
    if str(inputs.session_id) != str(session_id):
        raise StorageConflict("record_not_found")
    return inputs


def assemble(deps, session_id, command):
    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        if session.active_operation_id:
            conflict("operation_in_progress", "Wait for the active operation", session)
        evidence, prep, units, identity = authority(tx, deps, session)
        existing = scan_all(tx, "report_inputs", session_id, "snapshot_id")
        if any(v["identity_sha256"] == identity for v in existing):
            conflict(
                "report_already_accepted",
                "Open the saved report or retry its failed operation",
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
        cited_citations = tuple(c for c in evidence.citations if c.source_id in cited_ids)
        inputs = s.ReportInputs(
            snapshot_id=uuid4(),
            session_id=session.session_id,
            report_version=max((v["report_version"] for v in existing), default=0) + 1,
            session_revision=session.revision,
            evidence_version_id=evidence.evidence_version_id,
            evidence_sha256=digest(record(evidence)),
            title=session.report_title or f"Market Functionality Index — {session.country}",
            country=session.country,
            assessment_period=session.assessment_period,
            configuration_version=session.configuration_version,
            analytical_version=session.analytical_version,
            units=units,
            preparation=prep,
            citations=cited_citations,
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
        return accepted(revised, op, command)

    result, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="assemble_report", target_id=None),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    verify_accepted(deps, result["operation_id"])
    deps.executor.submit(UUID(str(session_id)), UUID(str(result["operation_id"])))
    return {**result, "replayed": replayed}


def verify_accepted(deps, operation_id):
    op = deps.repository.read("operations", operation_id)
    inputs = deps.repository.read("report_inputs", op["report_snapshot_id"])
    deps.artifacts.verify_references(inputs)
    snapshot = deps.repository.read("report_snapshots", op["report_snapshot_id"])
    if snapshot:
        deps.artifacts.verify_references(snapshot)


def export(deps, session_id, command):
    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        inputs_for(tx, session_id, command.report_snapshot_id)
        if session.active_unit_id:
            conflict(
                "review_incomplete",
                "Finish the active review before creating another file; saved downloads remain available",
                session,
            )
        snapshot = require(tx, "report_snapshots", command.report_snapshot_id)
        deps.artifacts.verify_references(snapshot)
        if session.active_operation_id:
            conflict("operation_in_progress", "Wait for the active operation", session)
        revised = session.model_copy(update={"revision": session.revision + 1, "updated_at": now()})
        op = new_operation(revised, command.request_id, "export").model_copy(
            update={
                "report_snapshot_id": command.report_snapshot_id,
                "report_job_id": command.request_id,
            }
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return accepted(revised, op, command)

    result, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="export_report", target_id=command.report_snapshot_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    verify_accepted(deps, result["operation_id"])
    deps.executor.submit(UUID(str(session_id)), UUID(str(result["operation_id"])))
    return {**result, "replayed": replayed}


def run_assembly(deps, context):
    from app.services.mfi_drafter.nodes.assemble_report import assemble_report

    op = s.Operation.model_validate(deps.repository.read("operations", context.operation_id))
    inputs = s.ReportInputs.model_validate(
        deps.repository.read("report_inputs", op.report_snapshot_id)
    )
    deps.artifacts.verify_references(record(inputs))
    saved = deps.repository.read("report_snapshots", inputs.snapshot_id)
    if saved:
        deps.artifacts.verify_references(saved)
        ref = s.ReportSnapshot.model_validate(saved).report_blocks
    else:
        document = assemble_report(deps, inputs)
        ref = json_artifact(deps.artifacts, record(document))
    deps.artifacts.read_verified(ref)

    def publish(tx, operation, session):
        snapshot = tx.get("report_snapshots", inputs.snapshot_id)
        if not snapshot:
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
                    citations=inputs.citations,
                    annex_coverage=inputs.preparation.annex_coverage,
                    created_at=inputs.created_at,
                    provenance=inputs,
                )
            )
            tx.put("report_snapshots", inputs.snapshot_id, snapshot, immutable=True)
            publish_artifact(tx, inputs.session_id, ref)
        current = is_current(tx, deps, s.ReportSession.model_validate(session), inputs)
        if current:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status="completed",
                current_report_snapshot_id=str(inputs.snapshot_id),
                available_actions=["reopen", "export"],
                updated_at=now().isoformat(),
            )
        if not current:
            restore_output_status(tx, deps, session)
        save_result(tx, context, inputs, ref)

    context.publish(publish)
    return "succeeded"


def restore_output_status(tx, deps, session):
    if session["status"] not in {"assembling", "operation_failed"}:
        return
    current_id = session.get("current_report_snapshot_id")
    valid = current_id and is_current(
        tx,
        deps,
        s.ReportSession.model_validate(session),
        inputs_for(tx, session["session_id"], current_id),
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


def save_result(tx, context, inputs, ref):
    if not tx.get("operation_results", context.operation_id):
        tx.put(
            "operation_results",
            context.operation_id,
            {
                "session_id": context.session_id,
                "snapshot_id": str(inputs.snapshot_id),
                "output_artifacts": [record(ref)],
            },
            immutable=True,
        )


def run_export(deps, context):
    from app.services.mfi_drafter.report_docx import render_report_docx

    op = s.Operation.model_validate(deps.repository.read("operations", context.operation_id))
    inputs = s.ReportInputs.model_validate(
        deps.repository.read("report_inputs", op.report_snapshot_id)
    )
    snapshot = s.ReportSnapshot.model_validate(
        deps.repository.read("report_snapshots", inputs.snapshot_id)
    )
    deps.artifacts.verify_references(record(snapshot))
    document = ReportDocument.model_validate(read_json(deps.artifacts, snapshot.report_blocks))
    staged = deps.repository.read("report_export_bytes", op.report_job_id)
    if staged:
        ref = s.ReportExport.model_validate(staged).artifact
        deps.artifacts.read_verified(ref)
    else:
        # All layout/ZIP/filesystem work happens outside a database transaction.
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
                filename=f"mfi-report-v{inputs.report_version}-{inputs.snapshot_id}.docx",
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

    def publish(tx, operation, session):
        # The current label is never stored on an export: every read derives it
        # from current approvals. The immutable record always names its snapshot.
        current = is_current(tx, deps, s.ReportSession.model_validate(session), inputs)
        if not tx.get("report_exports", op.report_job_id):
            tx.put("report_exports", op.report_job_id, staged, immutable=True)
            publish_artifact(tx, inputs.session_id, ref)
        if current:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status="completed",
                current_report_snapshot_id=str(inputs.snapshot_id),
                available_actions=["reopen", "export"],
                updated_at=now().isoformat(),
            )
        if not current:
            restore_output_status(tx, deps, session)
        save_result(tx, context, inputs, ref)

    context.publish(publish)
    return "succeeded"


def output(tx, deps, session, inputs):
    snapshot = tx.get("report_snapshots", inputs.snapshot_id)
    exports = [
        s.ReportExport.model_validate(v)
        for v in scan_all(tx, "report_exports", inputs.session_id, "export_id")
        if v["snapshot_id"] == str(inputs.snapshot_id)
    ]
    if snapshot:
        deps.artifacts.verify_references(snapshot)
    verified, unavailable = [], []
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


def status(deps, session_id, cursor="", limit=20):
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        blocking = None
        current_identity = None
        try:
            current_identity = authority(tx, deps, session)[3]
        except StorageConflict as error:
            blocking = str(error)
        if session.active_operation_id:
            blocking = "operation_in_progress"
        page = tx.scan("report_inputs", session_id=session_id, after=cursor, limit=limit)
        outputs = tuple(output(tx, deps, session, s.ReportInputs.model_validate(v)) for v in page)
        current_id = None
        if session.current_report_snapshot_id:
            current_input = inputs_for(tx, session_id, session.current_report_snapshot_id)
            if is_current(tx, deps, session, current_input):
                current_id = current_input.snapshot_id
        if current_id and not blocking:
            blocking = "report_already_assembled"
        operations = scan_all(tx, "operations", session_id, "operation_id")
        retried = {v.get("retry_of") for v in operations}
        retries = (
            tuple(
                s.Operation.model_validate(v)
                for v in operations
                if v["kind"] in {"assemble", "export"}
                and v["status"] in {"failed", "uncertain", "obsolete"}
                and v["operation_id"] not in retried
            )
            if not session.active_operation_id and not session.active_unit_id
            else ()
        )
        if not blocking and any(
            v.kind == "assemble"
            and inputs_for(tx, session_id, v.report_snapshot_id).identity_sha256 == current_identity
            for v in retries
        ):
            blocking = "assembly_retry_required"
        return s.ReportStatus(
            retry_operations=tuple(s.to_public_operation(v) for v in retries),
            eligible=blocking is None,
            blocking_reason=blocking,
            current_snapshot_id=current_id,
            outputs=outputs,
            next_cursor=page[-1]["snapshot_id"] if len(page) == limit else None,
            active_operation=s.to_public_operation(
                s.Operation.model_validate(require(tx, "operations", session.active_operation_id))
            )
            if session.active_operation_id
            else None,
        )


def preview(deps, session_id, snapshot_id):
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        inputs = inputs_for(tx, session_id, snapshot_id)
        value = output(tx, deps, session, inputs)
        if not value.snapshot:
            raise StorageConflict("report_not_assembled")
        document = ReportDocument.model_validate(
            read_json(deps.artifacts, value.snapshot.report_blocks)
        )
        if document.snapshot_id != inputs.snapshot_id:
            raise StorageConflict("report_snapshot_changed")
        return s.ReportPreview(output=value, document=document)


def supersede_output(tx, session):
    """Reopen can fence deterministic output; it never interrupts a model call."""
    if session.active_operation_id:
        op = require(tx, "operations", session.active_operation_id)
        if op["kind"] not in {"assemble", "export"}:
            return session
        update(
            tx,
            "operations",
            session.active_operation_id,
            op,
            status="obsolete",
            ended_at=now().isoformat(),
            ownership_token=None,
            failure_class="report_reopened",
        )
    elif session.status != s.SessionStatus.FAILED:
        return session
    if session.active_unit_id:
        return session
    return session.model_copy(
        update={
            "active_operation_id": None,
            "status": s.SessionStatus.QUEUE_COMPLETE,
            "current_report_snapshot_id": None,
        }
    )
