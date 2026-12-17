"""Deterministic Seasonal Outlook report assembly, preview status, and 3-format export lifecycle."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID, uuid4

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    put_json_artifact,
    read_json_artifact,
    register_session_artifact,
)
from app.services.seasonal_outlook.contracts import (
    command_hash,
    conflict,
    not_found,
    validate_expected,
    validate_seasonal_document,
)
from app.services.seasonal_outlook.exports import (
    EXPORT_FILENAMES,
    build_artifacts_zip,
    render_seasonal_docx,
)
from app.services.seasonal_outlook.identity import canonical_sha256
from app.services.seasonal_outlook.preparation_service import (
    new_operation,
    scan_session_records,
)
from app.services.seasonal_outlook.report_models import (
    ReportContent,
    ReportDocument,
    ReportFigure,
    ReportNote,
    ReportReference,
    ReportText,
    ReportTitle,
)
from app.services.seasonal_outlook.revisions import verified_revision
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science import report_contract as rc
from app.shared.documents.rich_text.codec import report_blocks, source_ids
from app.shared.documents.rich_text.schema import Text
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import ArtifactScope, StorageConflict, StorageError
from app.shared.persistence.records import record, require, update


def report_authority(
    tx: Any,
    deps: SeasonalRuntime,
    session: s.ReportSession,
    *,
    verify_artifacts: bool = True,
) -> tuple[
    s.EvidenceManifest,
    s.AnalyticalPreparation,
    tuple[s.ReportUnitInput, ...],
    s.TextRevision,
    str,
]:
    """Verify confirmed unit, cryptographic confirmation event, and frozen `EvidenceManifest`."""
    if not tx.get("full_review", session.session_id):
        raise StorageConflict("full_review_required")
    if session.active_unit_id is not None or session.status not in {
        s.SessionStatus.QUEUE_COMPLETE,
        s.SessionStatus.COMPLETED,
        s.SessionStatus.ASSEMBLING,
        s.SessionStatus.FAILED,
    }:
        raise StorageConflict("review_incomplete")
    if session.evidence_version_id is None or not session.ordered_unit_ids:
        raise StorageConflict("evidence_not_frozen")

    manifest = s.EvidenceManifest.model_validate(
        require(tx, "evidence", session.evidence_version_id)
    )
    prep = s.AnalyticalPreparation.model_validate(
        require(tx, "preparation", session.session_id)
    )
    if not prep.frozen_evidence_ready or prep.status != "ready":
        raise StorageConflict("report_evidence_incomplete")

    unit_inputs: list[s.ReportUnitInput] = []
    confirmed_rev: s.TextRevision | None = None
    for uid in session.ordered_unit_ids:
        unit = s.ReviewUnit.model_validate(require(tx, "units", uid))
        if (
            unit.status != s.UnitStatus.CONFIRMED
            or unit.confirmed_revision_id is None
            or unit.evidence_version_id != manifest.evidence_version_id
        ):
            raise StorageConflict("report_unit_not_current")

        rev = (
            verified_revision(tx, deps, unit.confirmed_revision_id)
            if verify_artifacts
            else s.TextRevision.model_validate(
                require(tx, "revisions", unit.confirmed_revision_id)
            )
        )
        review = require(tx, "reviews", uid)
        if review.get("status") != "accepted" or not review.get("confirmation_id"):
            raise StorageConflict("report_confirmation_missing")
        conf = s.ConfirmationEvent.model_validate(
            require(tx, "confirmations", review["confirmation_id"])
        )
        if (
            conf.revision_id != rev.revision_id
            or conf.content_sha256 != rev.content_sha256
            or conf.evidence_version_id != manifest.evidence_version_id
            or rev.document_artifact is None
        ):
            raise StorageConflict("report_confirmation_changed")

        allow_uncited = rc.has_analyst_notes(
            session_notes=session.notes,
            staged_maps=prep.staged_maps,
            pack=prep.pack,
        )
        # Option 3A: preserve read/re-export compatibility for already-confirmed pre-v2 revisions
        # that predate per-paragraph season_ids tracking.
        legacy_compat = not rev.paragraph_season_ids
        try:
            validate_seasonal_document(
                rev.document,
                manifest,
                calendar=session.calendar,
                paragraph_season_ids=rev.paragraph_season_ids,
                allow_uncited_body_paragraphs=allow_uncited,
                legacy_compat=legacy_compat,
            )
        except ValueError as exc:
            raise StorageConflict("report_invalid_citation") from exc

        confirmed_rev = rev
        unit_inputs.append(
            s.ReportUnitInput(
                unit=unit,
                confirmation=conf,
                canonical_document=rev.document_artifact,
            )
        )

    assert confirmed_rev is not None
    if verify_artifacts:
        deps.artifacts.verify_references(record(manifest))

    fingerprint = canonical_sha256(
        {
            "evidence_manifest": canonical_sha256(record(manifest)),
            "approvals": [record(u.confirmation) for u in unit_inputs],
        }
    )
    return manifest, prep, tuple(unit_inputs), confirmed_rev, fingerprint


def enqueue_assemble(
    deps: SeasonalRuntime,
    session_id: UUID,
    command: s.AssembleReportCommand,
) -> s.AcceptedOperation:
    fp = command_hash("assemble_report", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        validate_expected(command, session)
        if session.active_operation_id is not None:
            conflict(
                "operation_in_progress",
                "Another operation is currently active for this session.",
                session,
            )

        try:
            manifest, _prep, unit_inputs, confirmed_rev, fingerprint = report_authority(
                tx, deps, session, verify_artifacts=True
            )
        except StorageConflict as exc:
            conflict(exc.code, f"Report cannot be assembled yet ({exc.code}).", session)

        existing_inputs = scan_session_records(tx, "report_inputs", session_id)
        if any(
            inp.get("fingerprint") == fingerprint
            and tx.get("report_snapshots", inp["snapshot_id"]) is not None
            for inp in existing_inputs
        ):
            conflict(
                "report_already_assembled",
                "The current confirmed report is already assembled.",
                session,
            )

        snapshot_id = uuid4()
        report_version = len(existing_inputs) + 1
        cited = source_ids(confirmed_rev.document)
        cited_citations = tuple(c for c in manifest.citations if c.source_id in cited)
        rep_inputs = s.ReportInputs(
            snapshot_id=snapshot_id,
            session_id=session_id,
            report_version=report_version,
            evidence_version_id=manifest.evidence_version_id,
            fingerprint=fingerprint,
            created_at=deps.clock(),
            units=unit_inputs,
            citations=cited_citations,
        )
        tx.put("report_inputs", str(snapshot_id), record(rep_inputs), immutable=True)

        op = new_operation(
            session,
            kind="assemble",
            request_id=command.request_id,
            created_at=deps.clock(),
            stage_count=1,
            dependencies=tuple(
                s.RevisionRef(
                    unit_id=u.unit.unit_id,
                    revision_id=u.confirmation.revision_id,
                    content_sha256=u.confirmation.content_sha256,
                )
                for u in unit_inputs
            ),
            extra={"snapshot_id": str(snapshot_id)},
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.ASSEMBLING.value,
            active_operation_id=op["operation_id"],
            available_actions=[],
            updated_at=deps.clock().isoformat(),
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "operation_id": op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"assemble:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def execute_assemble_report(
    deps: SeasonalRuntime,
    context: OperationContext,
) -> ReportDocument:
    """Deterministically build and persist `ReportDocument` snapshot from confirmed `CanonicalDocument`."""
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    snapshot_id = UUID(str(op_rec["snapshot_id"]))
    session_uuid = UUID(str(context.session_id))

    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_uuid), include_new=False)
    ) as tx:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_uuid))
        manifest, prep, _unit_inputs, confirmed_rev, _fp = report_authority(
            tx, deps, session, verify_artifacts=True
        )
        rep_inputs = s.ReportInputs.model_validate(
            require(tx, "report_inputs", snapshot_id)
        )

    pack = read_json_artifact(deps.artifacts, manifest.pack_artifact)
    rich_blocks = report_blocks(confirmed_rev.document)
    headline_text = (
        "".join(p.text for p in rich_blocks[0].content if isinstance(p, Text)).strip()
        if rich_blocks and rich_blocks[0].kind == "heading"
        else f"{session.region_label} Seasonal Outlook"
    )

    content_blocks: list[ReportContent] = [
        ReportNote(
            text=f"{pack['region_label']} · {pack['report_month']}",
            role="metadata",
        )
    ]
    for rb in rich_blocks:
        content_blocks.append(
            ReportText(
                unit_id=confirmed_rev.unit_id,
                block=rb,
            )
        )

    if rep_inputs.citations:
        content_blocks.append(ReportTitle(text="Evidence references", level=2))
        for src in rep_inputs.citations:
            content_blocks.append(ReportReference(source=src))

    if prep.staged_maps:
        content_blocks.append(ReportTitle(text="Input maps", level=2, page_break=True))
        for idx, staged in enumerate(prep.staged_maps, 1):
            fig_note = (
                pack["figures"][idx - 1]["metadata_note"]
                if idx - 1 < len(pack.get("figures", []))
                else (staged.note or staged.product_label)
            )
            content_blocks.append(
                ReportFigure(
                    figure_id=staged.figure_id,
                    image=staged.image,
                    caption=f"Figure {idx} · {staged.filename} — {fig_note}",
                    alt_text=fig_note,
                )
            )

    report_doc = ReportDocument(
        snapshot_id=snapshot_id,
        title=headline_text,
        region_label=pack["region_label"],
        report_month=pack["report_month"],
        blocks=tuple(content_blocks),
    )
    doc_ref = put_json_artifact(deps.artifacts, record(report_doc))
    created_at = deps.clock()

    snapshot = s.ReportSnapshot(
        snapshot_id=snapshot_id,
        session_id=session_uuid,
        report_version=rep_inputs.report_version,
        created_at=created_at,
        document_artifact=doc_ref,
        citations=rep_inputs.citations,
    )

    def _publish(tx: Any, _op: dict[str, Any], sess_raw: dict[str, Any]) -> None:
        if tx.get("report_snapshots", str(snapshot_id)) is None:
            register_session_artifact(
                tx,
                session_uuid,
                doc_ref,
                kind="report_snapshot",
                filename=f"report-v{rep_inputs.report_version}.json",
            )
            tx.put("report_snapshots", str(snapshot_id), record(snapshot), immutable=True)
        update(
            tx,
            "sessions",
            context.session_id,
            sess_raw,
            status=s.SessionStatus.COMPLETED.value,
            current_report_snapshot_id=str(snapshot_id),
            available_actions=["export_report", "reopen_unit"],
            updated_at=created_at.isoformat(),
        )
        tx.put(
            "operation_results",
            str(context.operation_id),
            {
                "operation_id": str(context.operation_id),
                "session_id": str(session_uuid),
                "snapshot_id": str(snapshot_id),
                "output_artifacts": [record(doc_ref)],
            },
            immutable=True,
        )

    context.publish(_publish)
    return report_doc


def enqueue_export(
    deps: SeasonalRuntime,
    session_id: UUID,
    command: s.CreateExportCommand,
) -> s.AcceptedOperation:
    fp = command_hash("create_export", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        validate_expected(command, session)
        if session.active_operation_id is not None:
            conflict("operation_in_progress", "An operation is already running.", session)
        if session.active_unit_id is not None:
            conflict(
                "review_incomplete",
                "Confirm the active section before creating exports.",
                session,
            )

        raw_snap = tx.get("report_snapshots", command.report_snapshot_id)
        if raw_snap is None or str(raw_snap.get("session_id")) != str(session_id):
            not_found(
                "snapshot_not_found",
                f"Report snapshot {command.report_snapshot_id} was not found.",
            )
        rep_inputs = s.ReportInputs.model_validate(
            require(tx, "report_inputs", command.report_snapshot_id)
        )
        op = new_operation(
            session,
            kind="export",
            request_id=command.request_id,
            created_at=deps.clock(),
            stage_count=1,
            dependencies=tuple(
                s.RevisionRef(
                    unit_id=u.unit.unit_id,
                    revision_id=u.confirmation.revision_id,
                    content_sha256=u.confirmation.content_sha256,
                )
                for u in rep_inputs.units
            ),
            extra={
                "snapshot_id": str(command.report_snapshot_id),
                "export_format": command.format,
            },
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.ASSEMBLING.value,
            active_operation_id=op["operation_id"],
            updated_at=deps.clock().isoformat(),
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "operation_id": op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"export:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def execute_export(
    deps: SeasonalRuntime,
    context: OperationContext,
) -> s.ReportExportRecord:
    """Render `report.docx`, `report-with-maps.docx`, or `artifacts.zip` from an immutable `ReportSnapshot`."""
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    snapshot_id = UUID(str(op_rec["snapshot_id"]))
    export_format: s.ExportFormat = op_rec.get("export_format", "docx")
    session_uuid = UUID(str(context.session_id))

    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_uuid), include_new=False)
    ) as tx:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_uuid))
        prep = s.AnalyticalPreparation.model_validate(require(tx, "preparation", session_uuid))
        rep_inputs = s.ReportInputs.model_validate(require(tx, "report_inputs", snapshot_id))
        snapshot = s.ReportSnapshot.model_validate(require(tx, "report_snapshots", snapshot_id))
        manifest = s.EvidenceManifest.model_validate(
            require(tx, "evidence", rep_inputs.evidence_version_id)
        )
        unit_input = rep_inputs.units[0]
        confirmed_rev = verified_revision(tx, deps, unit_input.confirmation.revision_id)

    pack = read_json_artifact(deps.artifacts, manifest.pack_artifact)
    assembled_doc = read_json_artifact(deps.artifacts, snapshot.document_artifact)

    if export_format == "docx":
        payload_bytes = render_seasonal_docx(
            deps,
            canonical_document=confirmed_rev.document,
            pack=pack,
            manifest=manifest,
            staged_maps=prep.staged_maps,
            include_maps=False,
        )
    elif export_format == "docx_with_maps":
        payload_bytes = render_seasonal_docx(
            deps,
            canonical_document=confirmed_rev.document,
            pack=pack,
            manifest=manifest,
            staged_maps=prep.staged_maps,
            include_maps=True,
        )
    elif export_format == "artifacts_zip":
        docx_plain = render_seasonal_docx(
            deps,
            canonical_document=confirmed_rev.document,
            pack=pack,
            manifest=manifest,
            staged_maps=prep.staged_maps,
            include_maps=False,
        )
        docx_maps = render_seasonal_docx(
            deps,
            canonical_document=confirmed_rev.document,
            pack=pack,
            manifest=manifest,
            staged_maps=prep.staged_maps,
            include_maps=True,
        )
        payload_bytes = build_artifacts_zip(
            deps,
            session=session,
            prep=prep,
            manifest=manifest,
            assembled_doc=assembled_doc,
            confirmed_revision=confirmed_rev,
            report_docx_bytes=docx_plain,
            report_with_maps_docx_bytes=docx_maps,
        )
    else:
        raise ValueError(f"Unsupported export format: {export_format!r}")

    filename, mime_type = EXPORT_FILENAMES[export_format]
    file_ref = deps.artifacts.put_immutable(payload_bytes, mime_type)
    sha256_hex = hashlib.sha256(payload_bytes).hexdigest()
    export_id = uuid4()
    created_at = deps.clock()

    export_record = s.ReportExportRecord(
        export_id=export_id,
        session_id=session_uuid,
        snapshot_id=snapshot_id,
        format=export_format,
        filename=filename,
        mime_type=mime_type,
        byte_length=len(payload_bytes),
        sha256=sha256_hex,
        artifact=file_ref,
        created_at=created_at,
    )

    def _publish(tx: Any, _op: dict[str, Any], sess_raw: dict[str, Any]) -> None:
        register_session_artifact(
            tx, session_uuid, file_ref, kind="report_export", filename=filename
        )
        tx.put("report_exports", str(export_id), record(export_record), immutable=True)
        update(
            tx,
            "sessions",
            context.session_id,
            sess_raw,
            status=s.SessionStatus.COMPLETED.value,
            available_actions=["export_report", "reopen_unit"],
            updated_at=created_at.isoformat(),
        )
        tx.put(
            "operation_results",
            str(context.operation_id),
            {
                "operation_id": str(context.operation_id),
                "session_id": str(session_uuid),
                "export_id": str(export_id),
                "output_artifacts": [record(file_ref)],
            },
            immutable=True,
        )

    context.publish(_publish)
    return export_record


def _build_output_view(
    tx: Any,
    deps: SeasonalRuntime,
    rep_inputs: s.ReportInputs,
    all_exports: list[s.ReportExportRecord],
    current_fingerprint: str | None,
) -> s.ReportOutputView:
    raw_snap = tx.get("report_snapshots", rep_inputs.snapshot_id)
    snap = s.ReportSnapshot.model_validate(raw_snap) if raw_snap is not None else None
    valid_exports: list[s.ReportExportRecord] = []
    unavailable_ids: list[UUID] = []
    for exp in all_exports:
        if exp.snapshot_id != rep_inputs.snapshot_id:
            continue
        try:
            deps.artifacts.verify_references(record(exp))
            valid_exports.append(exp)
        except StorageError:
            unavailable_ids.append(exp.export_id)
    valid_exports.sort(key=lambda item: item.created_at)
    return s.ReportOutputView(
        inputs=rep_inputs,
        snapshot=snap,
        current=(snap is not None and current_fingerprint == rep_inputs.fingerprint),
        exports=tuple(valid_exports),
        unavailable_export_ids=tuple(unavailable_ids),
    )


def get_report_status(
    deps: SeasonalRuntime,
    session_id: UUID,
) -> s.ReportStatus:
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)

        current_fp: str | None = None
        blocking_reason: str | None = None
        if session.active_operation_id is not None:
            blocking_reason = "operation_in_progress"
        try:
            _manifest, _prep, _units, _rev, current_fp = report_authority(
                tx, deps, session, verify_artifacts=False
            )
        except StorageConflict as exc:
            if blocking_reason is None:
                blocking_reason = exc.code

        inputs_list = [
            s.ReportInputs.model_validate(item)
            for item in scan_session_records(tx, "report_inputs", session_id)
        ]
        inputs_list.sort(key=lambda item: item.report_version, reverse=True)
        exports_list = [
            s.ReportExportRecord.model_validate(item)
            for item in scan_session_records(tx, "report_exports", session_id)
        ]
        outputs = [
            _build_output_view(tx, deps, inp, exports_list, current_fp)
            for inp in inputs_list
        ]

        current_snap_id: UUID | None = None
        for out in outputs:
            if out.current and out.snapshot is not None:
                current_snap_id = out.snapshot.snapshot_id
                break

        if current_snap_id is not None and blocking_reason is None:
            blocking_reason = "report_already_assembled"

        ops = scan_session_records(tx, "operations", session_id)
        ops.sort(key=lambda item: str(item.get("created_at", "")))
        active_op_summary: s.ReportOperationSummary | None = None
        if session.active_operation_id is not None:
            act_raw = tx.get("operations", session.active_operation_id)
            if act_raw is not None:
                active_op_summary = s.ReportOperationSummary(
                    operation_id=UUID(act_raw["operation_id"]),
                    kind=act_raw["kind"],
                    status=act_raw["status"],
                    attempt=int(act_raw.get("attempt", 1)),
                )

        retry_ops: list[s.ReportOperationSummary] = []
        if ops and ops[-1]["status"] in {"failed", "uncertain"} and ops[-1]["kind"] in {
            "assemble",
            "export",
        }:
            retry_ops.append(
                s.ReportOperationSummary(
                    operation_id=UUID(ops[-1]["operation_id"]),
                    kind=ops[-1]["kind"],
                    status=ops[-1]["status"],
                    attempt=int(ops[-1].get("attempt", 1)),
                )
            )

        eligible = blocking_reason is None and current_fp is not None and current_snap_id is None
        return s.ReportStatus(
            eligible=eligible,
            blocking_reason=blocking_reason,
            current_snapshot_id=current_snap_id,
            outputs=tuple(outputs),
            active_operation=active_op_summary,
            retry_operations=tuple(retry_ops),
        )


def get_report_preview(
    deps: SeasonalRuntime,
    session_id: UUID,
    snapshot_id: UUID,
) -> s.ReportPreview:
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)

        raw_inp = tx.get("report_inputs", snapshot_id)
        raw_snap = tx.get("report_snapshots", snapshot_id)
        if (
            raw_inp is None
            or raw_snap is None
            or str(raw_inp.get("session_id")) != str(session_id)
        ):
            not_found("snapshot_not_found", f"Report snapshot {snapshot_id} was not found.")

        rep_inputs = s.ReportInputs.model_validate(raw_inp)
        snap = s.ReportSnapshot.model_validate(raw_snap)
        current_fp: str | None = None
        try:
            _m, _p, _u, _r, current_fp = report_authority(
                tx, deps, session, verify_artifacts=False
            )
        except StorageConflict:
            current_fp = None

        exports_list = [
            s.ReportExportRecord.model_validate(item)
            for item in scan_session_records(tx, "report_exports", session_id)
        ]
        out_view = _build_output_view(tx, deps, rep_inputs, exports_list, current_fp)

    doc_dict = read_json_artifact(deps.artifacts, snap.document_artifact)
    report_doc = ReportDocument.model_validate(doc_dict)
    return s.ReportPreview(output=out_view, document=report_doc)


def read_export_download(
    deps: SeasonalRuntime,
    session_id: UUID,
    export_id: UUID,
) -> tuple[bytes, str, str]:
    raw_exp = deps.repository.read("report_exports", export_id)
    if raw_exp is None or str(raw_exp.get("session_id")) != str(session_id):
        not_found("export_not_found", f"Export {export_id} was not found.")
    exp = s.ReportExportRecord.model_validate(raw_exp)
    data = deps.artifacts.read_verified(exp.artifact)
    return data, exp.mime_type, exp.filename
