"""Session setup, map upload validation, input-package archiving, and iterative map-evidence HITL commands."""

from __future__ import annotations

import hashlib
import io
import zipfile
from datetime import date
from typing import Any
from uuid import UUID, uuid4

from PIL import Image

from app.services.seasonal_outlook import engine, inputs
from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    encode_json_bytes,
    put_json_artifact,
    read_json_artifact,
    register_session_artifact,
)
from app.services.seasonal_outlook.contracts import (
    command_hash,
    conflict,
    not_found,
    payload_too_large,
    unprocessable,
    validate_expected,
)
from app.services.seasonal_outlook.identity import canonical_sha256, confirmation_uuid
from app.services.seasonal_outlook.model_contracts import (
    DEFAULT_TIMEOUT_SECONDS,
    lease_seconds_for_operation,
)
from app.services.seasonal_outlook.model_gateway import execute_stage_with_audit
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science import report_contract as rc
from app.services.seasonal_outlook.science.profiles import profiles
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import ArtifactScope
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef

MAX_MAPS = 12
MAX_TOTAL_MAP_BYTES = 50_000_000

_SUFFIX_TO_MIME = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".webp": "image/webp",
}


def scan_session_records(
    tx: Any,
    collection: str,
    session_id: UUID | str,
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    after = ""
    while True:
        batch = tx.scan(collection, session_id=str(session_id), after=after)
        items.extend(batch)
        if len(batch) < 100:
            return items
        # Determine primary key field from record or break safely.
        last = batch[-1]
        key = (
            last.get("operation_id")
            or last.get("revision_id")
            or last.get("call_id")
            or last.get("snapshot_id")
            or last.get("export_id")
            or last.get("version_id")
            or ""
        )
        if not key or str(key) <= after:
            return items
        after = str(key)


def new_operation(
    session: s.ReportSession | dict[str, Any],
    *,
    kind: s.OperationKind,
    request_id: UUID,
    created_at: Any,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    stage_count: int = 3,
    unit_id: UUID | None = None,
    expected_unit_revision: int | None = None,
    dependencies: tuple[s.RevisionRef, ...] = (),
    retry_of: UUID | None = None,
    attempt: int = 1,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    sess_dict = record(session) if isinstance(session, s.ReportSession) else session
    op_id = uuid4()
    lease_sec = lease_seconds_for_operation(stage_count, timeout_seconds)
    return {
        "operation_id": str(op_id),
        "session_id": str(sess_dict["session_id"]),
        "revision": 0,
        "request_id": str(request_id),
        "kind": kind,
        "status": "pending",
        "attempt": attempt,
        "timeout_seconds": timeout_seconds,
        "lease_seconds": lease_sec,
        "retry_of": str(retry_of) if retry_of else None,
        "unit_id": str(unit_id) if unit_id else None,
        "expected_session_revision": sess_dict["revision"] + 1,
        "expected_unit_revision": expected_unit_revision,
        "evidence_version_id": sess_dict.get("evidence_version_id"),
        "dependencies": [record(d) for d in dependencies],
        "created_at": created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at),
        "started_at": None,
        "ended_at": None,
        "deadline": None,
        "ownership_token": None,
        "external_started": False,
        "model_call_ids": [],
        "call_records": [],
        "request_artifacts": [],
        "response_artifacts": [],
        "output_artifacts": [],
        "completed_stages": [],
        "active_stage": None,
        "failure_class": None,
        "failure_diagnostic": None,
        "error_message": None,
        **(extra or {}),
    }


def check_draft_eligibility(
    pack: dict[str, Any],
    evidence_bundle: dict[str, Any],
) -> tuple[bool, str | None]:
    calendar = pack.get("calendar") or []
    eligible_cycles = [item for item in calendar if item.get("mode") != "excluded"]
    if not eligible_cycles:
        return False, "No eligible seasonal cycle for the selected report month."
    readable_maps = [
        m
        for m in evidence_bundle.get("maps", [])
        if m.get("readability") != "unreadable" and m.get("signals")
    ]
    if not readable_maps:
        return (
            False,
            "At least one readable map signal is required before freezing evidence for drafting.",
        )
    has_mode_compatible_signal = any(
        rc.is_product_compatible_with_mode(m.get("product_kind"), cycle.get("mode"))
        for cycle in eligible_cycles
        for m in readable_maps
    )
    if not has_mode_compatible_signal:
        eligible_modes = sorted({str(c.get("mode")) for c in eligible_cycles})
        found_kinds = sorted({str(m.get("product_kind", "unknown")) for m in readable_maps})
        if eligible_modes == ["past_only"]:
            return (
                False,
                "All eligible seasonal cycles are past_only, which requires at least one readable "
                f"observed map signal; current readable map kinds: {', '.join(found_kinds)}.",
            )
        if eligible_modes == ["future_only"]:
            return (
                False,
                "All eligible seasonal cycles are future_only, which requires at least one readable "
                f"forecast or mixed map signal; current readable map kinds: {', '.join(found_kinds)}.",
            )
        return (
            False,
            f"No readable map signal is compatible with eligible seasonal modes "
            f"({', '.join(eligible_modes)}); current readable map kinds: {', '.join(found_kinds)}.",
        )
    try:
        rc.draft_schema({"pack": pack, "evidence": evidence_bundle})
    except ValueError as exc:
        return False, str(exc)
    return True, None


def _build_input_package_zip(
    pack: dict[str, Any],
    staged_maps: tuple[s.StagedMap, ...],
    deps: SeasonalRuntime,
) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("input.json", encode_json_bytes(pack))
        for item in staged_maps:
            ext = {
                "image/png": ".png",
                "image/jpeg": ".jpg",
                "image/webp": ".webp",
            }[item.mime_type]
            raw = deps.artifacts.read_verified(item.image)
            archive.writestr(f"maps/{item.map_index:02}_{item.filename}", raw)
            archive.writestr(f"maps/{item.map_index:02}{ext}", raw)
    return buf.getvalue()


def create_session(
    deps: SeasonalRuntime,
    command: s.CreateSessionCommand,
) -> s.ReportSession:
    region = next((r for r in inputs.regions() if r["region_id"] == command.region_id), None)
    if region is None:
        unprocessable("invalid_region", "Select a supported Seasonal Outlook region.", field="region_id")

    try:
        cutoff = date.fromisoformat(command.report_date)
    except ValueError:
        unprocessable("invalid_report_date", "report_date must be a valid ISO calendar date.", field="report_date")
    if cutoff > deps.clock().date():
        unprocessable("future_cutoff_date", "The availability cutoff cannot be in the future.", field="report_date")

    calendar = inputs.calendar_for(region, cutoff)
    if all(entry["mode"] == "excluded" for entry in calendar):
        unprocessable(
            "all_seasons_excluded",
            "All seasonal cycles are excluded for this report month.",
            field="report_date",
        )
    if len(command.notes) > 10_000:
        unprocessable("notes_too_long", "Input notes exceed 10,000 characters.", field="notes")

    session_id = uuid4()
    request_id = command.request_id or uuid4()
    created_at = deps.clock()
    report_month = command.report_date[:7]
    report_title = (command.title or "").strip() or f"{region['label']} · {report_month}"

    limitations: list[str] = []
    if command.region_id == "eastern_africa_yemen":
        limitations.append(
            "AFY scope is Eastern Africa and Yemen only, without a Horn of Africa section. "
            "Yemen calendar represents highland summer rains; local calendars vary."
        )

    session = s.ReportSession(
        session_id=session_id,
        revision=0,
        created_at=created_at,
        updated_at=created_at,
        country=region["label"],
        report_title=report_title,
        region_id=command.region_id,
        region_label=region["label"],
        report_date=command.report_date,
        report_month=report_month,
        notes=command.notes,
        calendar=tuple(calendar),
        status=s.SessionStatus.CONFIGURING,
        limitations=tuple(limitations),
        available_actions=("upload_maps",),
    )
    preparation = s.AnalyticalPreparation(
        session_id=session_id,
        revision=0,
        status="configuring",
        retrieval="ready",
        context_analysis="ready",
        frozen_evidence_ready=False,
    )
    evidence_state = {
        "session_id": str(session_id),
        "revision": 0,
        "latest_version": 0,
        "pending_action": None,
        "pending_operation_id": None,
        "pending_comments": None,
        "pending_version": None,
        "pending_request_id": None,
        "feedback_round": 0,
    }

    fp = command_hash("create_session", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        tx.put("sessions", session_id, record(session))
        tx.put("preparation", session_id, record(preparation))
        tx.put("evidence_state", session_id, evidence_state)
        return record(session)

    saved, _ = deps.repository.command(
        "create_session",
        request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(include_new=False),
    )
    return s.ReportSession.model_validate(saved)


def _to_prepared_figures(staged_maps: tuple[s.StagedMap, ...]) -> tuple[s.PreparedFigure, ...]:
    return tuple(
        s.PreparedFigure(
            figure_id=item.figure_id,
            status="ready",
            units=item.product_label,
            coverage={
                "product": item.product_label,
                "filename": item.filename,
                "issue_date": item.issue_date or "As printed on map",
                "dimensions": f"{item.width} × {item.height} px",
                "note": item.note or "—",
            },
            filename=item.filename,
            product=item.product,
            product_label=item.product_label,
            note=item.note,
            issue_date=item.issue_date,
            mime_type=item.mime_type,
            byte_length=item.byte_length,
            width=item.width,
            height=item.height,
            image=item.image,
            reason=item.note or item.product_label,
        )
        for item in staged_maps
    )


def upload_map(
    deps: SeasonalRuntime,
    session_id: UUID,
    *,
    filename: str,
    data: bytes,
    product: str | None = None,
    note: str = "",
    issue_date: str | None = None,
) -> s.AnalyticalPreparation:
    if not data:
        unprocessable("empty_image", "Uploaded image is empty.", field="file")
    if len(data) > 30_000_000:
        payload_too_large("image_too_large", "Each image must contain between 1 byte and 30 MB.")

    try:
        suffix = inputs.inspect_image(data, filename)
    except ValueError as exc:
        unprocessable("invalid_image", str(exc), field="file")

    with Image.open(io.BytesIO(data)) as im:
        width, height = im.size

    mime_type = _SUFFIX_TO_MIME[suffix]
    resolved_product = (product or "").strip() or inputs.suggested_product(filename)
    if resolved_product not in inputs.PRODUCTS:
        unprocessable(
            "invalid_product",
            f"Unknown map product {resolved_product!r}.",
            field="product",
        )
    cleaned_note = note.strip()
    if len(cleaned_note) > 10_000:
        unprocessable("note_too_long", "Map caption/note exceeds 10,000 characters.", field="note")

    cleaned_issue_date: str | None = None
    if issue_date and issue_date.strip():
        cleaned_issue_date = issue_date.strip()
        try:
            date.fromisoformat(cleaned_issue_date)
        except ValueError:
            unprocessable(
                "invalid_issue_date",
                "issue_date must be a valid ISO calendar date (YYYY-MM-DD).",
                field="issue_date",
            )

    sha256_hex = hashlib.sha256(data).hexdigest()
    image_ref = deps.artifacts.put_immutable(data, mime_type)

    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=True)
    ) as tx:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        if session.status != s.SessionStatus.CONFIGURING or session.evidence_version_id is not None:
            conflict(
                "inputs_frozen",
                "Maps can only be uploaded before extraction starts.",
                session,
            )

        if cleaned_issue_date and date.fromisoformat(cleaned_issue_date) > date.fromisoformat(
            session.report_date
        ):
            unprocessable(
                "issue_date_after_cutoff",
                "An issue date is later than the availability cutoff.",
                field="issue_date",
            )

        prep = s.AnalyticalPreparation.model_validate(require(tx, "preparation", session_id))
        if len(prep.staged_maps) >= MAX_MAPS:
            unprocessable("too_many_maps", f"At most {MAX_MAPS} maps can be uploaded per session.")
        if any(m.sha256 == sha256_hex for m in prep.staged_maps):
            unprocessable("duplicate_image", "This exact map image has already been uploaded.")
        total_bytes = sum(m.byte_length for m in prep.staged_maps) + len(data)
        if total_bytes > MAX_TOTAL_MAP_BYTES:
            payload_too_large(
                "total_maps_too_large",
                "Combined uploaded map images cannot exceed 50 MB.",
            )

        next_index = len(prep.staged_maps) + 1
        case_prefix = f"{session.report_date}__{session.region_id}__{str(session_id)[:8]}"
        figure_id = f"{case_prefix}__f{next_index:02}"
        clean_name = filename.replace("\\", "/").rsplit("/", 1)[-1] or f"map_{next_index:02}{suffix}"
        staged = s.StagedMap(
            map_index=next_index,
            figure_id=figure_id,
            filename=clean_name,
            product=resolved_product,  # type: ignore[arg-type]
            product_label=inputs.PRODUCTS[resolved_product],
            note=cleaned_note,
            issue_date=cleaned_issue_date,
            mime_type=mime_type,  # type: ignore[arg-type]
            byte_length=len(data),
            sha256=sha256_hex,
            width=width,
            height=height,
            image=image_ref,
        )
        register_session_artifact(
            tx, session_id, image_ref, kind="map_image", filename=clean_name
        )
        next_maps = (*prep.staged_maps, staged)
        next_figures = _to_prepared_figures(next_maps)
        updated_prep = update(
            tx,
            "preparation",
            session_id,
            record(prep),
            staged_maps=[record(m) for m in next_maps],
            figures=[record(f) for f in next_figures],
        )
        update(
            tx,
            "sessions",
            session_id,
            record(session),
            updated_at=deps.clock().isoformat(),
            available_actions=["upload_maps", "start_extraction"],
        )
        return s.AnalyticalPreparation.model_validate(updated_prep)


def delete_map(
    deps: SeasonalRuntime,
    session_id: UUID,
    figure_id: str,
) -> s.AnalyticalPreparation:
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        if session.status != s.SessionStatus.CONFIGURING or session.evidence_version_id is not None:
            conflict(
                "inputs_frozen",
                "Maps cannot be removed after extraction has started.",
                session,
            )
        prep = s.AnalyticalPreparation.model_validate(require(tx, "preparation", session_id))
        remaining = [m for m in prep.staged_maps if m.figure_id != figure_id]
        if len(remaining) == len(prep.staged_maps):
            not_found("figure_not_found", f"Map figure {figure_id!r} was not found.")

        case_prefix = f"{session.report_date}__{session.region_id}__{str(session_id)[:8]}"
        reindexed = tuple(
            m.model_copy(
                update={
                    "map_index": idx,
                    "figure_id": f"{case_prefix}__f{idx:02}",
                }
            )
            for idx, m in enumerate(remaining, 1)
        )
        next_figures = _to_prepared_figures(reindexed)
        updated_prep = update(
            tx,
            "preparation",
            session_id,
            record(prep),
            staged_maps=[record(m) for m in reindexed],
            figures=[record(f) for f in next_figures],
        )
        update(
            tx,
            "sessions",
            session_id,
            record(session),
            updated_at=deps.clock().isoformat(),
            available_actions=["upload_maps", "start_extraction"] if reindexed else ["upload_maps"],
        )
        return s.AnalyticalPreparation.model_validate(updated_prep)


def start_extraction(
    deps: SeasonalRuntime,
    session_id: UUID,
    command: s.StartExtractCommand,
) -> s.AcceptedOperation:
    raw_sess = deps.repository.read("sessions", session_id)
    if raw_sess is None:
        not_found("session_not_found", f"Session {session_id} was not found.")
    raw_prep = deps.repository.read("preparation", session_id)
    assert raw_prep is not None
    prep_snapshot = s.AnalyticalPreparation.model_validate(raw_prep)
    sess_snapshot = s.ReportSession.model_validate(raw_sess)

    # Pre-validate pack and build immutable input-package.zip before opening SQL write transaction.
    if not prep_snapshot.staged_maps:
        if sess_snapshot.status == s.SessionStatus.CONFIGURING:
            unprocessable("no_maps_uploaded", "Upload at least one forecast map before starting extraction.")

    pack: dict[str, Any] | None = None
    pack_ref: ArtifactRef | None = None
    zip_ref: ArtifactRef | None = None
    if prep_snapshot.staged_maps:
        map_specs = [
            {
                "name": item.filename,
                "product": item.product,
                "note": item.note,
                "issue_date": item.issue_date,
                "object": {
                    "key": f"maps/{item.map_index:02}_{item.filename}",
                    "sha256": item.sha256,
                    "mime": item.mime_type,
                },
            }
            for item in prep_snapshot.staged_maps
        ]
        try:
            pack = inputs.prepare(
                sess_snapshot.region_id,
                sess_snapshot.report_date,
                sess_snapshot.notes,
                str(session_id),
                map_specs,
                today=deps.clock().date(),
            )
        except ValueError as exc:
            unprocessable("invalid_input_pack", str(exc))
        pack_ref = put_json_artifact(deps.artifacts, pack)
        zip_bytes = _build_input_package_zip(pack, prep_snapshot.staged_maps, deps)
        zip_ref = deps.artifacts.put_immutable(zip_bytes, "application/zip")

    fp = command_hash("start_extraction", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        if session.status != s.SessionStatus.CONFIGURING or session.active_operation_id is not None:
            conflict(
                "invalid_session_state",
                "Extraction has already been started for this session.",
                session,
            )
        prep = s.AnalyticalPreparation.model_validate(require(tx, "preparation", session_id))
        if not prep.staged_maps or pack is None or pack_ref is None or zip_ref is None:
            unprocessable("no_maps_uploaded", "Upload at least one forecast map before starting extraction.")

        register_session_artifact(tx, session_id, pack_ref, kind="input_pack", filename="input.json")
        register_session_artifact(
            tx, session_id, zip_ref, kind="input_package", filename="input-package.zip"
        )
        op = new_operation(
            session,
            kind="prepare",
            request_id=command.request_id,
            created_at=deps.clock(),
            timeout_seconds=command.timeout_seconds,
            stage_count=3,
        )
        num_table = s.NumericalTable(
            name="input-package.zip",
            label="Input package (maps + metadata ZIP)",
            artifact=zip_ref,
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.PREPARING.value,
            active_operation_id=op["operation_id"],
            input_package_artifact=record(zip_ref),
            limitations=pack["limitations"],
            available_actions=[],
            updated_at=deps.clock().isoformat(),
        )
        update(
            tx,
            "preparation",
            session_id,
            record(prep),
            status="running",
            timeout_seconds=command.timeout_seconds,
            pack=pack,
            pack_artifact=record(pack_ref),
            numerical_tables=[record(num_table)],
        )
        tx.put("operations", op["operation_id"], op)
        return {
            "operation_id": op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"extract:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def submit_evidence_feedback(
    deps: SeasonalRuntime,
    session_id: UUID,
    command: s.EvidenceFeedbackCommand,
) -> s.AcceptedOperation:
    fp = command_hash("evidence_feedback", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        validate_expected(command, session)
        if session.evidence_version_id is not None:
            conflict(
                "evidence_already_frozen",
                "Map evidence is permanently frozen for this session and cannot be revised.",
                session,
            )
        if (
            session.status != s.SessionStatus.AWAITING_EVIDENCE_REVIEW
            or session.active_operation_id is not None
        ):
            conflict(
                "evidence_not_awaiting_review",
                "Map evidence is not currently paused for analyst review.",
                session,
            )
        if command.version_number != session.latest_evidence_version:
            conflict(
                "stale_evidence_version",
                f"Feedback must target the latest map evidence version (V{session.latest_evidence_version}).",
                session,
            )

        ev_state = require(tx, "evidence_state", session_id)
        prep = require(tx, "preparation", session_id)
        next_round = int(ev_state.get("feedback_round", 0)) + 1

        op = new_operation(
            session,
            kind="evidence_feedback",
            request_id=command.request_id,
            created_at=deps.clock(),
            timeout_seconds=command.timeout_seconds,
            stage_count=1,
            extra={"feedback_round": next_round, "target_version": command.version_number},
        )
        update(
            tx,
            "evidence_state",
            session_id,
            ev_state,
            pending_action="feedback",
            pending_operation_id=op["operation_id"],
            pending_comments=command.comments,
            pending_version=command.version_number,
            pending_request_id=str(command.request_id),
            feedback_round=next_round,
        )
        update(
            tx,
            "preparation",
            session_id,
            prep,
            status="running",
            timeout_seconds=command.timeout_seconds,
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.PREPARING.value,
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
        f"evidence_feedback:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def confirm_evidence(
    deps: SeasonalRuntime,
    session_id: UUID,
    command: s.ConfirmEvidenceCommand,
) -> s.AcceptedOperation:
    if not command.confirmed:
        conflict("confirmation_required", "Explicitly check confirm (confirmed=true) to freeze map evidence.")

    fp = command_hash("confirm_evidence", record(command))

    def _accept(tx: Any) -> dict[str, Any]:
        raw_sess = tx.get("sessions", session_id)
        if raw_sess is None:
            not_found("session_not_found", f"Session {session_id} was not found.")
        session = s.ReportSession.model_validate(raw_sess)
        validate_expected(command, session)
        if session.evidence_version_id is not None:
            conflict(
                "evidence_already_frozen",
                "Map evidence has already been confirmed and frozen.",
                session,
            )
        if (
            session.status != s.SessionStatus.AWAITING_EVIDENCE_REVIEW
            or session.active_operation_id is not None
        ):
            conflict(
                "evidence_not_awaiting_review",
                "Map evidence is not currently paused for analyst confirmation.",
                session,
            )
        if command.version_number != session.latest_evidence_version or session.latest_evidence_version < 1:
            conflict(
                "stale_evidence_version",
                f"Confirm the latest map evidence version (V{session.latest_evidence_version}).",
                session,
            )

        version_key = f"{session_id}:v{command.version_number}"
        ev_version = s.EvidenceVersionRecord.model_validate(
            require(tx, "evidence_versions", version_key)
        )
        # Verify artifact integrity and digest before accepting confirmation.
        stored_bundle = read_json_artifact(deps.artifacts, ev_version.bundle_artifact)
        computed_sha = canonical_sha256(stored_bundle)
        if computed_sha != ev_version.bundle_sha256:
            conflict("evidence_digest_mismatch", "Stored map evidence digest failed verification.", session)

        prep = require(tx, "preparation", session_id)
        pack = prep.get("pack")
        if not isinstance(pack, dict):
            conflict("missing_input_pack", "Input pack is missing from preparation state.", session)

        eligible, reason = check_draft_eligibility(pack, stored_bundle)
        if not eligible:
            unprocessable(
                "ineligible_for_drafting",
                reason or "Confirmed evidence is not eligible for report drafting.",
            )

        conf_id = confirmation_uuid(session_id, session_id, command.request_id)
        conf_record = s.EvidenceConfirmationRecord(
            confirmation_id=conf_id,
            session_id=session_id,
            request_id=command.request_id,
            version_number=command.version_number,
            version_id=ev_version.version_id,
            evidence_sha256=computed_sha,
            confirmed_at=deps.clock(),
        )
        tx.put(
            "evidence_confirmations",
            str(conf_id),
            record(conf_record),
            immutable=True,
        )

        ev_state = require(tx, "evidence_state", session_id)
        op = new_operation(
            session,
            kind="evidence_confirm",
            request_id=command.request_id,
            created_at=deps.clock(),
            timeout_seconds=DEFAULT_TIMEOUT_SECONDS,
            stage_count=1,
            extra={
                "confirmed_version": command.version_number,
                "confirmed_sha256": computed_sha,
            },
        )
        update(
            tx,
            "evidence_state",
            session_id,
            ev_state,
            pending_action="confirm",
            pending_operation_id=op["operation_id"],
            pending_comments=None,
            pending_version=command.version_number,
            pending_request_id=str(command.request_id),
            confirmation_id=str(conf_id),
        )
        update(tx, "preparation", session_id, prep, status="running")
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=s.SessionStatus.PREPARING.value,
            active_operation_id=op["operation_id"],
            confirmed_evidence_version=command.version_number,
            confirmed_evidence_sha256=computed_sha,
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
        f"confirm_evidence:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


def retry_operation(
    deps: SeasonalRuntime,
    session_id: UUID,
    operation_id: UUID,
    command: s.RetryOperationCommand,
) -> s.AcceptedOperation:
    fp = command_hash(f"retry:{operation_id}", record(command))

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

        target_op = tx.get("operations", operation_id)
        if target_op is None or target_op.get("session_id") != str(session_id):
            not_found("operation_not_found", f"Operation {operation_id} was not found.")
        if target_op.get("status") not in {"failed", "uncertain"}:
            conflict(
                "operation_not_retryable",
                "Only failed or uncertain operations can be retried.",
                session,
            )
        if (
            command.expected_operation_attempt is not None
            and command.expected_operation_attempt != target_op.get("attempt", 1)
        ):
            conflict(
                "stale_operation_attempt",
                "Operation attempt count has changed.",
                session,
            )

        # Ensure no newer operation has superseded this failed operation.
        all_ops = scan_session_records(tx, "operations", session_id)
        all_ops.sort(key=lambda item: str(item.get("created_at", "")))
        if all_ops and all_ops[-1]["operation_id"] != str(operation_id):
            conflict(
                "operation_superseded",
                "An earlier failed operation cannot be retried after newer session actions.",
                session,
            )

        op_kind: s.OperationKind = target_op["kind"]
        # Post-confirmation operations must match current frozen evidence digest.
        if op_kind in {"draft", "rewrite", "confirm", "reopen", "assemble", "export"}:
            if session.evidence_version_id is None:
                conflict("evidence_not_frozen", "Evidence is not frozen for this session.", session)
            if str(session.evidence_version_id) != str(target_op.get("evidence_version_id")):
                conflict("stale_evidence", "Frozen evidence has changed since the failed operation.", session)
            manifest = s.EvidenceManifest.model_validate(
                require(tx, "evidence", session.evidence_version_id)
            )
            verified_bundle = read_json_artifact(deps.artifacts, manifest.confirmed_bundle_artifact)
            if (
                canonical_sha256(verified_bundle) != manifest.confirmed_evidence_sha256
                or session.confirmed_evidence_sha256 != manifest.confirmed_evidence_sha256
            ):
                conflict(
                    "evidence_digest_mismatch",
                    "Confirmed evidence hash no longer matches the frozen manifest.",
                    session,
                )

        resolved_timeout = command.timeout_seconds or int(
            target_op.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)
        )
        stage_count = 3 if op_kind in {"prepare", "draft"} else 1
        unit_uuid = UUID(target_op["unit_id"]) if target_op.get("unit_id") else None
        expected_unit_rev = None
        if unit_uuid is not None:
            unit_rec = require(tx, "units", unit_uuid)
            expected_unit_rev = unit_rec["revision"]

        extra_keys = {
            k: target_op[k]
            for k in (
                "feedback_round",
                "target_version",
                "confirmed_version",
                "confirmed_sha256",
                "rewrite_instruction",
                "base_revision_id",
                "confirm_revision_id",
                "snapshot_id",
                "export_format",
            )
            if k in target_op
        }
        next_op = new_operation(
            session,
            kind=op_kind,
            request_id=command.request_id,
            created_at=deps.clock(),
            timeout_seconds=resolved_timeout,
            stage_count=stage_count,
            unit_id=unit_uuid,
            expected_unit_revision=expected_unit_rev,
            dependencies=tuple(
                s.RevisionRef.model_validate(d) for d in target_op.get("dependencies", [])
            ),
            retry_of=operation_id,
            attempt=int(target_op.get("attempt", 1)) + 1,
            extra=extra_keys,
        )
        next_status = (
            s.SessionStatus.PREPARING.value
            if op_kind in {"prepare", "evidence_feedback", "evidence_confirm"}
            else s.SessionStatus.ASSEMBLING.value
            if op_kind in {"assemble", "export"}
            else s.SessionStatus.DRAFTING.value
        )
        updated_sess = update(
            tx,
            "sessions",
            session_id,
            record(session),
            status=next_status,
            active_operation_id=next_op["operation_id"],
            updated_at=deps.clock().isoformat(),
        )
        if op_kind in {"prepare", "evidence_feedback", "evidence_confirm"}:
            prep = require(tx, "preparation", session_id)
            update(
                tx,
                "preparation",
                session_id,
                prep,
                status="running",
                timeout_seconds=resolved_timeout,
            )
        if op_kind in {"evidence_feedback", "evidence_confirm"}:
            ev_state = require(tx, "evidence_state", session_id)
            expected_ev_action = "feedback" if op_kind == "evidence_feedback" else "confirm"
            update(
                tx,
                "evidence_state",
                session_id,
                ev_state,
                pending_action=ev_state.get("pending_action") or expected_ev_action,
                pending_operation_id=next_op["operation_id"],
            )
        elif op_kind in {"confirm", "rewrite", "reopen"} and unit_uuid is not None:
            review = require(tx, "reviews", unit_uuid)
            update(
                tx,
                "reviews",
                unit_uuid,
                review,
                pending_action=review.get("pending_action") or op_kind,
                pending_operation_id=next_op["operation_id"],
            )
        tx.put("operations", next_op["operation_id"], next_op)
        return {
            "operation_id": next_op["operation_id"],
            "session_id": str(session_id),
            "request_id": str(command.request_id),
            "session_revision": updated_sess["revision"],
        }

    outcome, replayed = deps.repository.command(
        f"retry:{session_id}",
        command.request_id,
        fp,
        record(command),
        _accept,
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False),
    )
    if not replayed:
        deps.executor.submit(session_id, UUID(outcome["operation_id"]))
    return s.AcceptedOperation(**outcome, replayed=replayed)


# --- Vision Stage Execution & Receipt Helpers (Used by preparation_graph nodes) ---


def build_vision_engine_state(
    deps: SeasonalRuntime,
    session_id: str,
) -> dict[str, Any]:
    prep = s.AnalyticalPreparation.model_validate(
        deps.repository.read("preparation", session_id)
    )
    assert prep.pack is not None
    images = [
        {
            "figure_id": fig["figure_id"],
            "canonical_figure_id": fig["figure_id"],
            "metadata_note": fig["metadata_note"],
            "mime": staged.mime_type,
            "sha256": staged.sha256,
            "artifact_ref": record(staged.image),
        }
        for fig, staged in zip(prep.pack["figures"], prep.staged_maps, strict=True)
    ]
    state: dict[str, Any] = {
        "pack": dict(prep.pack),
        "images": images,
        **profiles(),
    }

    # Populate completed vision receipts if any exist.
    v1_receipt = deps.repository.read("stage_receipts", f"{session_id}:init:extraction")
    if v1_receipt is not None:
        state["evidence_v1"] = read_json_artifact(deps.artifacts, v1_receipt["artifact"])
    rev_receipt = deps.repository.read("stage_receipts", f"{session_id}:init:review")
    if rev_receipt is not None:
        state["review"] = read_json_artifact(deps.artifacts, rev_receipt["artifact"])
    ref_receipt = deps.repository.read("stage_receipts", f"{session_id}:init:refinement")
    if ref_receipt is not None:
        ref_data = read_json_artifact(deps.artifacts, ref_receipt["artifact"])
        state["evidence"] = ref_data["evidence"]
        state["issue_resolutions"] = ref_data.get("issue_resolutions", [])

    # If later feedback versions exist (V3..Vk), load latest evidence as `evidence`.
    sess = s.ReportSession.model_validate(deps.repository.read("sessions", session_id))
    if sess.latest_evidence_version >= 2:
        latest_rec = deps.repository.read(
            "evidence_versions", f"{session_id}:v{sess.latest_evidence_version}"
        )
        if latest_rec is not None:
            ev_ver = s.EvidenceVersionRecord.model_validate(latest_rec)
            state["evidence"] = read_json_artifact(deps.artifacts, ev_ver.bundle_artifact)

    ev_state = deps.repository.read("evidence_state", session_id) or {}
    if ev_state.get("pending_comments"):
        state["analyst_comments"] = ev_state["pending_comments"]
    return state


def run_cached_or_live_vision_stage(
    deps: SeasonalRuntime,
    context: OperationContext,
    *,
    stage: str,
    round_key: str,
    namespace: str,
    request_builder: Any,
    accept_fn: Any,
    extract_receipt_payload: Any,
    on_publish: Any = None,
) -> dict[str, Any]:
    receipt_id = f"{context.session_id}:{round_key}:{stage}"
    existing = deps.repository.read("stage_receipts", receipt_id)
    if existing is not None:
        cached_payload = read_json_artifact(deps.artifacts, existing["artifact"])

        def _mark_reused(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
            completed = list(op.get("completed_stages", []))
            if stage not in completed:
                completed.append(stage)
                update(tx, "operations", context.operation_id, op, completed_stages=completed)
            if on_publish is not None:
                on_publish(tx, cached_payload)

        context.publish(_mark_reused)
        return cached_payload

    state = build_vision_engine_state(deps, str(context.session_id))
    stage_req = request_builder(state)
    op_rec = deps.repository.read("operations", context.operation_id) or {}
    timeout_seconds = int(op_rec.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS))

    accepted_state = execute_stage_with_audit(
        deps,
        context,
        stage=stage,
        profile="so_vision",
        instructions=stage_req["system"],
        payload=stage_req["payload"],
        response_schema=stage_req["schema"],
        timeout_seconds=timeout_seconds,
        images=stage_req["images"],
        accept_response=lambda resp: accept_fn(state, resp, namespace),
        audit_metadata={
            "contract_version": stage_req["contract_version"],
            "prompt_version": stage_req["prompt_version"],
            "effective_rules": stage_req["effective_rules"],
        },
    )

    receipt_payload = extract_receipt_payload(accepted_state)
    receipt_ref = put_json_artifact(deps.artifacts, receipt_payload)

    def _save_receipt(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
        register_session_artifact(tx, context.session_id, receipt_ref, kind=f"stage_{stage}")
        tx.put(
            "stage_receipts",
            receipt_id,
            {
                "receipt_id": receipt_id,
                "session_id": str(context.session_id),
                "revision": 0,
                "stage": stage,
                "round_key": round_key,
                "artifact": record(receipt_ref),
                "created_at": deps.clock().isoformat(),
            },
        )
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            output_artifacts=[*op.get("output_artifacts", []), record(receipt_ref)],
        )
        if on_publish is not None:
            on_publish(tx, receipt_payload)

    context.publish(_save_receipt)
    return receipt_payload


def publish_immutable_evidence_version(
    tx: Any,
    deps: SeasonalRuntime,
    *,
    session_id: str,
    version_number: int,
    stage: str,
    bundle: dict[str, Any],
    bundle_ref: ArtifactRef | None = None,
    visual_review: dict[str, Any] | None = None,
    issue_resolutions: list[dict[str, Any]] | None = None,
    analyst_comments: str | None = None,
    feedback_resolutions: list[dict[str, Any]] | None = None,
    allocations: list[dict[str, Any]] | None = None,
) -> s.EvidenceVersionRecord:
    version_key = f"{session_id}:v{version_number}"
    existing = tx.get("evidence_versions", version_key)
    if existing is not None:
        return s.EvidenceVersionRecord.model_validate(existing)

    resolved_ref = bundle_ref or put_json_artifact(deps.artifacts, bundle)
    bundle_sha = canonical_sha256(bundle)
    register_session_artifact(
        tx,
        session_id,
        resolved_ref,
        kind="evidence_version",
        filename=f"v{version_number}.json",
    )
    ver_record = s.EvidenceVersionRecord(
        session_id=UUID(str(session_id)),
        version_number=version_number,
        version_id=f"v{version_number}",
        stage=stage,  # type: ignore[arg-type]
        created_at=deps.clock(),
        bundle_sha256=bundle_sha,
        bundle_artifact=resolved_ref,
        bundle=bundle,
        visual_review=visual_review,
        issue_resolutions=tuple(issue_resolutions or ()),
        analyst_comments=analyst_comments,
        feedback_resolutions=tuple(feedback_resolutions or ()),
        allocations=tuple(allocations or ()),
    )
    tx.put("evidence_versions", version_key, record(ver_record), immutable=True)

    sess = require(tx, "sessions", session_id)
    prep = require(tx, "preparation", session_id)
    pack = prep.get("pack") or {}
    eligible, reason = check_draft_eligibility(pack, bundle)
    next_latest = max(int(sess.get("latest_evidence_version", 0)), version_number)
    update(
        tx,
        "sessions",
        session_id,
        sess,
        latest_evidence_version=next_latest,
        updated_at=deps.clock().isoformat(),
    )
    update(
        tx,
        "preparation",
        session_id,
        prep,
        latest_evidence_version=next_latest,
        draft_eligible=eligible,
        draft_ineligibility_reason=reason,
    )
    return ver_record
