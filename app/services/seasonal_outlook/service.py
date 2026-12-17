"""Read/query facade and session-authorized artifact streaming for HITL 2.0 Seasonal Outlook."""

from __future__ import annotations

from datetime import date
from typing import Any
from uuid import UUID

from app.services.seasonal_outlook import inputs
from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.contracts import not_found, unprocessable
from app.services.seasonal_outlook.preparation_service import scan_session_records
from app.services.seasonal_outlook.reviewer_warnings import (
    detect_seasonal_reviewer_warnings,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.persistence.ports import ArtifactScope
from app.shared.types import ArtifactRef


def get_service_info() -> s.ServiceInfo:
    region_views = tuple(
        s.RegionOptionView(
            region_id=reg["region_id"],
            label=reg["label"],
            option_label=inputs.region_option(reg),
            map_codes=tuple(reg.get("map_codes", ())),
            optional_map_codes=tuple(reg.get("optional_map_codes", ())),
            map_selection_note=reg.get("map_selection_note"),
            seasons=tuple(reg.get("seasons", ())),
        )
        for reg in inputs.regions()
    )
    return s.ServiceInfo(
        regions=region_views,
        products=dict(inputs.PRODUCTS),
    )


def preview_calendar(region_id: str, report_date: str) -> dict[str, Any]:
    reg = next((r for r in inputs.regions() if r["region_id"] == region_id), None)
    if reg is None:
        unprocessable("invalid_region", "Select a supported region.", field="region_id")
    try:
        parsed_date = date.fromisoformat(report_date)
    except ValueError:
        unprocessable("invalid_report_date", "report_date must be YYYY-MM-DD.", field="report_date")
    cal = inputs.calendar_for(reg, parsed_date)
    wanted_keys = inputs.checklist(cal)
    return {
        "region_id": region_id,
        "region_label": reg["label"],
        "report_date": report_date,
        "report_month": report_date[:7],
        "calendar": cal,
        "checklist_products": [
            {"product": k, "label": inputs.PRODUCTS[k]} for k in wanted_keys
        ],
        "all_excluded": all(item["mode"] == "excluded" for item in cal),
    }


def list_sessions(
    deps: SeasonalRuntime,
    *,
    cursor: str | None = None,
    limit: int = 50,
) -> s.SessionList:
    raw_items, next_cursor = deps.repository.list_sessions(cursor, min(max(1, limit), 100))
    sessions = [s.ReportSession.model_validate(item) for item in raw_items]
    sessions.sort(key=lambda item: item.updated_at, reverse=True)
    return s.SessionList(sessions=tuple(sessions), next_cursor=next_cursor)


def get_session(deps: SeasonalRuntime, session_id: UUID) -> s.ReportSession:
    raw = deps.repository.read("sessions", session_id)
    if raw is None:
        not_found("session_not_found", f"Session {session_id} was not found.")
    return s.ReportSession.model_validate(raw)


def get_preparation(deps: SeasonalRuntime, session_id: UUID) -> s.AnalyticalPreparation:
    raw_sess = deps.repository.read("sessions", session_id)
    if raw_sess is None:
        not_found("session_not_found", f"Session {session_id} was not found.")
    raw_prep = deps.repository.read("preparation", session_id)
    if raw_prep is None:
        not_found("preparation_not_found", f"Preparation for {session_id} was not found.")
    prep = s.AnalyticalPreparation.model_validate(raw_prep)

    # Reflect active operation completed_stages live during vision extraction/feedback.
    sess = s.ReportSession.model_validate(raw_sess)
    if sess.active_operation_id is not None:
        op = deps.repository.read("operations", sess.active_operation_id)
        if op is not None and op.get("completed_stages"):
            prep = prep.model_copy(
                update={"completed_stages": tuple(op.get("completed_stages", ()))}
            )
    return prep


def list_evidence_versions(
    deps: SeasonalRuntime,
    session_id: UUID,
) -> tuple[s.EvidenceVersionSummary, ...]:
    sess = get_session(deps, session_id)
    summaries: list[s.EvidenceVersionSummary] = []
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        for v_num in range(1, sess.latest_evidence_version + 1):
            raw = tx.get("evidence_versions", f"{session_id}:v{v_num}")
            if raw is None:
                continue
            rec = s.EvidenceVersionRecord.model_validate(raw)
            maps = rec.bundle.get("maps", []) if isinstance(rec.bundle, dict) else []
            sig_total = sum(
                len(m.get("signals", [])) for m in maps if isinstance(m, dict)
            )
            readable_total = sum(
                len(m.get("signals", []))
                for m in maps
                if isinstance(m, dict) and m.get("readability") != "unreadable"
            )
            summaries.append(
                s.EvidenceVersionSummary(
                    version_number=rec.version_number,
                    version_id=rec.version_id,
                    stage=rec.stage,
                    created_at=rec.created_at,
                    bundle_sha256=rec.bundle_sha256,
                    map_count=len(maps) if isinstance(maps, list) else 0,
                    signal_count=sig_total,
                    readable_signal_count=readable_total,
                    issue_resolution_count=len(rec.issue_resolutions),
                    feedback_resolution_count=len(rec.feedback_resolutions),
                    analyst_comments=rec.analyst_comments,
                )
            )
    return tuple(summaries)


def get_evidence_version(
    deps: SeasonalRuntime,
    session_id: UUID,
    version_number: int,
) -> s.EvidenceVersionRecord:
    _ = get_session(deps, session_id)
    raw = deps.repository.read("evidence_versions", f"{session_id}:v{version_number}")
    if raw is None:
        not_found(
            "evidence_version_not_found",
            f"Map evidence version V{version_number} was not found.",
        )
    return s.EvidenceVersionRecord.model_validate(raw)


def get_sources(deps: SeasonalRuntime, session_id: UUID) -> s.PublicSourceState:
    sess = get_session(deps, session_id)
    if sess.evidence_version_id is None:
        return s.PublicSourceState()
    raw_ev = deps.repository.read("evidence", sess.evidence_version_id)
    if raw_ev is None:
        return s.PublicSourceState()
    manifest = s.EvidenceManifest.model_validate(raw_ev)
    return s.PublicSourceState(
        outcomes=manifest.source_outcomes,
        retry_providers=(),
        citations=manifest.citations,
    )


def get_figures(deps: SeasonalRuntime, session_id: UUID) -> tuple[s.PreparedFigure, ...]:
    prep = get_preparation(deps, session_id)
    return prep.figures


def get_evidence_manifest(deps: SeasonalRuntime, session_id: UUID) -> s.EvidenceManifest:
    sess = get_session(deps, session_id)
    if sess.evidence_version_id is None:
        not_found("evidence_not_frozen", "Map evidence has not been frozen yet.")
    raw = deps.repository.read("evidence", sess.evidence_version_id)
    if raw is None:
        not_found("evidence_not_found", "Frozen evidence manifest was not found.")
    return s.EvidenceManifest.model_validate(raw)


def get_relevance(deps: SeasonalRuntime, session_id: UUID) -> s.RelevanceView:
    manifest = get_evidence_manifest(deps, session_id)
    return s.RelevanceView(
        evidence_version_id=manifest.evidence_version_id,
        relevance=manifest.relevance,
    )


def get_unit_plan(deps: SeasonalRuntime, session_id: UUID) -> s.UnitPlan:
    sess = get_session(deps, session_id)
    if sess.evidence_version_id is None:
        not_found("evidence_not_frozen", "Map evidence has not been frozen yet.")
    units: list[s.ReviewUnit] = []
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        for uid in sess.ordered_unit_ids:
            raw_u = tx.get("units", uid)
            if raw_u is not None:
                units.append(s.ReviewUnit.model_validate(raw_u))
    return s.UnitPlan(units=tuple(units))


def get_unit_detail(
    deps: SeasonalRuntime,
    session_id: UUID,
    unit_id: UUID,
) -> s.UnitDetail:
    sess = get_session(deps, session_id)
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_u = tx.get("units", unit_id)
        if raw_u is None or str(raw_u.get("session_id")) != str(session_id):
            not_found("unit_not_found", f"Unit {unit_id} was not found.")
        unit = s.ReviewUnit.model_validate(raw_u)
        working = (
            s.TextRevision.model_validate(tx.get("revisions", unit.working_revision_id))
            if unit.working_revision_id and tx.get("revisions", unit.working_revision_id)
            else None
        )
        confirmed = (
            s.TextRevision.model_validate(tx.get("revisions", unit.confirmed_revision_id))
            if unit.confirmed_revision_id and tx.get("revisions", unit.confirmed_revision_id)
            else None
        )
        history: list[s.TextRevision] = []
        for rev_id in unit.history_revision_ids:
            raw_r = tx.get("revisions", rev_id)
            if raw_r is not None:
                history.append(s.TextRevision.model_validate(raw_r))
        review_rec = tx.get("reviews", unit_id)
        review_id = (
            UUID(str(review_rec["review_id"]))
            if review_rec and review_rec.get("review_id")
            else None
        )
        citations: tuple[Any, ...] = ()
        manifest: s.EvidenceManifest | None = None
        if sess.evidence_version_id is not None:
            raw_ev = tx.get("evidence", sess.evidence_version_id)
            if raw_ev is not None:
                manifest = s.EvidenceManifest.model_validate(raw_ev)
                citations = manifest.citations
        raw_prep = tx.get("preparation", session_id)
        prep = s.AnalyticalPreparation.model_validate(raw_prep) if raw_prep is not None else None

    active_rev = working or confirmed
    warnings: tuple[Any, ...] = ()
    if active_rev is not None and manifest is not None:
        fig_notes = [m.note for m in (prep.staged_maps if prep is not None else ()) if m.note]
        if prep is not None and isinstance(prep.pack, dict):
            fig_notes.extend(
                str(f.get("metadata_note") or "")
                for f in prep.pack.get("figures", [])
                if isinstance(f, dict) and f.get("metadata_note")
            )
        warnings = detect_seasonal_reviewer_warnings(
            active_rev.document,
            manifest=manifest,
            region_id=sess.region_id,
            calendar=sess.calendar,
            session_notes=sess.notes,
            figure_notes=fig_notes,
        )

    return s.UnitDetail(
        unit=unit,
        working_revision=working,
        confirmed_revision=confirmed,
        review_id=review_id,
        history=tuple(history),
        allowed_citations=citations,
        reviewer_warnings=warnings,
    )


def _hydrate_public_operation(
    tx: Any,
    op_dict: dict[str, Any],
) -> s.PublicOperation:
    calls: list[s.ModelAttemptRecord] = []
    for call_id in op_dict.get("call_records", []):
        raw_call = tx.get("model_calls", call_id)
        if raw_call is not None:
            calls.append(s.ModelAttemptRecord.model_validate(raw_call))
    return s.PublicOperation(
        operation_id=UUID(str(op_dict["operation_id"])),
        session_id=UUID(str(op_dict["session_id"])),
        request_id=UUID(str(op_dict["request_id"])),
        kind=op_dict["kind"],
        status=op_dict["status"],
        attempt=int(op_dict.get("attempt", 1)),
        timeout_seconds=int(op_dict.get("timeout_seconds", 600)),
        lease_seconds=op_dict.get("lease_seconds"),
        retry_of=UUID(str(op_dict["retry_of"])) if op_dict.get("retry_of") else None,
        unit_id=UUID(str(op_dict["unit_id"])) if op_dict.get("unit_id") else None,
        created_at=op_dict["created_at"],
        started_at=op_dict.get("started_at"),
        ended_at=op_dict.get("ended_at"),
        completed_stages=tuple(op_dict.get("completed_stages", ())),
        active_stage=op_dict.get("active_stage"),
        failure_class=op_dict.get("failure_class"),
        failure_diagnostic=op_dict.get("failure_diagnostic"),
        error_message=op_dict.get("error_message"),
        calls=tuple(calls),
    )


def list_operations(
    deps: SeasonalRuntime,
    session_id: UUID,
) -> s.SessionOperations:
    _ = get_session(deps, session_id)
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_ops = scan_session_records(tx, "operations", session_id)
        raw_ops.sort(key=lambda item: str(item.get("created_at", "")), reverse=True)
        hydrated = tuple(_hydrate_public_operation(tx, item) for item in raw_ops)
    return s.SessionOperations(operations=hydrated, next_cursor=None)


def get_operation(
    deps: SeasonalRuntime,
    session_id: UUID,
    operation_id: UUID,
) -> s.PublicOperation:
    _ = get_session(deps, session_id)
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        raw_op = tx.get("operations", operation_id)
        if raw_op is None or str(raw_op.get("session_id")) != str(session_id):
            not_found("operation_not_found", f"Operation {operation_id} was not found.")
        return _hydrate_public_operation(tx, raw_op)


def read_authorized_artifact(
    deps: SeasonalRuntime,
    session_id: UUID,
    artifact_id: UUID | str,
) -> tuple[bytes, str, str | None]:
    _ = get_session(deps, session_id)
    reg = deps.repository.read("artifacts", str(artifact_id))
    if reg is None or str(reg.get("session_id")) != str(session_id):
        not_found("artifact_not_found", f"Artifact {str(artifact_id)!r} was not found for this session.")
    ref = ArtifactRef.model_validate(reg["artifact"])
    data = deps.artifacts.read_verified(ref)
    return data, ref.mime_type, reg.get("filename")
