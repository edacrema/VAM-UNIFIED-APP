"""Atomically freeze confirmed map `EvidenceManifest`, `S1..Sn` map-signal citations, and single `ReviewUnit`."""

from __future__ import annotations

from datetime import date
from typing import Any
from uuid import UUID

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    put_json_artifact,
    read_json_artifact,
    register_session_artifact,
)
from app.services.seasonal_outlook.identity import (
    canonical_sha256,
    evidence_manifest_uuid,
    regional_unit_uuid,
    signal_source_uuid,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.documents.rich_text.schema import SourceCitation
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def _safe_iso_date(value: Any) -> date | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return date.fromisoformat(value.strip())
    except ValueError:
        return None


def prepare_workspace_node(
    deps: SeasonalRuntime,
    context: OperationContext,
    state: dict[str, Any],
) -> dict[str, Any]:
    """Permanently freeze `EvidenceManifest` from confirmed map evidence version and plan `ReviewUnit`."""
    _ = state
    session_uuid = UUID(str(context.session_id))
    stored_sess = deps.repository.read("sessions", context.session_id)
    if stored_sess is None:
        raise StorageConflict("record_not_found")
    sess_model = s.ReportSession.model_validate(stored_sess)

    # Idempotent reuse if manifest was already frozen on an earlier interrupted delivery.
    if sess_model.evidence_version_id is not None:

        def _reuse(tx: Any, _op: dict[str, Any], session: dict[str, Any]) -> None:
            if session["status"] != s.SessionStatus.READY_FOR_DRAFTING.value:
                update(
                    tx,
                    "sessions",
                    context.session_id,
                    session,
                    status=s.SessionStatus.READY_FOR_DRAFTING.value,
                    active_unit_id=None,
                    available_actions=["start_drafting"],
                    updated_at=deps.clock().isoformat(),
                )
            prep_raw = require(tx, "preparation", context.session_id)
            if prep_raw["status"] != "ready" or not prep_raw.get("frozen_evidence_ready"):
                update(
                    tx,
                    "preparation",
                    context.session_id,
                    prep_raw,
                    status="ready",
                    frozen_evidence_ready=True,
                )

        context.publish(_reuse)
        return {"session_id": str(context.session_id), "decision": "confirm"}

    ev_state = deps.repository.read("evidence_state", context.session_id) or {}
    confirmed_ver = int(
        sess_model.confirmed_evidence_version
        or ev_state.get("pending_version")
        or sess_model.latest_evidence_version
    )
    if confirmed_ver < 1:
        raise StorageConflict("missing_confirmed_evidence")

    ver_rec = s.EvidenceVersionRecord.model_validate(
        deps.repository.read("evidence_versions", f"{context.session_id}:v{confirmed_ver}")
    )
    confirmed_bundle = read_json_artifact(deps.artifacts, ver_rec.bundle_artifact)
    verified_sha = canonical_sha256(confirmed_bundle)
    if verified_sha != ver_rec.bundle_sha256:
        raise StorageConflict("evidence_digest_mismatch")

    prep_raw = deps.repository.read("preparation", context.session_id)
    assert prep_raw is not None
    prep_model = s.AnalyticalPreparation.model_validate(prep_raw)
    assert prep_model.pack is not None
    from app.services.seasonal_outlook.preparation_service import check_draft_eligibility

    eligible, reason = check_draft_eligibility(prep_model.pack, confirmed_bundle)
    if not eligible:
        raise StorageConflict(f"ineligible_for_drafting: {reason or 'incompatible evidence'}")
    pack_ref = (
        ArtifactRef.model_validate(prep_raw["pack_artifact"])
        if prep_raw.get("pack_artifact")
        else put_json_artifact(deps.artifacts, prep_model.pack)
    )

    manifest_id = evidence_manifest_uuid(session_uuid, confirmed_ver)
    unit_id = regional_unit_uuid(session_uuid)

    staged_by_fig = {m.figure_id: m for m in prep_model.staged_maps}
    pack_fig_notes = {
        f["figure_id"]: f["metadata_note"] for f in prep_model.pack.get("figures", [])
    }

    citations: list[SourceCitation] = []
    signal_details: list[s.SignalCitationDetail] = []
    citation_index = 1

    for map_reading in confirmed_bundle.get("maps", []):
        fig_id = str(map_reading["figure_id"])
        readability = str(map_reading.get("readability", "readable"))
        if readability == "unreadable":
            continue
        product_kind = str(map_reading.get("product_kind", "unknown"))
        period_as_read = str(map_reading.get("period_as_read", ""))
        variable = str(map_reading.get("variable", ""))
        metric = str(map_reading.get("metric", ""))
        units_val = map_reading.get("units")
        issue_date_str = map_reading.get("issue_date")
        pub_date = _safe_iso_date(issue_date_str)
        staged = staged_by_fig.get(fig_id)
        short_fig_label = staged.filename if staged else fig_id.rsplit("__", 1)[-1]

        for sig in map_reading.get("signals", []):
            ev_id = str(sig["evidence_id"])
            src_uuid = signal_source_uuid(session_uuid, ev_id)
            label = f"S{citation_index}"
            citation_index += 1

            mag = sig.get("magnitude_as_read")
            mag_suffix = f" ({mag})" if mag else ""
            raw_title = f"{sig['geography']}: {sig['signal']}{mag_suffix}"
            title = raw_title[:997] + "..." if len(raw_title) > 1000 else raw_title
            source_desc = f"{short_fig_label} · {product_kind} · {period_as_read}"[:1000]

            citations.append(
                SourceCitation(
                    source_id=src_uuid,
                    label=label,
                    provider="seasonal_map",
                    title=title,
                    source=source_desc,
                    published_date=pub_date,
                    url=None,
                )
            )
            signal_details.append(
                s.SignalCitationDetail(
                    source_id=src_uuid,
                    label=label,
                    evidence_id=ev_id,
                    figure_id=fig_id,
                    product_kind=product_kind,
                    variable=variable,
                    metric=metric,
                    units=str(units_val) if units_val is not None else None,
                    period_as_read=period_as_read,
                    issue_date=str(issue_date_str) if issue_date_str else None,
                    readability=readability,
                    geography=str(sig["geography"]),
                    signal=str(sig["signal"]),
                    magnitude_as_read=str(mag) if mag is not None else None,
                    legend_class=(
                        str(sig["legend_class"]) if sig.get("legend_class") is not None else None
                    ),
                    location_in_figure=str(sig.get("location_in_figure", "")),
                    confidence=str(sig.get("confidence", "medium")),
                    limitations=tuple(str(x) for x in sig.get("limitations", [])),
                    map_image=staged.image if staged else None,
                )
            )

    figure_evidence = tuple(
        s.FigureEvidence(
            figure_id=staged.figure_id,
            status="ready",
            image=staged.image,
            reason=pack_fig_notes.get(staged.figure_id, staged.note or staged.product_label),
        )
        for staged in prep_model.staged_maps
    )
    artifact_ids = tuple(
        dict.fromkeys(
            [
                str(ver_rec.bundle_artifact.artifact_id),
                str(pack_ref.artifact_id),
                *(
                    [str(sess_model.input_package_artifact.artifact_id)]
                    if sess_model.input_package_artifact
                    else []
                ),
                *(str(staged.image.artifact_id) for staged in prep_model.staged_maps),
            ]
        )
    )
    figure_ids = tuple(staged.figure_id for staged in prep_model.staged_maps)
    source_uuids = tuple(c.source_id for c in citations)

    planned_unit = s.ReviewUnit(
        unit_id=unit_id,
        session_id=session_uuid,
        evidence_version_id=manifest_id,
        revision=0,
        kind="regional_outlook",
        section_id="regional_outlook",
        title=f"{sess_model.region_label} Seasonal Outlook",
        status=s.UnitStatus.PENDING,
        drafting_position=0,
        document_position=0,
        figure_ids=figure_ids,
        evidence_artifact_ids=artifact_ids,
    )
    relevance = (
        s.RelevanceMapping(
            unit_id=unit_id,
            source_ids=source_uuids,
            figure_ids=figure_ids,
            artifact_ids=artifact_ids,
        ),
    )
    source_outcomes = (
        s.SourceOutcomeView(
            outcome_id=f"{session_uuid}:seasonal_map",
            provider="seasonal_map",
            status="succeeded",
            revision=1,
            sources=tuple(citations),
        ),
    )

    created_at = deps.clock()
    manifest = s.EvidenceManifest(
        evidence_version_id=manifest_id,
        session_id=session_uuid,
        created_at=created_at,
        confirmed_evidence_version=confirmed_ver,
        confirmed_evidence_sha256=verified_sha,
        confirmed_bundle_artifact=ver_rec.bundle_artifact,
        pack_artifact=pack_ref,
        input_package_artifact=sess_model.input_package_artifact,
        citations=tuple(citations),
        signal_details=tuple(signal_details),
        figures=figure_evidence,
        numerical_tables=prep_model.numerical_tables,
        relevance=relevance,
        source_outcomes=source_outcomes,
        limitations=sess_model.limitations,
        unit_plan=(planned_unit,),
    )

    def _publish(tx: Any, op: dict[str, Any], session: dict[str, Any]) -> None:
        register_session_artifact(tx, session_uuid, pack_ref, kind="input_pack")
        tx.put("evidence", str(manifest_id), record(manifest), immutable=True)
        tx.put("units", str(unit_id), record(planned_unit))

        cur_prep = require(tx, "preparation", context.session_id)
        update(
            tx,
            "preparation",
            context.session_id,
            cur_prep,
            status="ready",
            frozen_evidence_ready=True,
            confirmed_evidence_version=confirmed_ver,
        )
        cur_ev_state = require(tx, "evidence_state", context.session_id)
        update(
            tx,
            "evidence_state",
            context.session_id,
            cur_ev_state,
            pending_action=None,
            pending_operation_id=None,
            pending_comments=None,
        )
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            status=s.SessionStatus.READY_FOR_DRAFTING.value,
            evidence_version_id=str(manifest_id),
            confirmed_evidence_version=confirmed_ver,
            confirmed_evidence_sha256=verified_sha,
            ordered_unit_ids=[str(unit_id)],
            active_unit_id=None,
            available_actions=["start_drafting"],
            updated_at=created_at.isoformat(),
        )
        # Synchronize the running operation's `evidence_version_id` with the session's newly
        # frozen manifest so `OperationContext.publish`'s post-accept `fence` succeeds cleanly.
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            evidence_version_id=str(manifest_id),
        )
        tx.put(
            "operation_results",
            str(context.operation_id),
            {
                "operation_id": str(context.operation_id),
                "session_id": str(session_uuid),
                "evidence_version_id": str(manifest_id),
                "output_artifacts": [record(ver_rec.bundle_artifact)],
            },
            immutable=True,
        )

    context.publish(_publish)
    return {"session_id": str(context.session_id), "decision": "confirm"}
