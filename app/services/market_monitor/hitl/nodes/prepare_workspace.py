"""Atomically verify readiness and freeze `EvidenceManifest`, `S1..Sn` citations, and `ReviewUnit`s."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl import schemas as s
from app.services.market_monitor.hitl.contracts import transition_session
from app.services.market_monitor.hitl.identity import evidence_version_uuid
from app.services.market_monitor.hitl.preparation import read_json
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.source_service import articles
from app.services.market_monitor.hitl.workspace import (
    plan_units,
    read_evidence,
    readiness,
)
from app.services.market_monitor.hitl.report_models import SourceCitation
from app.shared.infrastructure.operation_runtime import OperationContext, now
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import record, require, update


def prepare_workspace(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    """Freeze one verified immutable `EvidenceManifest` and ordered `ReviewUnit` queue."""
    session_uuid_val = UUID(str(context.session_id))
    stored_session = deps.repository.read("sessions", context.session_id)
    if stored_session is None:
        raise StorageConflict("record_not_found")

    if stored_session.get("evidence_version_id"):
        evidence = read_evidence(deps, session_uuid_val)

        def reuse(tx: Any, op: Any, session: Any) -> None:
            if session["status"] != s.SessionStatus.READY_FOR_DRAFTING.value:
                update(
                    tx,
                    "sessions",
                    context.session_id,
                    session,
                    status=s.SessionStatus.READY_FOR_DRAFTING.value,
                    active_unit_id=None,
                    available_actions=["start_drafting"],
                    limitations=list(evidence.limitations),
                )
            current_prep = require(tx, "preparation", context.session_id)
            if (
                current_prep["status"] != "ready"
                or not current_prep.get("frozen_evidence_ready")
            ):
                update(
                    tx,
                    "preparation",
                    context.session_id,
                    current_prep,
                    status="ready",
                    frozen_evidence_ready=True,
                )

        context.publish(reuse)
        return

    def publish(tx: Any, op: Any, session: Any) -> None:
        prepared, profile, source, context_result, refs = readiness(tx, deps, session)
        assert prepared.profile is not None
        assert prepared.basket_definitions_table is not None
        assert prepared.selected_units is not None

        identity = evidence_version_uuid(session_uuid_val)
        selected = read_json(deps.artifacts, prepared.selected_units)
        table_artifact_ids = [
            prepared.basket_definitions_table.artifact_id,
            *(t.artifact.artifact_id for t in prepared.numerical_tables),
        ]
        units = plan_units(
            session_uuid_val,
            identity,
            selected,
            prepared.figures,
            table_artifact_ids,
        )

        retained_sources = articles(source)
        ordered_source_ids = tuple(src.source_id for src in retained_sources)
        mappings = tuple(
            s.RelevanceMapping(
                unit_id=unit.unit_id,
                source_ids=ordered_source_ids,
                figure_ids=unit.figure_ids,
                artifact_ids=unit.evidence_artifact_ids,
            )
            for unit in units
        )
        citations = tuple(
            SourceCitation(
                source_id=src.source_id,
                label=f"S{index + 1}",
                provider=src.provider,
                title=src.title,
                source=src.source,
                published_date=src.published_date,
                url=src.url,
            )
            for index, src in enumerate(retained_sources)
        )
        merged_limitations = tuple(
            dict.fromkeys(
                [
                    *(lim.message for lim in profile.limitations),
                    *context_result.limitations,
                ]
            )
        )

        evidence = s.EvidenceManifest(
            evidence_version_id=identity,
            session_id=session_uuid_val,
            created_at=now(),
            validated_scope_id=prepared.validated_scope_id,
            scope_sha256=prepared.scope_sha256,
            analytical_constraints_sha256=profile.analytical_constraints_sha256,
            analytical_profile=prepared.profile,
            basket_definitions_table=prepared.basket_definitions_table,
            analytical_version=session["analytical_version"],
            source_outcomes=source.outcomes,
            figures=tuple(
                s.FigureEvidence(
                    figure_id=fig.figure_id,
                    status="ready" if fig.status == "ready" else "not_applicable",
                    image=fig.image,
                    input_data=fig.input_data,
                    metadata=fig.metadata,
                    section_ids=fig.section_ids,
                    reason=fig.reason,
                )
                for fig in prepared.figures
            ),
            numerical_tables=prepared.numerical_tables,
            relevance=mappings,
            preparation=s.PreparationChecks(
                analysis_complete=True,
                basket_table_complete=True,
                numerical_tables_complete=True,
                sources_resolved=True,
                context_complete=True,
                applicable_figures_complete=True,
                artifacts_verified=True,
            ),
            acknowledged_failures=source.acknowledged_failures,
            citations=citations,
            limitations=merged_limitations,
            context_policy=context_result.policy,
            preparation_artifacts=refs,
            unit_plan=units,
        )
        tx.put("evidence", identity, record(evidence), immutable=True)
        for unit in units:
            tx.put("units", unit.unit_id, record(unit))

        next_status = transition_session(
            s.SessionStatus(session["status"]),
            "prepared",
            evidence_ready=True,
        )
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            evidence_version_id=str(identity),
            status=next_status.value,
            ordered_unit_ids=[str(u.unit_id) for u in units],
            active_unit_id=None,
            limitations=list(merged_limitations),
            available_actions=["start_drafting"],
        )

        current_prep = require(tx, "preparation", context.session_id)
        context_analysis_state = (
            "unavailable"
            if source.assessment_only
            else "limited"
            if source.acknowledged_failures
            else "integrated_drafting"
        )
        update(
            tx,
            "preparation",
            context.session_id,
            current_prep,
            status="ready",
            frozen_evidence_ready=True,
            retrieval="limited" if source.acknowledged_failures else "succeeded",
            context_analysis=context_analysis_state,
        )
        # Keep the running operation's evidence pointer synchronized with the session's newly
        # frozen `evidence_version_id` so the claim's final `fence` succeeds cleanly.
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            evidence_version_id=str(identity),
        )

    context.publish(publish)
