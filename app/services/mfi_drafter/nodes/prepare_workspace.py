"""Publish one verified immutable manifest and pending unit plan atomically."""

from uuid import UUID, uuid5

from app.services.mfi_drafter import prompt_policy
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.context_schemas import ContextStatus
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.preparation_service import read_json
from app.services.mfi_drafter.source_service import articles
from app.services.mfi_drafter.workspace import plan_units, read_evidence, readiness
from app.services.mfi_drafter.report_models import SourceCitation
from app.shared.persistence.records import record, require, update


def prepare_workspace(deps, context):
    if deps.repository.read("sessions", context.session_id).get("evidence_version_id"):
        evidence = read_evidence(deps, UUID(context.session_id))

        def reuse(tx, op, session):
            if session["status"] != "ready_for_drafting":
                update(
                    tx,
                    "sessions",
                    context.session_id,
                    session,
                    status="ready_for_drafting",
                    active_unit_id=None,
                    available_actions=["start_drafting"],
                    limitations=[
                        *evidence.limitations,
                        "Explicit start enables the limited P07 review slice",
                    ],
                )
            current = require(tx, "preparation", context.session_id)
            if current["status"] != "ready":
                update(
                    tx,
                    "preparation",
                    context.session_id,
                    current,
                    status="ready",
                    frozen_evidence_ready=True,
                )

        context.publish(reuse)
        return

    def publish(tx, op, session):
        prepared, source, analysis, refs = readiness(tx, deps, session)
        identity = uuid5(UUID(context.session_id), "frozen-evidence-v1")
        selected = read_json(deps.artifacts, prepared.selected_units)
        units = plan_units(session, identity, selected)
        mappings = []
        for unit in units:
            findings = tuple(
                f
                for f in analysis.findings
                if unit.kind in {"country_context", "executive_summary"}
                or unit.dimension_id in f.dimension_ids
                or unit.market_key in f.market_keys
            )
            own_sources = {i for f in findings for i in f.source_ids}
            if analysis.policy == "integrated-drafting-v1" or unit.kind in {
                "country_context",
                "executive_summary",
            }:
                own_sources = {a.source_id for a in articles(source)}
            figures = tuple(
                f
                for f in prepared.figures
                if unit.unit_id in f.unit_ids or unit.kind == "executive_summary"
            )
            mappings.append(
                s.RelevanceMapping(
                    unit_id=unit.unit_id,
                    source_ids=tuple(sorted(own_sources, key=str)),
                    finding_ids=tuple(f.finding_id for f in findings),
                    figure_ids=tuple(f.figure_id for f in figures),
                    artifact_ids=tuple(
                        dict.fromkeys(
                            [
                                *(t.artifact.artifact_id for t in prepared.numerical_tables),
                                *(
                                    ref.artifact_id
                                    for f in figures
                                    for ref in (f.image, f.input_data)
                                    if ref
                                ),
                            ]
                        )
                    ),
                )
            )
        evidence = s.EvidenceManifest(
            evidence_version_id=identity,
            session_id=context.session_id,
            created_at=now(),
            input_sha256=prepared.input_sha256,
            analytical_profile=prepared.profile,
            analytical_version=session["analytical_version"],
            source_outcomes=source.outcomes,
            findings=analysis.findings,
            figures=tuple(
                s.FigureEvidence(
                    figure_id=f.figure_id,
                    status=f.status,
                    image=f.image,
                    input_data=f.input_data,
                    reason=f.reason,
                )
                for f in prepared.figures
            ),
            numerical_tables=tuple(t.artifact for t in prepared.numerical_tables),
            relevance=tuple(mappings),
            preparation=s.PreparationChecks(
                analysis_complete=True,
                sources_resolved=True,
                context_complete=True,
                applicable_figures_complete=True,
                artifacts_verified=True,
            ),
            acknowledged_failures=source.acknowledged_failures,
            citations=tuple(
                SourceCitation(
                    source_id=a.source_id,
                    label=f"S{index + 1}",
                    provider=a.provider,
                    title=a.title,
                    source=a.source,
                    published_date=a.published_date,
                    url=a.url,
                )
                for index, a in enumerate(articles(source))
            ),
            limitations=analysis.limitations,
            context_analysis=analysis.artifact,
            context_policy=analysis.policy,
            preparation_artifacts=refs,
            unit_plan=units,
        )
        tx.put("evidence", identity, record(evidence), immutable=True)
        for unit in units:
            tx.put("units", unit.unit_id, record(unit))
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            evidence_version_id=str(identity),
            status="ready_for_drafting",
            ordered_unit_ids=[str(u.unit_id) for u in units],
            active_unit_id=None,
            prompt_version=session["prompt_version"]
            if prompt_policy.is_current(session)
            else analysis.template_version,
            limitations=[
                *analysis.limitations,
                "Explicit start enables the limited P07 review slice",
            ],
            available_actions=["start_drafting"],
        )
        current = require(tx, "preparation", context.session_id)
        if analysis.policy == "integrated-drafting-v1":
            tx.put(
                "context_status",
                context.session_id,
                record(ContextStatus(session_id=context.session_id, status="integrated_drafting")),
            )
        update(
            tx,
            "preparation",
            context.session_id,
            current,
            status="ready",
            frozen_evidence_ready=True,
            context_analysis="integrated_drafting"
            if analysis.policy == "integrated-drafting-v1"
            else current["context_analysis"],
        )
        # The same claim may finish after publishing the session's first evidence pointer.
        update(tx, "operations", context.operation_id, op, evidence_version_id=str(identity))

    context.publish(publish)
