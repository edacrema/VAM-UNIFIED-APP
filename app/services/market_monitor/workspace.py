"""Preparation-time unit materialization and immutable evidence readiness verification."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal
from uuid import UUID

from app.services.market_monitor import schemas as s
from app.services.market_monitor.analytical_schemas import (
    BasketDefinitionsTable,
    MarketBulletinAnalysisProfile,
)
from app.services.market_monitor.contracts import validate_unit_plan
from app.services.market_monitor.i18n import t as i18n_t
from app.services.market_monitor.identity import unit_uuid
from app.services.market_monitor.preparation import read_json
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.source_schemas import SourceState
from app.services.market_monitor.source_service import articles
from app.shared.persistence.ports import StorageConflict, StorageError
from app.shared.persistence.records import record, require
from app.shared.types import ArtifactRef, Record

EXPECTED_NUMERICAL_TABLES: frozenset[str] = frozenset(
    {
        "market_bulletin_price_data.csv",
        "market_bulletin_price_data.json",
        "basket_series_national.csv",
        "basket_series_regional.csv",
        "commodity_statistics.csv",
    }
)


class RelevanceView(Record):
    evidence_version_id: UUID
    mappings: tuple[s.PublicRelevanceMapping, ...]


class UnitPlan(Record):
    evidence_version_id: UUID
    units: tuple[s.ReviewUnit, ...]


class PreparedContext(Record):
    limitations: tuple[str, ...] = ()
    template_version: str = "mb-integrated-context-v1"
    policy: Literal["integrated-drafting-v1"] = "integrated-drafting-v1"


def integrated_context(
    deps: MarketBulletinRuntime,
    source: SourceState,
    *,
    language: s.ReportLanguage = "en",
) -> tuple[PreparedContext, list[ArtifactRef]]:
    """Verify every retained article body; narrative interpretation belongs to Phase 3 drafting."""
    refs: list[ArtifactRef] = []
    limitations: list[str] = []
    for outcome in source.outcomes:
        if outcome.status == "failed":
            limitations.append(
                i18n_t(
                    language,
                    "limitation.source_failed_continued",
                    provider=outcome.provider,
                    diagnostic_code=outcome.diagnostic_code or "unavailable",
                )
            )
    available = articles(source)
    for item in available:
        if item.quality == "full_text" and (
            item.article is None
            or not deps.artifacts.read_verified(item.article).decode("utf-8").strip()
        ):
            raise StorageConflict("empty_full_text_artifact")
        if item.article is not None:
            refs.append(item.article)
    if not any(a.quality == "full_text" for a in available):
        limitations.append(i18n_t(language, "limitation.no_usable_article_text"))
    return (
        PreparedContext(
            template_version="mb-integrated-context-v1",
            policy="integrated-drafting-v1",
            limitations=tuple(dict.fromkeys(limitations)),
        ),
        refs,
    )


def plan_units(
    session_id: UUID,
    evidence_id: UUID,
    selected_raw: Sequence[Mapping[str, Any]],
    figures: Sequence[s.PreparedFigure],
    table_artifact_ids: Sequence[UUID],
) -> tuple[s.ReviewUnit, ...]:
    """Materialize pending `ReviewUnit` records from validated `PlannedUnitDescriptor`s."""
    descriptors = sorted(
        (s.PlannedUnitDescriptor.model_validate(item) for item in selected_raw),
        key=lambda d: d.drafting_position,
    )
    units: list[s.ReviewUnit] = []
    for desc in descriptors:
        uid = unit_uuid(session_id, desc.section_id)
        ready_figs = tuple(
            fig
            for fig in figures
            if fig.status == "ready"
            and (uid in fig.unit_ids or desc.section_id in fig.section_ids)
        )
        unit_artifacts = tuple(
            dict.fromkeys(
                [
                    *table_artifact_ids,
                    *(
                        ref.artifact_id
                        for fig in ready_figs
                        for ref in (fig.image, fig.input_data)
                        if ref is not None
                    ),
                ]
            )
        )
        units.append(
            s.ReviewUnit(
                session_id=session_id,
                unit_id=uid,
                revision=0,
                section_id=desc.section_id,
                kind=desc.kind,
                title=desc.title,
                module_id=desc.module_id,
                drafting_position=desc.drafting_position,
                document_position=desc.document_position,
                scope_instructions=desc.scope_instructions,
                status=s.UnitStatus.PENDING,
                evidence_version_id=evidence_id,
                evidence_artifact_ids=unit_artifacts,
                figure_ids=tuple(fig.figure_id for fig in ready_figs),
            )
        )
    validate_unit_plan(units)
    return tuple(units)


def readiness(
    tx: Any,
    deps: MarketBulletinRuntime,
    session: Mapping[str, Any],
) -> tuple[
    s.AnalyticalPreparation,
    MarketBulletinAnalysisProfile,
    SourceState,
    PreparedContext,
    tuple[ArtifactRef, ...],
]:
    """Verify every quantitative, chart, and external-source artifact before freezing evidence."""
    preparation = s.AnalyticalPreparation.model_validate(
        require(tx, "preparation", session["session_id"])
    )
    if preparation.analysis != "succeeded" or not all(
        (
            preparation.profile,
            preparation.basket_definitions_table,
            preparation.figure_jobs,
            preparation.selected_units,
        )
    ):
        raise StorageConflict("analysis_not_complete")
    assert preparation.profile is not None
    assert preparation.basket_definitions_table is not None
    assert preparation.figure_jobs is not None
    assert preparation.selected_units is not None

    if preparation.scope_sha256 != session["scope_sha256"]:
        raise StorageConflict("scope_snapshot_changed")

    profile = MarketBulletinAnalysisProfile.model_validate(
        read_json(deps.artifacts, preparation.profile)
    )
    if (
        profile.scope_sha256 != session["scope_sha256"]
        or not profile.analytical_constraints_sha256
    ):
        raise StorageConflict("analytical_profile_mismatch")
    BasketDefinitionsTable.model_validate(
        read_json(deps.artifacts, preparation.basket_definitions_table)
    )

    source = SourceState.model_validate(
        require(tx, "source_state", session["session_id"])
    )
    for outcome in source.outcomes:
        saved = require(tx, "source_outcomes", f"{outcome.outcome_id}:{outcome.revision}")
        if record(outcome) != {k: v for k, v in saved.items() if k != "session_id"}:
            raise StorageConflict("source_outcome_changed")

    failures = {
        (o.outcome_id, o.revision) for o in source.outcomes if o.status == "failed"
    }
    acks = {
        (a.outcome_id, a.outcome_revision) for a in source.acknowledged_failures
    }
    source_ids = {a.source_id for a in articles(source)}
    if (
        sorted(o.provider for o in source.outcomes) != ["reliefweb", "seerist"]
        or failures != acks
        or any(
            set(a.available_source_ids) != source_ids
            for a in source.acknowledged_failures
        )
    ):
        raise StorageConflict("sources_not_resolved")

    context_result, context_refs = integrated_context(
        deps, source, language=profile.scope.language
    )
    required: list[ArtifactRef] = [
        ArtifactRef.model_validate(session["scope_artifact"]),
        ArtifactRef.model_validate(session["dataset_artifact"]),
        preparation.profile,
        preparation.basket_definitions_table,
        preparation.figure_jobs,
        preparation.selected_units,
        *context_refs,
    ]

    jobs = read_json(deps.artifacts, preparation.figure_jobs)
    jobs_by_id = {str(job["figure_id"]): job for job in jobs}
    if {f.figure_id for f in preparation.figures} != set(jobs_by_id) or len(
        preparation.figures
    ) != len(jobs_by_id):
        raise StorageConflict("figure_inventory_incomplete")

    for figure in preparation.figures:
        if figure.status not in {"ready", "not_applicable"}:
            raise StorageConflict("figures_not_complete")
        job_status = jobs_by_id[figure.figure_id].get("status")
        if job_status == "ready_to_render" and figure.status != "ready":
            raise StorageConflict("required_figure_not_applicable")
        if job_status == "not_applicable" and figure.status != "not_applicable":
            raise StorageConflict("unexpected_ready_figure")
        required.extend(
            ref
            for ref in (figure.image, figure.input_data, figure.metadata)
            if ref is not None
        )

    if (
        {t.name for t in preparation.numerical_tables} != EXPECTED_NUMERICAL_TABLES
        or len(preparation.numerical_tables) != len(EXPECTED_NUMERICAL_TABLES)
    ):
        raise StorageConflict("numerical_tables_incomplete")
    required.extend(t.artifact for t in preparation.numerical_tables)

    for ref in required:
        deps.artifacts.read_verified(ref)

    deduped_refs = tuple({ref.artifact_id: ref for ref in required}.values())
    return preparation, profile, source, context_result, deduped_refs


def read_evidence(
    deps: MarketBulletinRuntime,
    session_id: UUID | str,
) -> s.EvidenceManifest:
    """Server-only read and digest verification of the frozen `EvidenceManifest`."""
    session = deps.repository.read("sessions", session_id)
    if not session:
        raise StorageConflict("record_not_found")
    identity = session.get("evidence_version_id")
    if not identity:
        raise StorageConflict("evidence_not_frozen")
    value = deps.repository.read("evidence", identity)
    if value is None or value.get("session_id") != str(session_id):
        raise StorageError("Frozen evidence record is inaccessible")
    evidence = s.EvidenceManifest.model_validate(value)
    refs: list[ArtifactRef] = [
        evidence.analytical_profile,
        evidence.basket_definitions_table,
        *(t.artifact for t in evidence.numerical_tables),
        *evidence.preparation_artifacts,
        *(
            ref
            for fig in evidence.figures
            for ref in (fig.image, fig.input_data, fig.metadata)
            if ref is not None
        ),
        *(
            src.article
            for outcome in evidence.source_outcomes
            for src in outcome.sources
            if src.article is not None
        ),
    ]
    for ref in {r.artifact_id: r for r in refs}.values():
        deps.artifacts.read_verified(ref)
    return evidence
