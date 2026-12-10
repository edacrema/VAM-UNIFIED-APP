"""Transport-independent service facade for HITL Market Bulletin (Phases 1–4).

Exposes catalog, basket, reportable-month, two-step `validate_scope`, session lifecycle,
zero-LLM deterministic preparation (`mb-preparation-v1`), external source decision,
sequential full-review drafting & human review (`mb-full-review-v1`),
deterministic report assembly & multilingual DOCX export,
operation retry, and session-scoped allowlisted artifact reads over neutral ports.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl import (
    drafting as _drafting,
)
from app.services.market_monitor.hitl import (
    preparation_service,
    report_service,
    source_service,
)
from app.services.market_monitor.hitl import (
    review_flow as _review_flow,
)
from app.services.market_monitor.hitl import (
    revisions as _revisions,
)
from app.services.market_monitor.hitl import (
    schemas as s,
)
from app.services.market_monitor.hitl.analysis import build_market_bulletin_analysis
from app.services.market_monitor.hitl.analytical_schemas import (
    BasketDefinitionsTable,
    FigureJobSpec,
    MarketBulletinAnalysisProfile,
    MBAnalysisConfig,
)
from app.services.market_monitor.hitl.catalog_service import (
    archive_secondary_basket,
    get_cache_status,
    get_country_baskets,
    get_country_metadata,
    get_reportable_months,
    list_country_basket_history,
    list_country_commodities,
    list_supported_countries,
    refresh_reportable_months,
    save_country_basket,
)
from app.services.market_monitor.hitl.contracts import ContractError
from app.services.market_monitor.hitl.facts import (
    build_basket_definitions_table,
    build_figure_jobs,
    plan_review_units,
)
from app.services.market_monitor.hitl.identity import canonical_json_bytes
from app.services.market_monitor.hitl.preparation import read_json
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import (
    AcceptedOperation,
    AnalyticalPreparation,
    ApiError,
    Command,
    ConfirmationEvent,
    ConfirmedUnit,
    ConfirmUnit,
    ConfirmUnitCommand,
    CreateSessionCommand,
    Download,
    ExportRequest,
    ExportRequestCommand,
    FigureList,
    FrozenMarketDataset,
    ModelSettingsSnapshot,
    NumericalArtifact,
    OperationRecord,
    PlannedUnitDescriptor,
    PreparedFigure,
    PublicEvidenceManifest,
    PublicOperation,
    ReopenUnit,
    ReopenUnitCommand,
    ReportExport,
    ReportInputs,
    ReportOutput,
    ReportPreview,
    ReportSession,
    ReportSnapshot,
    ReportStatus,
    RetryOperationCommand,
    ReviewAction,
    ReviewUnit,
    RewriteUnit,
    RewriteUnitCommand,
    SavedDraft,
    SaveDraft,
    SaveDraftCommand,
    ScopeValidationPreview,
    SessionList,
    SessionOperations,
    SourceDecisionCommand,
    StartDraft,
    StartDraftCommand,
    TextRevision,
    UnitDetail,
    ValidatedScopeRecord,
    ValidateScopeCommand,
    to_public_evidence_manifest,
    to_public_operation,
)
from app.services.market_monitor.hitl.scope_validation import validate_scope
from app.services.market_monitor.hitl.source_schemas import PublicSourceState
from app.services.market_monitor.hitl.table_projection import (
    persist_raw_table_downloads,
)
from app.services.market_monitor.hitl.workspace import (
    RelevanceView,
    UnitPlan,
)
from app.services.market_monitor.hitl.workspace import (
    read_evidence as _read_frozen_evidence,
)
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.types import ArtifactRef, Record, Sha256


class PreparedAnalysisBundle(Record):
    """Immutable deterministic evidence artifacts produced prior to session drafting."""

    validation_id: UUID
    scope_sha256: Sha256
    analytical_constraints_sha256: Sha256
    profile: MarketBulletinAnalysisProfile
    basket_definitions_table: BasketDefinitionsTable
    figure_jobs: tuple[FigureJobSpec, ...]
    figures: tuple[PreparedFigure, ...]
    planned_units: tuple[PlannedUnitDescriptor, ...]
    raw_table_downloads: tuple[NumericalArtifact, ...]
    analytical_profile_artifact: ArtifactRef
    basket_definitions_artifact: ArtifactRef
    figure_jobs_artifact: ArtifactRef
    selected_units_artifact: ArtifactRef


def _read_record(
    deps: MarketBulletinRuntime,
    collection: str,
    identity: UUID | str,
    session_id: UUID | str | None = None,
) -> dict[str, Any]:
    value = deps.repository.read(collection, identity)
    if value is None or (
        session_id is not None and value.get("session_id") != str(session_id)
    ):
        raise StorageConflict("record_not_found")
    return value


def read_validated_scope(
    deps: MarketBulletinRuntime,
    validation_id: UUID,
) -> ValidatedScopeRecord:
    """Load an immutable `validated_scopes` record or raise 404 `ContractError`."""
    stored = deps.repository.read("validated_scopes", validation_id)
    if stored is None:
        raise ContractError(
            404,
            ApiError(
                code="validated_scope_not_found",
                message=f"Validated scope {validation_id} was not found.",
            ),
        )
    return ValidatedScopeRecord.model_validate(stored)


def load_frozen_market_dataset(
    deps: MarketBulletinRuntime,
    validation_id: UUID,
) -> tuple[ValidatedScopeRecord, FrozenMarketDataset]:
    """Read and hash-verify the frozen market dataset for a validated scope."""
    record_obj = read_validated_scope(deps, validation_id)
    raw_bytes = deps.artifacts.read_verified(record_obj.dataset_artifact)
    dataset = FrozenMarketDataset.model_validate(json.loads(raw_bytes.decode("utf-8")))
    if dataset.scope_sha256 != record_obj.scope_sha256:
        raise ContractError(
            409,
            ApiError(
                code="scope_artifact_mismatch",
                message="Frozen dataset scope_sha256 does not match validated scope record.",
            ),
        )
    return record_obj, dataset


def prepare_deterministic_artifacts(
    deps: MarketBulletinRuntime,
    validation_id: UUID,
    *,
    session_id: UUID | None = None,
    config: MBAnalysisConfig | Mapping[str, Any] | None = None,
) -> PreparedAnalysisBundle:
    """Run the zero-LLM deterministic quantitative pipeline and persist immutable artifacts."""
    cfg = (
        config
        if isinstance(config, MBAnalysisConfig)
        else MBAnalysisConfig.model_validate(config or {})
    )
    validated_record, dataset = load_frozen_market_dataset(deps, validation_id)
    profile = build_market_bulletin_analysis(dataset, config=cfg)
    basket_table = build_basket_definitions_table(profile)
    figure_jobs, prepared_figures = build_figure_jobs(
        profile,
        dataset,
        session_id=session_id,
        config=cfg,
    )
    planned_units = plan_review_units(
        profile,
        session_id=session_id,
        figure_jobs=figure_jobs,
    )
    raw_downloads = persist_raw_table_downloads(deps.artifacts, dataset, profile)

    profile_ref = deps.artifacts.put_immutable(
        canonical_json_bytes(profile.model_dump(mode="json")),
        "application/json",
    )
    basket_table_ref = deps.artifacts.put_immutable(
        canonical_json_bytes(basket_table.model_dump(mode="json")),
        "application/json",
    )
    figure_jobs_ref = deps.artifacts.put_immutable(
        canonical_json_bytes([job.model_dump(mode="json") for job in figure_jobs]),
        "application/json",
    )
    selected_units_ref = deps.artifacts.put_immutable(
        canonical_json_bytes([unit.model_dump(mode="json") for unit in planned_units]),
        "application/json",
    )

    return PreparedAnalysisBundle(
        validation_id=validated_record.validation_id,
        scope_sha256=profile.scope_sha256,
        analytical_constraints_sha256=profile.analytical_constraints_sha256,
        profile=profile,
        basket_definitions_table=basket_table,
        figure_jobs=tuple(figure_jobs),
        figures=tuple(prepared_figures),
        planned_units=planned_units,
        raw_table_downloads=raw_downloads,
        analytical_profile_artifact=profile_ref,
        basket_definitions_artifact=basket_table_ref,
        figure_jobs_artifact=figure_jobs_ref,
        selected_units_artifact=selected_units_ref,
    )


def create_session(
    deps: MarketBulletinRuntime,
    command: CreateSessionCommand,
) -> AcceptedOperation:
    """Create a durable Market Bulletin HITL session and dispatch `mb-preparation-v1`."""
    return preparation_service.create_session(deps, command)


def list_sessions(
    deps: MarketBulletinRuntime,
    cursor: str | None = None,
    limit: int = 20,
) -> SessionList:
    """List persisted Market Bulletin sessions with verified input/evidence integrity."""
    sessions, next_cursor = deps.repository.list_sessions(cursor, limit)
    for item in sessions:
        deps.artifacts.read_verified(ArtifactRef.model_validate(item["scope_artifact"]))
        deps.artifacts.read_verified(
            ArtifactRef.model_validate(item["dataset_artifact"])
        )
        if item.get("evidence_version_id"):
            _read_frozen_evidence(deps, UUID(str(item["session_id"])))
    return SessionList(
        sessions=tuple(ReportSession.model_validate(x) for x in sessions),
        next_cursor=next_cursor,
    )


def read_session(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> ReportSession:
    """Read and verify a single `ReportSession`."""
    session = ReportSession.model_validate(_read_record(deps, "sessions", session_id))
    deps.artifacts.read_verified(session.scope_artifact)
    deps.artifacts.read_verified(session.dataset_artifact)
    if session.evidence_version_id is not None:
        _read_frozen_evidence(deps, session_id)
    return session


def read_preparation(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> AnalyticalPreparation:
    """Read and verify the session's `AnalyticalPreparation` record."""
    return preparation_service.read_preparation(deps, session_id)


def read_analysis_profile(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> MarketBulletinAnalysisProfile:
    """Read and validate the session's frozen `MarketBulletinAnalysisProfile`."""
    preparation = preparation_service.read_preparation(deps, session_id)
    if preparation.profile is None:
        raise StorageConflict("analysis_not_complete")
    return MarketBulletinAnalysisProfile.model_validate(
        read_json(deps.artifacts, preparation.profile)
    )


def read_basket_definitions_table(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> BasketDefinitionsTable:
    """Read and validate the session's localized `BasketDefinitionsTable`."""
    preparation = preparation_service.read_preparation(deps, session_id)
    if preparation.basket_definitions_table is None:
        raise StorageConflict("analysis_not_complete")
    return BasketDefinitionsTable.model_validate(
        read_json(deps.artifacts, preparation.basket_definitions_table)
    )


def list_figures(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    cursor: int = 0,
    limit: int = 50,
) -> FigureList:
    """List verified `PreparedFigure` items for a session."""
    figures = preparation_service.read_preparation(deps, session_id).figures
    return FigureList(
        figures=figures[cursor : cursor + limit],
        next_cursor=cursor + limit if cursor + limit < len(figures) else None,
    )


def read_public_sources(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> PublicSourceState:
    """Read browser-safe metadata-only source state (`PublicSourceState`)."""
    return source_service.read_public_sources(deps, session_id)


def read_evidence(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> PublicEvidenceManifest:
    """Read browser-safe frozen evidence manifest (`PublicEvidenceManifest`)."""
    return to_public_evidence_manifest(_read_frozen_evidence(deps, session_id))


def read_unit_plan(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> UnitPlan:
    """Read the ordered `ReviewUnit` plan for a prepared session."""
    evidence = _read_frozen_evidence(deps, session_id)
    return UnitPlan(
        evidence_version_id=evidence.evidence_version_id,
        units=tuple(
            ReviewUnit.model_validate(
                _read_record(deps, "units", unit.unit_id, session_id)
            )
            for unit in evidence.unit_plan
        ),
    )


def read_public_relevance(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    *,
    unit_id: UUID | None = None,
    section_id: str | None = None,
) -> RelevanceView:
    """Read unit-scoped public evidence relevance mappings (free of article blob IDs)."""
    evidence = _read_frozen_evidence(deps, session_id)
    matching_units = {
        u.unit_id
        for u in evidence.unit_plan
        if (unit_id is None or u.unit_id == unit_id)
        and (section_id is None or u.section_id == section_id)
    }
    return RelevanceView(
        evidence_version_id=evidence.evidence_version_id,
        mappings=tuple(
            s.PublicRelevanceMapping(
                unit_id=m.unit_id,
                source_ids=m.source_ids,
                figure_ids=m.figure_ids,
                artifact_ids=m.artifact_ids,
            )
            for m in evidence.relevance
            if m.unit_id in matching_units
        ),
    )


def list_operations(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    cursor: str = "",
    limit: int = 100,
) -> SessionOperations:
    """List operations for a session in deterministic lexical cursor order."""
    _read_record(deps, "sessions", session_id)
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(include_new=False)
    ) as tx:
        page = tx.scan("operations", session_id=session_id, after=cursor, limit=limit)
    return SessionOperations(
        operations=tuple(
            to_public_operation(OperationRecord.model_validate(v)) for v in page
        ),
        next_cursor=page[-1]["operation_id"] if len(page) == limit else None,
    )


def read_operation(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    operation_id: UUID,
) -> PublicOperation:
    """Read and verify a single `PublicOperation` belonging to `session_id`."""
    operation = OperationRecord.model_validate(
        _read_record(deps, "operations", operation_id, session_id)
    )
    for artifact in operation.output_artifacts:
        deps.artifacts.read_verified(artifact)
    return to_public_operation(operation)


def _session_artifact_filenames(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> dict[str, str | None]:
    """Return `{artifact_id: filename | None}` for all user-downloadable session artifacts."""
    session = _read_record(deps, "sessions", session_id)
    allowed: dict[str, str | None] = {}

    preparation = deps.repository.read("preparation", session_id)
    if preparation:
        basket_art = preparation.get("basket_definitions_table")
        if isinstance(basket_art, dict) and basket_art.get("artifact_id"):
            allowed[str(basket_art["artifact_id"])] = "basket_definitions_table.json"
        for table in preparation.get("numerical_tables", ()):
            art = table.get("artifact")
            if isinstance(art, dict) and art.get("artifact_id"):
                allowed[str(art["artifact_id"])] = table.get("name")
        for figure in preparation.get("figures", ()):
            if figure.get("status") == "ready":
                fig_id = figure.get("figure_id", "figure")
                img = figure.get("image")
                if isinstance(img, dict) and img.get("artifact_id"):
                    allowed[str(img["artifact_id"])] = f"{fig_id}.png"
                inp = figure.get("input_data")
                if isinstance(inp, dict) and inp.get("artifact_id"):
                    allowed[str(inp["artifact_id"])] = f"{fig_id}_input.json"
                meta = figure.get("metadata")
                if isinstance(meta, dict) and meta.get("artifact_id"):
                    allowed[str(meta["artifact_id"])] = f"{fig_id}_metadata.json"

    evidence_id = session.get("evidence_version_id")
    if evidence_id:
        evidence = deps.repository.read("evidence", evidence_id)
        if evidence and evidence.get("session_id") == str(session_id):
            basket_art = evidence.get("basket_definitions_table")
            if isinstance(basket_art, dict) and basket_art.get("artifact_id"):
                allowed.setdefault(
                    str(basket_art["artifact_id"]), "basket_definitions_table.json"
                )
            for table in evidence.get("numerical_tables", ()):
                art = table.get("artifact") if isinstance(table, dict) else None
                if isinstance(art, dict) and art.get("artifact_id"):
                    allowed.setdefault(str(art["artifact_id"]), table.get("name"))
            for figure in evidence.get("figures", ()):
                if figure.get("status") == "ready":
                    fig_id = figure.get("figure_id", "figure")
                    for key, suffix in (
                        ("image", ".png"),
                        ("input_data", "_input.json"),
                        ("metadata", "_metadata.json"),
                    ):
                        art = figure.get(key)
                        if isinstance(art, dict) and art.get("artifact_id"):
                            allowed.setdefault(
                                str(art["artifact_id"]), f"{fig_id}{suffix}"
                            )

    with deps.repository.transaction(
        artifact_scope=ArtifactScope(include_new=False)
    ) as tx:
        after = ""
        while True:
            page = tx.scan(
                "report_exports", session_id=session_id, after=after, limit=100
            )
            for export_rec in page:
                art = export_rec.get("artifact")
                if isinstance(art, dict) and art.get("artifact_id"):
                    allowed[str(art["artifact_id"])] = export_rec.get("filename")
            if len(page) < 100:
                break
            after = str(page[-1].get("export_id") or "")

    return allowed


def allowed_session_artifact_ids(
    deps: MarketBulletinRuntime,
    session_id: UUID,
) -> set[str]:
    """Return the strict allowlist of user-downloadable artifact IDs for `session_id`."""
    return set(_session_artifact_filenames(deps, session_id))


def read_session_artifact(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    artifact_id: UUID,
) -> Download:
    """Read a session-authorized user-facing artifact; rejects server-only article/prompt blobs."""
    allowed_map = _session_artifact_filenames(deps, session_id)
    if str(artifact_id) not in allowed_map:
        raise StorageConflict("record_not_found")
    value = _read_record(
        deps,
        "artifacts",
        f"{session_id}:{artifact_id}",
        session_id,
    )
    ref = ArtifactRef.model_validate(value["artifact"])
    if ref.mime_type == "text/plain":
        raise StorageConflict("record_not_found")
    return Download(
        content=deps.artifacts.read_verified(ref),
        mime_type=ref.mime_type,
        sha256=ref.sha256,
        filename=allowed_map[str(artifact_id)],
    )


def decide_context_sources(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: SourceDecisionCommand,
) -> AcceptedOperation:
    """Submit an analyst source-failure decision (`retry_failed` vs `continue_available`)."""
    return source_service.decide_context_sources(deps, session_id, command)


def retry_operation(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    operation_id: UUID,
    command: RetryOperationCommand,
) -> AcceptedOperation:
    """Create a fenced retry attempt for a failed or uncertain operation."""
    return preparation_service.retry_operation(deps, session_id, operation_id, command)


def start_drafting(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: StartDraftCommand,
) -> AcceptedOperation:
    """Enter `mb-full-review-v1` across all planned units and dispatch the first `draft` operation."""
    return _drafting.start_drafting(deps, session_id, command)


def read_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
) -> UnitDetail:
    """Read and hash-verify a `ReviewUnit`, its working/confirmed revisions, and history."""
    return _drafting.read_unit(deps, session_id, unit_id)


def save_draft(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: SaveDraftCommand,
) -> SavedDraft:
    """Synchronous optimistic-locked human draft save preserving exact verbatim analyst text."""
    return _revisions.save_draft(deps, session_id, unit_id, command)


def confirm_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: ConfirmUnitCommand,
) -> ConfirmedUnit:
    """Confirm the exact visible unit text and dispatch sequential review advancement."""
    return _revisions.confirm_unit(deps, session_id, unit_id, command)


def rewrite_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: RewriteUnitCommand,
) -> AcceptedOperation:
    """Save the analyst's current visible text + comment and dispatch a structured `rewrite` operation."""
    return _review_flow.rewrite_unit(deps, session_id, unit_id, command)


def reopen_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
    command: ReopenUnitCommand,
) -> AcceptedOperation:
    """Reopen a confirmed section for editing without model calls, suspending any active review."""
    return _review_flow.reopen_unit(deps, session_id, unit_id, command)


def assemble_report(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: Command,
) -> AcceptedOperation:
    """Accept an immutable report snapshot from confirmed units and dispatch deterministic assembly."""
    return report_service.assemble(deps, session_id, command)


def export_report(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: ExportRequestCommand,
) -> AcceptedOperation:
    """Dispatch a snapshot-bound `.docx` export operation."""
    return report_service.export(deps, session_id, command)


def get_reports(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    cursor: str = "",
    limit: int = 20,
) -> ReportStatus:
    """Read current report eligibility, assembled snapshots, verified DOCX exports, and retry candidates."""
    return report_service.status(deps, session_id, cursor, limit)


list_reports = get_reports


def get_report_preview(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    snapshot_id: UUID,
) -> ReportPreview:
    """Read and verify the assembled `ReportDocument` preview for a specific snapshot version."""
    return report_service.preview(deps, session_id, snapshot_id)


read_report_preview = get_report_preview


def download_report(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    export_id: UUID,
) -> Download:
    """Read and hash-verify an exported `.docx` report file belonging to `session_id`."""
    return report_service.download_report(deps, session_id, export_id)


__all__ = [
    "AcceptedOperation",
    "AnalyticalPreparation",
    "Command",
    "ConfirmUnit",
    "ConfirmUnitCommand",
    "ConfirmationEvent",
    "ConfirmedUnit",
    "CreateSessionCommand",
    "Download",
    "ExportRequest",
    "ExportRequestCommand",
    "FigureList",
    "ModelSettingsSnapshot",
    "PreparedAnalysisBundle",
    "PublicEvidenceManifest",
    "PublicOperation",
    "PublicSourceState",
    "RelevanceView",
    "ReopenUnit",
    "ReopenUnitCommand",
    "ReportExport",
    "ReportInputs",
    "ReportOutput",
    "ReportPreview",
    "ReportSession",
    "ReportSnapshot",
    "ReportStatus",
    "RetryOperationCommand",
    "ReviewAction",
    "ReviewUnit",
    "RewriteUnit",
    "RewriteUnitCommand",
    "SaveDraft",
    "SaveDraftCommand",
    "SavedDraft",
    "ScopeValidationPreview",
    "SessionList",
    "SessionOperations",
    "SourceDecisionCommand",
    "StartDraft",
    "StartDraftCommand",
    "TextRevision",
    "UnitDetail",
    "UnitPlan",
    "ValidateScopeCommand",
    "ValidatedScopeRecord",
    "allowed_session_artifact_ids",
    "archive_secondary_basket",
    "assemble_report",
    "confirm_unit",
    "create_session",
    "decide_context_sources",
    "download_report",
    "export_report",
    "get_cache_status",
    "get_country_baskets",
    "get_country_metadata",
    "get_report_preview",
    "get_reportable_months",
    "get_reports",
    "list_country_basket_history",
    "list_country_commodities",
    "list_figures",
    "list_operations",
    "list_reports",
    "list_sessions",
    "list_supported_countries",
    "load_frozen_market_dataset",
    "prepare_deterministic_artifacts",
    "read_analysis_profile",
    "read_basket_definitions_table",
    "read_evidence",
    "read_operation",
    "read_preparation",
    "read_public_relevance",
    "read_public_sources",
    "read_report_preview",
    "read_session",
    "read_session_artifact",
    "read_unit",
    "read_unit_plan",
    "read_validated_scope",
    "refresh_reportable_months",
    "reopen_unit",
    "retry_operation",
    "rewrite_unit",
    "save_country_basket",
    "save_draft",
    "start_drafting",
    "validate_scope",
]
