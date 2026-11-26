"""Preparation-time unit plan and immutable evidence/readiness validation."""

from uuid import UUID, uuid5

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.contracts import validate_unit_plan
from app.services.mfi_drafter.coverage import evaluate_coverage
from app.services.mfi_drafter.preparation import AnalyticalPreparation
from app.services.mfi_drafter.preparation_service import read_json
from app.services.mfi_drafter.source_schemas import SourceState
from app.services.mfi_drafter.source_service import articles
from app.shared.persistence.ports import StorageConflict, StorageError
from app.shared.persistence.records import record, require
from app.shared.types import ArtifactRef, Record


class RelevanceView(Record):
    evidence_version_id: UUID
    mappings: tuple[s.RelevanceMapping, ...]


class UnitPlan(Record):
    evidence_version_id: UUID
    units: tuple[s.ReviewUnit, ...]


def plan_units(session, evidence_id, selected):
    specs = [("dimension", v) for v in selected["dimensions"]] + [
        ("market", v) for v in selected["markets"]
    ]
    specs += [
        ("country_context", {"section_id": "country_context", "title": "Country context"}),
        ("executive_summary", {"section_id": "executive_summary", "title": "Executive summary"}),
    ]
    units = []
    for position, (kind, spec) in enumerate(specs):
        units.append(
            s.ReviewUnit(
                session_id=session["session_id"],
                unit_id=uuid5(UUID(session["session_id"]), spec["section_id"]),
                revision=0,
                kind=kind,
                title=spec["title"],
                dimension_id=spec["section_id"] if kind == "dimension" else None,
                market_key=spec["section_id"] if kind == "market" else None,
                drafting_position=position,
                document_position=0
                if kind == "executive_summary"
                else 1
                if kind == "country_context"
                else position + 2,
                status="pending",
                evidence_version_id=evidence_id,
            )
        )
    validate_unit_plan(units)
    return tuple(units)


class PreparedContext(Record):
    findings: tuple[s.ContextFinding, ...] = ()
    limitations: tuple[str, ...] = ()
    template_version: str
    artifact: ArtifactRef | None = None
    policy: str


def integrated_context(deps, source):
    """Verify every retained article; interpretation is a drafting/review concern."""
    refs, limitations = [], []
    for outcome in source.outcomes:
        if outcome.status == "failed":
            limitations.append(
                f"{outcome.provider}: {outcome.diagnostic_code}; continued by analyst decision"
            )
    available = articles(source)
    for article in available:
        limitations.extend(f"{article.title}: {item}" for item in article.quality_limitations)
        if article.quality == "full_text":
            if (
                not article.article
                or not deps.artifacts.read_verified(article.article).decode("utf-8").strip()
            ):
                raise StorageConflict("empty_full_text_artifact")
        if article.article:
            refs.append(article.article)
    if not any(a.quality == "full_text" for a in available):
        limitations.append("No usable article text; draft from assessment evidence only")
    return PreparedContext(
        template_version="mfi-integrated-context-v1",
        policy="integrated-drafting-v1",
        limitations=tuple(dict.fromkeys(limitations)),
    ), refs


def readiness(tx, deps, session):
    preparation = AnalyticalPreparation.model_validate(
        require(tx, "preparation", session["session_id"])
    )
    if preparation.analysis != "succeeded" or not all(
        (
            preparation.profile,
            preparation.figure_jobs,
            preparation.selected_units,
            preparation.annex,
            preparation.annex_coverage,
        )
    ):
        raise StorageConflict("analysis_not_complete")
    profile = read_json(deps.artifacts, preparation.profile)
    if preparation.input_sha256 != session["input"]["sha256"]:
        raise StorageConflict("input_snapshot_changed")
    source = SourceState.model_validate(require(tx, "source_state", session["session_id"]))
    for outcome in source.outcomes:
        saved = require(tx, "source_outcomes", f"{outcome.outcome_id}:{outcome.revision}")
        if record(outcome) != {key: value for key, value in saved.items() if key != "session_id"}:
            raise StorageConflict("source_outcome_changed")
    failures = {(o.outcome_id, o.revision) for o in source.outcomes if o.status == "failed"}
    acks = {(a.outcome_id, a.outcome_revision) for a in source.acknowledged_failures}
    source_ids = {a.source_id for a in articles(source)}
    if (
        sorted(o.provider for o in source.outcomes) != ["reliefweb", "seerist"]
        or failures != acks
        or any(set(a.available_source_ids) != source_ids for a in source.acknowledged_failures)
    ):
        raise StorageConflict("sources_not_resolved")
    context_result, context_refs = integrated_context(deps, source)
    required = [
        ArtifactRef.model_validate(session["input"]),
        preparation.loaded_input,
        preparation.profile,
        preparation.figure_jobs,
        preparation.selected_units,
        preparation.annex,
        preparation.annex_coverage,
        *context_refs,
    ]
    jobs = read_json(deps.artifacts, preparation.figure_jobs)
    expected_figures = {job["figure_id"] for job in jobs}
    if not any(job["kind"] == "map" for job in jobs):
        expected_figures.add("geographic_map")
    if {f.figure_id for f in preparation.figures} != expected_figures:
        raise StorageConflict("figure_inventory_incomplete")
    for figure in preparation.figures:
        if figure.status not in {"ready", "not_applicable"}:
            raise StorageConflict("figures_not_complete")
        if figure.status == "not_applicable" and any(
            job["figure_id"] == figure.figure_id for job in jobs
        ):
            raise StorageConflict("required_figure_not_applicable")
        required += [ref for ref in (figure.image, figure.input_data, figure.metadata) if ref]
    expected_tables = {
        "mfi_canonical_tables.json",
        "mfi_dimension_raw.csv",
        "mfi_driver_raw.csv",
        "mfi_priority_market_raw.csv",
        "mfi_regional_raw.csv",
        "mfi_relevant_item_raw.csv",
        "mfi_subsection_raw.csv",
    }
    if {t.name for t in preparation.numerical_tables} != expected_tables or len(
        preparation.numerical_tables
    ) != 7:
        raise StorageConflict("numerical_tables_incomplete")
    required += [t.artifact for t in preparation.numerical_tables]
    annex = read_json(deps.artifacts, preparation.annex)
    coverage = evaluate_coverage(profile, annex)
    if not coverage["complete"] or coverage != read_json(
        deps.artifacts, preparation.annex_coverage
    ):
        raise StorageConflict("annex_coverage_incomplete")
    for ref in required:
        deps.artifacts.read_verified(ref)
    return (
        preparation,
        source,
        context_result,
        tuple({ref.artifact_id: ref for ref in required}.values()),
    )


def read_evidence(deps, session_id):
    session = deps.repository.read("sessions", session_id)
    if not session:
        raise StorageConflict("record_not_found")
    identity = session.get("evidence_version_id")
    if not identity:
        raise StorageConflict("evidence_not_frozen")
    value = deps.repository.read("evidence", identity)
    if value is None or value["session_id"] != str(session_id):
        raise StorageError("Frozen evidence record is inaccessible")
    evidence = s.EvidenceManifest.model_validate(value)
    refs = [
        evidence.analytical_profile,
        *evidence.numerical_tables,
        *evidence.preparation_artifacts,
        *(ref for f in evidence.figures for ref in (f.image, f.input_data) if ref),
        *(a.article for o in evidence.source_outcomes for a in o.sources if a.article),
    ]
    if evidence.context_analysis:
        refs.append(evidence.context_analysis)
    for ref in refs:
        deps.artifacts.read_verified(ref)
    return evidence
