"""Prepare and publish retained quantitative analysis, figure jobs and annex inputs."""

import re
from uuid import UUID, uuid5

from app.services.mfi_drafter.analysis import LEGACY_ANALYSIS_VERSION, build_assessment_profile
from app.services.mfi_drafter.analytical_schemas import MFIAnalysisConfig
from app.services.mfi_drafter.coverage import annex_blocks, evaluate_coverage
from app.services.mfi_drafter.evidence import section_specs
from app.services.mfi_drafter.preparation import NumericalArtifact, PreparedFigure
from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact, read_json
from app.services.mfi_drafter.render_worker import figure_jobs
from app.services.mfi_drafter.table_projection import build_mfi_raw_table_downloads
from app.shared.persistence.records import record, require, update


def prepare_analysis(deps, context):
    current = deps.repository.read("preparation", context.session_id)
    if current["analysis"] == "succeeded":
        # Verify and reuse the stored result when checkpoint advancement was interrupted.
        read_json(deps.artifacts, current["profile"])
        return
    loaded = read_json(deps.artifacts, current["loaded_input"])
    profile = build_assessment_profile(
        loaded["markets_data"],
        loaded["metric_summaries"],
        loaded,
        config=MFIAnalysisConfig.model_validate(current["configuration"]["analysis"]),
        # Pre-versioned preparations must not silently acquire new semantics on resume.
        analysis_version=current["configuration"].get("analysis_version", LEGACY_ANALYSIS_VERSION),
    ).model_dump(mode="json")
    state = {**loaded, "assessment_profile": profile, "run_id": context.session_id}
    jobs = figure_jobs(state)
    units = {family: section_specs(profile, family) for family in ("dimensions", "markets")}
    annex = [b.model_dump(mode="json") for b in annex_blocks(state)]
    coverage = evaluate_coverage(profile, annex)
    if not coverage["complete"]:
        raise ValueError("Analytical annex coverage is incomplete")
    tables = [
        NumericalArtifact(
            name=t["file_name"], artifact=deps.artifacts.put_immutable(t["data"], t["mime"])
        )
        for t in build_mfi_raw_table_downloads(profile)
    ]
    refs = {
        "profile": json_artifact(deps.artifacts, profile),
        "figure_jobs": json_artifact(deps.artifacts, jobs),
        "selected_units": json_artifact(deps.artifacts, units),
        "annex": json_artifact(deps.artifacts, annex),
        "annex_coverage": json_artifact(deps.artifacts, coverage),
    }
    figures = []
    for job in jobs:
        dimension = job["data"].get("name") if job["kind"] == "dimension" else None
        if job["figure_id"].startswith("priority_"):
            for item in profile["dimensions"]:
                slug = re.sub(
                    r"[^a-z0-9_]+",
                    "_",
                    item["dimension"].lower().replace(" ", "_").replace("&", "and"),
                ).strip("_")
                if job["figure_id"].startswith("priority_" + slug + "_"):
                    dimension = item["dimension"]
        dimension_specs = [
            u
            for u in units["dimensions"]
            if dimension is None
            or u.get("dimension") == dimension
            or u.get("section_id") == dimension
        ]
        unit_ids = tuple(
            uuid5(UUID(context.session_id), u["section_id"])
            for u in [*dimension_specs, *units["markets"]]
        )
        coverage_data = {"assessed_market_count": profile["assessed_market_count"]}
        if dimension:
            own = next(d for d in profile["dimensions"] if d["dimension"] == dimension)
            coverage_data["dimension"] = own["statistics"].get("coverage")
            coverage_data["metrics"] = {
                m["metric_id"]: m.get("coverage")
                for m in [*own.get("subsections", []), *own.get("drivers", [])]
            }
        figures.append(
            PreparedFigure(
                figure_id=job["figure_id"],
                status="pending",
                dimension_ids=(dimension,) if dimension else (),
                market_keys=tuple(m["market_key"] for m in loaded["markets_data"]),
                unit_ids=unit_ids,
                units=job["data"].get("unit", "MFI score (0–10)"),
                coverage=coverage_data,
            )
        )
    if not any(job["kind"] == "map" for job in jobs):
        figures.append(
            PreparedFigure(
                figure_id="geographic_map",
                status="not_applicable",
                reason="No usable market coordinates",
            )
        )

    def publish(tx, op, session):
        current = require(tx, "preparation", context.session_id)
        update(
            tx,
            "preparation",
            context.session_id,
            current,
            analysis="succeeded",
            status="running",
            **{key: record(ref) for key, ref in refs.items()},
            numerical_tables=[record(t) for t in tables],
            figures=[record(f) for f in figures],
        )
        for ref in [*refs.values(), *(t.artifact for t in tables)]:
            publish_artifact(tx, context.session_id, ref)

    context.publish(publish)
