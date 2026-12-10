"""Prepare and publish deterministic quantitative analysis, basket table, numerical tables, and figure jobs."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl.analysis import build_market_bulletin_analysis
from app.services.market_monitor.hitl.analytical_schemas import MBAnalysisConfig
from app.services.market_monitor.hitl.facts import (
    build_basket_definitions_table,
    build_figure_jobs,
    plan_review_units,
)
from app.services.market_monitor.hitl.preparation import (
    json_artifact,
    publish_artifact,
    read_json,
)
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import FrozenMarketDataset
from app.services.market_monitor.hitl.table_projection import (
    persist_raw_table_downloads,
)
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def prepare_analysis(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    """Compute zero-LLM Market Bulletin quantitative artifacts from the frozen scope dataset."""
    current = deps.repository.read("preparation", context.session_id)
    if current is None:
        raise StorageConflict("record_not_found")
    if current["analysis"] == "succeeded":
        # Verify and reuse already-published deterministic artifacts on checkpoint resume/retry.
        for key in (
            "profile",
            "basket_definitions_table",
            "figure_jobs",
            "selected_units",
        ):
            read_json(deps.artifacts, current[key])
        for table in current.get("numerical_tables", ()):
            deps.artifacts.read_verified(ArtifactRef.model_validate(table["artifact"]))
        return

    raw_dataset = read_json(deps.artifacts, current["dataset_artifact"])
    dataset = FrozenMarketDataset.model_validate(raw_dataset)
    if dataset.scope_sha256 != current["scope_sha256"]:
        raise StorageConflict("scope_snapshot_changed")

    cfg = MBAnalysisConfig.model_validate(current["configuration"].get("analysis") or {})
    session_uuid_val = UUID(str(context.session_id))

    profile = build_market_bulletin_analysis(dataset, config=cfg)
    basket_table = build_basket_definitions_table(profile)
    figure_jobs, prepared_figures = build_figure_jobs(
        profile,
        dataset,
        session_id=session_uuid_val,
        config=cfg,
    )
    planned_units = plan_review_units(
        profile,
        session_id=session_uuid_val,
        figure_jobs=figure_jobs,
    )
    tables = persist_raw_table_downloads(deps.artifacts, dataset, profile)

    refs = {
        "profile": json_artifact(deps.artifacts, profile.model_dump(mode="json")),
        "basket_definitions_table": json_artifact(
            deps.artifacts, basket_table.model_dump(mode="json")
        ),
        "figure_jobs": json_artifact(
            deps.artifacts, [job.model_dump(mode="json") for job in figure_jobs]
        ),
        "selected_units": json_artifact(
            deps.artifacts, [unit.model_dump(mode="json") for unit in planned_units]
        ),
    }

    def publish(tx: Any, op: Any, session: Any) -> None:
        stored = require(tx, "preparation", context.session_id)
        update(
            tx,
            "preparation",
            context.session_id,
            stored,
            analysis="succeeded",
            status="running",
            **{key: record(ref) for key, ref in refs.items()},
            numerical_tables=[record(t) for t in tables],
            figures=[record(f) for f in prepared_figures],
        )
        # Authorize ONLY user-downloadable table artifacts for session-scoped download.
        publish_artifact(tx, context.session_id, refs["basket_definitions_table"])
        for table in tables:
            publish_artifact(tx, context.session_id, table.artifact)

    context.publish(publish)
