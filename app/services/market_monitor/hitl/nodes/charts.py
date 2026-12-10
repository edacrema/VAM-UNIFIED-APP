"""Serial deterministic chart jobs; verified ready figures survive mid-batch failures and retries."""

from __future__ import annotations

import base64
from collections.abc import Callable
from typing import Any

from app.services.market_monitor.hitl.preparation import (
    json_artifact,
    publish_artifact,
    read_json,
)
from app.services.market_monitor.hitl.render_worker import (
    RenderWorker,
    build_worker_job,
)
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def charts(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    renderer_factory: Callable[[], Any] = RenderWorker,
) -> None:
    """Render pending `ready_to_render` figure jobs serially via the isolated chart worker."""
    preparation = deps.repository.read("preparation", context.session_id)
    if preparation is None:
        raise StorageConflict("record_not_found")
    jobs = read_json(deps.artifacts, preparation["figure_jobs"])
    worker = renderer_factory()
    failed = False
    try:
        for job in jobs:
            preparation = deps.repository.read("preparation", context.session_id)
            assert preparation is not None
            figures = preparation["figures"]
            figure = next(
                f for f in figures if f["figure_id"] == job["figure_id"]
            )
            if (
                job.get("status") == "not_applicable"
                or figure["status"] == "not_applicable"
            ):
                continue
            if figure["status"] == "ready":
                for ref_key in ("image", "input_data", "metadata"):
                    deps.artifacts.read_verified(
                        ArtifactRef.model_validate(figure[ref_key])
                    )
                continue

            worker_job = build_worker_job(job, run_id=str(context.session_id))
            input_ref = json_artifact(deps.artifacts, worker_job)
            image: ArtifactRef | None = None
            metadata: ArtifactRef | None = None
            try:
                rendered = worker.run(worker_job)
                png_bytes = base64.b64decode(rendered["image"], validate=True)
                image = deps.artifacts.put_immutable(png_bytes, "image/png")
                metadata = json_artifact(deps.artifacts, rendered["metadata"])
                revised = {
                    **figure,
                    "status": "ready",
                    "input_data": record(input_ref),
                    "image": record(image),
                    "metadata": record(metadata),
                    "reason": None,
                }
            except Exception:  # noqa: BLE001
                failed = True
                revised = {
                    **figure,
                    "status": "failed",
                    "input_data": record(input_ref),
                    "reason": "Figure rendering failed; retry this operation",
                }

            def publish(
                tx: Any,
                op: Any,
                session: Any,
                revised: dict[str, Any] = revised,
                job_id: str = job["figure_id"],
                input_ref: ArtifactRef = input_ref,
                image: ArtifactRef | None = image,
                metadata: ArtifactRef | None = metadata,
            ) -> None:
                current = require(tx, "preparation", context.session_id)
                updated_figures = [
                    revised if f["figure_id"] == job_id else f
                    for f in current["figures"]
                ]
                update(
                    tx,
                    "preparation",
                    context.session_id,
                    current,
                    figures=updated_figures,
                    status="running",
                )
                publish_artifact(tx, context.session_id, input_ref)
                if revised["status"] == "ready" and image is not None and metadata is not None:
                    publish_artifact(tx, context.session_id, image)
                    publish_artifact(tx, context.session_id, metadata)

            context.publish(publish)
    finally:
        worker.close()

    def complete(tx: Any, op: Any, session: Any) -> None:
        current = require(tx, "preparation", context.session_id)
        update(
            tx,
            "preparation",
            context.session_id,
            current,
            status="failed" if failed else "partial",
        )

    context.publish(complete)
    if failed:
        raise RuntimeError(
            "Required figures failed; successful analysis and figures retained"
        )
