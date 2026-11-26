"""Serial deterministic chart jobs; completed images survive failures and retries."""

import base64

from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact, read_json
from app.services.mfi_drafter.render_worker import RenderWorker
from app.shared.persistence.records import record, require, update


def charts(deps, context, renderer_factory=RenderWorker):
    preparation = deps.repository.read("preparation", context.session_id)
    jobs = read_json(deps.artifacts, preparation["figure_jobs"])
    worker = renderer_factory()
    failed = False
    try:
        for job in jobs:
            preparation = deps.repository.read("preparation", context.session_id)
            figures = preparation["figures"]
            figure = next(f for f in figures if f["figure_id"] == job["figure_id"])
            if figure["status"] == "ready":
                from app.shared.types import ArtifactRef

                deps.artifacts.read_verified(ArtifactRef.model_validate(figure["image"]))
                continue
            input_ref = json_artifact(deps.artifacts, job)
            image = metadata = None
            try:
                rendered = worker.run(job)
                image = deps.artifacts.put_immutable(
                    base64.b64decode(rendered["image"], validate=True), "image/png"
                )
                metadata = json_artifact(deps.artifacts, rendered["metadata"])
                revised = {
                    **figure,
                    "status": "ready",
                    "input_data": record(input_ref),
                    "image": record(image),
                    "metadata": record(metadata),
                    "reason": None,
                }
            except Exception:
                failed = True
                revised = {
                    **figure,
                    "status": "failed",
                    "input_data": record(input_ref),
                    "reason": "Figure rendering failed; retry this job",
                }

            def publish(
                tx,
                op,
                session,
                revised=revised,
                job=job,
                input_ref=input_ref,
                image=image,
                metadata=metadata,
            ):
                current = require(tx, "preparation", context.session_id)
                updated = [
                    revised if f["figure_id"] == job["figure_id"] else f for f in current["figures"]
                ]
                update(
                    tx,
                    "preparation",
                    context.session_id,
                    current,
                    figures=updated,
                    status="running",
                )
                publish_artifact(tx, context.session_id, input_ref)
                if revised["status"] == "ready":
                    publish_artifact(tx, context.session_id, image)
                    publish_artifact(tx, context.session_id, metadata)

            context.publish(publish)
    finally:
        worker.close()

    def complete(tx, op, session):
        current = require(tx, "preparation", context.session_id)
        update(
            tx, "preparation", context.session_id, current, status="failed" if failed else "partial"
        )
        if not failed:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status="preparation_incomplete",
                limitations=[
                    "Article retrieval (P05) and context/readiness (P06) are not implemented"
                ]
                if current["graph_namespace"] == "mfi-preparation-v1"
                else session.get("limitations", []),
                available_actions=[],
            )

    context.publish(complete)
    if failed:
        raise RuntimeError("Required figures failed; successful analysis and figures retained")
