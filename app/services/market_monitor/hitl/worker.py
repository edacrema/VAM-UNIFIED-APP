"""Market Bulletin HITL graph selection, persisted-authority resume, and handler registration."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from langgraph.types import Command

from app.services.market_monitor.hitl.graph import full_review_graph, preparation_graph
from app.services.market_monitor.hitl.preparation_service import read_preparation
from app.services.market_monitor.hitl.report_service import run_assembly, run_export
from app.services.market_monitor.hitl.review_flow import policy
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import ReviewAction
from app.services.market_monitor.hitl.storage_policy import (
    FULL_REVIEW_NAMESPACE,
    PREPARATION_NAMESPACE,
)
from app.services.market_monitor.hitl.workspace import read_evidence
from app.shared.infrastructure.execution import LocalWorkerControl, OperationHandler
from app.shared.infrastructure.operation_runtime import OperationContext, fence
from app.shared.persistence.ports import CheckpointOwner, StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef


def local_worker(deps: MarketBulletinRuntime) -> LocalWorkerControl:
    """Narrow the dispatch port only at the local worker boundary."""
    if not isinstance(deps.executor, LocalWorkerControl):
        raise TypeError(
            "Local worker requires handler registration, recovery and runner control"
        )
    return deps.executor


def checkpoint_owner(context: OperationContext) -> CheckpointOwner:
    return CheckpointOwner(
        str(context.session_id),
        lambda tx: fence(tx, context.operation_id, context.token),
    )


def _output_refs(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    prepared: Any,
) -> tuple[ArtifactRef, ...]:
    if prepared.frozen_evidence_ready:
        return read_evidence(deps, UUID(str(context.session_id))).preparation_artifacts
    return (prepared.profile,) if prepared.profile is not None else ()


def build_handlers(
    deps: MarketBulletinRuntime,
    renderer_factory: Callable[[], Any] | None = None,
) -> dict[str, OperationHandler[OperationContext]]:
    """Build operation handlers for `mb-preparation-v1` and `mb-full-review-v1`."""
    handlers: dict[str, OperationHandler[OperationContext]] = {}

    def prepare(context: OperationContext) -> str:
        if deps.repository.read("operation_results", context.operation_id):
            read_preparation(deps, context.session_id)
            return "succeeded"

        stored_prep = deps.repository.read("preparation", context.session_id) or {}
        namespace = stored_prep.get("graph_namespace", PREPARATION_NAMESPACE)
        with deps.checkpoints.open(
            namespace,
            owner=checkpoint_owner(context),
        ) as saver:
            graph = preparation_graph(
                deps,
                context,
                saver,
                renderer_factory,
                namespace=namespace,
            )
            config = {
                "configurable": {
                    "thread_id": str(context.session_id),
                    "checkpoint_ns": "",
                }
            }
            snapshot = graph.get_state(config)
            try:
                sources = deps.repository.read("source_state", context.session_id)
                inputs: Any = (
                    Command(resume={"operation_id": str(context.operation_id)})
                    if snapshot.interrupts
                    and sources is not None
                    and str(sources.get("resume_operation_id")) == str(context.operation_id)
                    else None
                    if snapshot.next
                    else {"session_id": str(context.session_id)}
                )
                result = graph.invoke(
                    inputs,
                    config,
                    durability="sync",
                )
                if result.get("__interrupt__"):
                    return "awaiting_human"
            except Exception:

                def failed(tx: Any, op: Any, session: Any) -> None:
                    current = require(tx, "preparation", context.session_id)
                    update(
                        tx,
                        "preparation",
                        context.session_id,
                        current,
                        status="failed",
                        analysis=(
                            "failed"
                            if current.get("profile") is None
                            else "succeeded"
                        ),
                    )

                context.publish(failed)
                raise

        prepared = read_preparation(deps, context.session_id)
        output_refs = _output_refs(deps, context, prepared)

        def save_result(tx: Any, op: Any, session: Any) -> None:
            tx.put(
                "operation_results",
                context.operation_id,
                {
                    "session_id": str(context.session_id),
                    "preparation_revision": prepared.revision,
                    "profile": record(prepared.profile) if prepared.profile else None,
                    "output_artifacts": [record(ref) for ref in output_refs],
                },
                immutable=True,
            )

        context.publish(save_result)
        return "succeeded"

    def drafting(context: OperationContext) -> str:
        selected_policy = policy(deps.repository, context.session_id)
        if selected_policy is None:
            raise StorageConflict("full_review_required")
        namespace = str(selected_policy.get("namespace") or FULL_REVIEW_NAMESPACE)
        with deps.checkpoints.open(
            namespace,
            owner=checkpoint_owner(context),
        ) as saver:
            graph = full_review_graph(
                deps,
                context,
                saver,
                namespace=namespace,
            )
            config = {
                "configurable": {
                    "thread_id": str(context.session_id),
                    "checkpoint_ns": "",
                }
            }
            snapshot = graph.get_state(config)
            unit_id = snapshot.values.get("unit_id")
            review = deps.repository.read("reviews", unit_id) if unit_id else None
            if (
                snapshot.interrupts
                and review is not None
                and review.get("status") == "action_accepted"
            ):
                inputs: Any = Command(
                    resume=ReviewAction.model_validate(review["action"]).model_dump(
                        mode="json"
                    )
                )
            elif (
                snapshot.interrupts
                and review is not None
                and review.get("status") == "accepted"
            ):
                inputs = Command(
                    resume=ReviewAction(
                        action="confirm",
                        unit_id=UUID(str(unit_id)),
                        request_id=UUID(str(review["confirmation_request_id"])),
                        review_id=UUID(str(review["review_id"])),
                    ).model_dump(mode="json")
                )
            elif snapshot.interrupts:
                # Restoring an interrupted human review pause never replays generation.
                return "awaiting_human"
            else:
                op = deps.repository.read("operations", context.operation_id) or {}
                action_receipt = (
                    deps.repository.read("review_actions", op["review_action_id"])
                    if op.get("review_action_id")
                    else None
                )
                entry = (
                    ReviewAction.model_validate(action_receipt["action"]).model_dump(
                        mode="json"
                    )
                    if action_receipt is not None and action_receipt.get("action")
                    else {}
                )
                inputs = (
                    None
                    if snapshot.next
                    else {"session_id": str(context.session_id), "resume": entry}
                )
            result = graph.invoke(inputs, config, durability="sync")
            return "awaiting_human" if result.get("__interrupt__") else "succeeded"

    handlers["prepare"] = prepare
    handlers["context_retry"] = prepare
    handlers["draft"] = drafting
    handlers["confirm"] = drafting
    handlers["rewrite"] = drafting
    handlers["reopen"] = drafting
    handlers["assemble"] = lambda ctx: run_assembly(deps, ctx)
    handlers["export"] = lambda ctx: run_export(deps, ctx)
    return handlers


def register(
    deps: MarketBulletinRuntime,
    renderer_factory: Callable[[], Any] | None = None,
) -> None:
    """Register Market Bulletin HITL operation handlers onto a local worker executor."""
    local_worker(deps).handlers.update(build_handlers(deps, renderer_factory))
