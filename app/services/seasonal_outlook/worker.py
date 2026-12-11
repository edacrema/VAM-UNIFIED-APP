"""Seasonal Outlook HITL 2.0 worker handlers, lease-fenced checkpointer wiring, and deterministic report handlers."""

from __future__ import annotations

from typing import Any

from langgraph.types import Command

from app.services.seasonal_outlook.graph import full_review_graph, preparation_graph
from app.services.seasonal_outlook.nodes.assemble_report import assemble_report_node
from app.services.seasonal_outlook.report_service import execute_export
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.storage_policy import (
    FULL_REVIEW_NAMESPACE,
    PREPARATION_NAMESPACE,
)
from app.shared.infrastructure.execution import LocalWorkerControl, OperationHandler
from app.shared.infrastructure.operation_runtime import OperationContext, fence
from app.shared.persistence.ports import CheckpointOwner, StorageConflict
from app.shared.persistence.records import require, update


def local_worker(deps: SeasonalRuntime) -> LocalWorkerControl:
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


def build_handlers(
    deps: SeasonalRuntime,
) -> dict[str, OperationHandler[OperationContext]]:
    """Build operation handlers for `so-preparation-v1`, `so-full-review-v1`, `assemble`, and `export`."""
    handlers: dict[str, OperationHandler[OperationContext]] = {}

    def run_preparation(context: OperationContext) -> str:
        if deps.repository.read("operation_results", context.operation_id):
            return "succeeded"

        stored_prep = deps.repository.read("preparation", context.session_id) or {}
        namespace = str(stored_prep.get("graph_namespace") or PREPARATION_NAMESPACE)
        with deps.checkpoints.open(
            namespace,
            owner=checkpoint_owner(context),
        ) as saver:
            graph = preparation_graph(deps, context, saver, namespace=namespace)
            config = {
                "configurable": {
                    "thread_id": str(context.session_id),
                    "checkpoint_ns": "",
                }
            }
            snapshot = graph.get_state(config)
            op_rec = deps.repository.read("operations", context.operation_id) or {}
            op_kind = op_rec.get("kind")
            ev_state = deps.repository.read("evidence_state", context.session_id) or {}
            pending_action = ev_state.get("pending_action")
            pending_op_id = str(ev_state.get("pending_operation_id") or "")

            try:
                if (
                    snapshot.interrupts
                    and pending_action in {"feedback", "confirm"}
                    and pending_op_id == str(context.operation_id)
                ):
                    inputs: Any = Command(
                        resume={
                            "action": pending_action,
                            "operation_id": str(context.operation_id),
                        }
                    )
                elif snapshot.interrupts:
                    if (
                        op_kind in {"evidence_feedback", "evidence_confirm"}
                        or pending_action is not None
                    ):
                        raise StorageConflict("stale_review_resume")
                    return "awaiting_human"
                elif snapshot.next:
                    inputs = None
                else:
                    inputs = {"session_id": str(context.session_id)}

                result = graph.invoke(inputs, config, durability="sync")
                if result.get("__interrupt__"):
                    return "awaiting_human"
            except Exception:

                def _mark_prep_failed(tx: Any, _op: Any, _session: Any) -> None:
                    cur_prep = require(tx, "preparation", context.session_id)
                    if not cur_prep.get("frozen_evidence_ready"):
                        update(tx, "preparation", context.session_id, cur_prep, status="failed")

                context.publish(_mark_prep_failed)
                raise

        return "succeeded"

    def run_full_review(context: OperationContext) -> str:
        op_now = deps.repository.read("operations", context.operation_id) or {}
        if (
            op_now.get("kind") == "confirm"
            and deps.repository.read("operation_results", context.operation_id)
        ):
            return "succeeded"

        full_policy = deps.repository.read("full_review", context.session_id)
        if full_policy is None:
            raise StorageConflict("full_review_required")
        namespace = str(full_policy.get("namespace") or FULL_REVIEW_NAMESPACE)

        with deps.checkpoints.open(
            namespace,
            owner=checkpoint_owner(context),
        ) as saver:
            graph = full_review_graph(deps, context, saver, namespace=namespace)
            config = {
                "configurable": {
                    "thread_id": str(context.session_id),
                    "checkpoint_ns": "",
                }
            }
            snapshot = graph.get_state(config)
            if (
                snapshot.interrupts
                and deps.repository.read("operation_results", context.operation_id)
                and op_now.get("kind") in {"draft", "rewrite", "reopen"}
            ):
                return "awaiting_human"

            op_kind = op_now.get("kind")
            unit_id = str(
                op_now.get("unit_id")
                or snapshot.values.get("unit_id")
                or ""
            )
            review_rec = deps.repository.read("reviews", unit_id) if unit_id else None
            pending_action = review_rec.get("pending_action") if review_rec else None
            pending_op_id = (
                str(review_rec.get("pending_operation_id") or "")
                if review_rec
                else ""
            )

            if (
                snapshot.interrupts
                and pending_action in {"confirm", "rewrite", "reopen"}
                and pending_op_id == str(context.operation_id)
            ):
                inputs: Any = Command(
                    resume={
                        "action": pending_action,
                        "unit_id": unit_id,
                        "operation_id": str(context.operation_id),
                    }
                )
            elif snapshot.interrupts:
                if (
                    op_kind in {"confirm", "rewrite", "reopen"}
                    or pending_action is not None
                ):
                    raise StorageConflict("stale_review_resume")
                return "awaiting_human"
            elif snapshot.next:
                inputs = None
            elif op_kind == "reopen":
                if (
                    pending_action != "reopen"
                    or pending_op_id != str(context.operation_id)
                ):
                    raise StorageConflict("stale_review_resume")
                inputs = {
                    "session_id": str(context.session_id),
                    "unit_id": unit_id,
                    "resume": {
                        "action": "reopen",
                        "unit_id": unit_id,
                        "operation_id": str(context.operation_id),
                    },
                }
            else:
                inputs = {"session_id": str(context.session_id)}

            result = graph.invoke(inputs, config, durability="sync")
            return "awaiting_human" if result.get("__interrupt__") else "succeeded"

    def run_assemble(context: OperationContext) -> str:
        assemble_report_node(deps, context)
        return "succeeded"

    def run_export(context: OperationContext) -> str:
        execute_export(deps, context)
        return "succeeded"

    handlers["prepare"] = run_preparation
    handlers["evidence_feedback"] = run_preparation
    handlers["evidence_confirm"] = run_preparation
    handlers["draft"] = run_full_review
    handlers["confirm"] = run_full_review
    handlers["rewrite"] = run_full_review
    handlers["reopen"] = run_full_review
    handlers["assemble"] = run_assemble
    handlers["export"] = run_export
    return handlers


def register(deps: SeasonalRuntime) -> None:
    """Register Seasonal Outlook operation handlers onto a local worker executor."""
    local_worker(deps).handlers.update(build_handlers(deps))
