"""MFI graph selection, persisted-authority resume and handler registration."""

from langgraph.types import Command

from app.services.mfi_drafter.graph import preparation_graph
from app.services.mfi_drafter.operation_runtime import fence
from app.services.mfi_drafter.preparation_service import read_preparation
from app.services.mfi_drafter.runtime import MfiRuntime
from app.shared.infrastructure.execution import LocalWorkerControl
from app.shared.persistence.ports import CheckpointOwner
from app.shared.persistence.records import record, require, update


def local_worker(deps: MfiRuntime) -> LocalWorkerControl:
    """Narrow the dispatch port only at the local worker boundary."""
    if not isinstance(deps.executor, LocalWorkerControl):
        raise TypeError("Local worker requires handler registration, recovery and runner control")
    return deps.executor


def build_handlers(deps: MfiRuntime, renderer_factory=None):
    from app.services.mfi_drafter.report_service import run_assembly, run_export

    handlers = {}
    handlers["assemble"] = lambda context: run_assembly(deps, context)
    handlers["export"] = lambda context: run_export(deps, context)

    def prepare(context):
        if deps.repository.read("operation_results", context.operation_id):
            read_preparation(deps, context.session_id)
            return "succeeded"
        namespace = deps.repository.read("preparation", context.session_id).get(
            "graph_namespace", "mfi-preparation-v1"
        )
        with deps.checkpoints.open(namespace, owner=checkpoint_owner(context)) as saver:
            graph = preparation_graph(deps, context, saver, renderer_factory, namespace=namespace)
            config = {"configurable": {"thread_id": context.session_id, "checkpoint_ns": ""}}
            snapshot = graph.get_state(config)
            # Retry a failed node from its checkpoint; completed domain results are reusable.
            try:
                sources = deps.repository.read("source_state", context.session_id)
                inputs = (
                    Command(resume={"operation_id": context.operation_id})
                    if snapshot.interrupts
                    and sources
                    and sources.get("resume_operation_id") == context.operation_id
                    else None
                    if snapshot.next
                    else {"session_id": context.session_id}
                )
                result = graph.invoke(
                    inputs,
                    config,
                    durability="sync",
                )
                if result.get("__interrupt__"):
                    return "awaiting_human"
            except Exception:

                def failed(tx, op, session):
                    current = require(tx, "preparation", context.session_id)
                    update(
                        tx,
                        "preparation",
                        context.session_id,
                        current,
                        status="failed",
                        analysis="failed" if current["profile"] is None else "succeeded",
                    )

                context.publish(failed)
                raise
        prepared = read_preparation(deps, context.session_id)
        output_refs = __output_refs(deps, context, prepared)

        def save_result(tx, op, session):
            tx.put(
                "operation_results",
                context.operation_id,
                {
                    "session_id": context.session_id,
                    "preparation_revision": prepared.revision,
                    "profile": record(prepared.profile),
                    "output_artifacts": [record(ref) for ref in output_refs],
                },
                immutable=True,
            )

        context.publish(save_result)
        return "succeeded"

    def drafting(context):
        from app.services.mfi_drafter.drafting import NAMESPACE
        from app.services.mfi_drafter.graph import drafting_graph, full_review_graph
        from app.services.mfi_drafter.review_flow import policy

        selected_policy = policy(deps.repository, context.session_id)
        full = selected_policy["namespace"] != NAMESPACE
        with deps.checkpoints.open(
            selected_policy["namespace"], owner=checkpoint_owner(context)
        ) as saver:
            graph = (full_review_graph if full else drafting_graph)(deps, context, saver)
            config = {"configurable": {"thread_id": context.session_id, "checkpoint_ns": ""}}
            snapshot = graph.get_state(config)
            unit_id = snapshot.values.get("unit_id")
            review = deps.repository.read("reviews", unit_id) if unit_id else None
            if full and snapshot.interrupts and review and review["status"] == "action_accepted":
                inputs = Command(resume=review["action"])
            elif snapshot.interrupts and review and review["status"] == "accepted":
                inputs = Command(
                    resume={
                        "request_id": review["confirmation_request_id"],
                        "review_id": review["review_id"],
                        **(
                            {"schema_version": "1", "action": "confirm", "unit_id": unit_id}
                            if full
                            else {}
                        ),
                    }
                )
            elif snapshot.interrupts:
                # Restoring a human pause does not replay generation.
                return "awaiting_human"
            else:
                op = deps.repository.read("operations", context.operation_id)
                entry = (
                    deps.repository.read("review_actions", op["review_action_id"])["action"]
                    if op.get("review_action_id")
                    else {}
                )
                inputs = (
                    None if snapshot.next else {"session_id": context.session_id, "resume": entry}
                )
            result = graph.invoke(inputs, config, durability="sync")
            return "awaiting_human" if result.get("__interrupt__") else "succeeded"

    handlers["draft"] = drafting
    handlers["confirm"] = drafting
    handlers["rewrite"] = drafting
    handlers["reopen"] = drafting
    handlers["prepare"] = prepare
    handlers["context_retry"] = prepare
    handlers["preparation_continue"] = prepare

    return handlers


def register(deps: MfiRuntime, renderer_factory=None):
    local_worker(deps).handlers.update(build_handlers(deps, renderer_factory))


def __output_refs(deps, context, prepared):
    if prepared.frozen_evidence_ready:
        from uuid import UUID

        from app.services.mfi_drafter.workspace import read_evidence

        return read_evidence(deps, UUID(context.session_id)).preparation_artifacts
    return (prepared.profile,)


def checkpoint_owner(context):
    return CheckpointOwner(
        str(context.session_id),
        lambda tx: fence(tx, context.operation_id, context.token),
    )
