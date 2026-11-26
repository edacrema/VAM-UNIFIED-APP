"""Actual interrupted test LangGraph; only the generator is synthetic."""

import os
from pathlib import Path
from typing import TypedDict

from durable_support import SESSION, UNIT, document
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from app.services.mfi_drafter.revisions import new_revision
from app.services.mfi_drafter.schemas import ReviewUnit
from app.shared.infrastructure.local.checkpoints import thread_config
from app.shared.persistence.records import record, require, update


class State(TypedDict):
    session_id: str
    candidate_operation_id: str
    candidate_revision_id: str
    accepted: bool


def graph(deps, context, root, boundary):
    def generate(state):
        identity = state["candidate_operation_id"]
        saved = deps.repository.read("operation_results", identity)
        if saved:
            return {"candidate_revision_id": saved["revision_id"]}
        if context.operation.get("retry_of"):
            identity = context.operation_id
        context.external_call_started()
        with (Path(root) / "generator-calls.txt").open("ab") as log:
            log.write(b"synthetic-call\n")
            log.flush()
            os.fsync(log.fileno())
        boundary("external_uncertain")
        artifact = deps.artifacts.put_immutable(b"Synthetic candidate bytes", "text/plain")
        boundary("artifact_written")

        def publish(tx, op, session):
            unit = ReviewUnit.model_validate(require(tx, "units", UNIT))
            revision = new_revision(unit, document(), "initial_model")
            tx.put("revisions", revision.revision_id, record(revision), immutable=True)
            tx.put(
                "operation_results",
                identity,
                {"revision_id": str(revision.revision_id), "artifact": record(artifact)},
                immutable=True,
            )
            update(
                tx,
                "units",
                UNIT,
                record(unit),
                working_revision_id=str(revision.revision_id),
                status="awaiting_review",
            )
            update(tx, "sessions", SESSION, session, status="awaiting_review")
            return str(revision.revision_id)

        revision_id = context.publish(publish)
        boundary("candidate_saved")
        return {"candidate_revision_id": revision_id, "candidate_operation_id": identity}

    def review(state):
        unit = deps.repository.read("units", UNIT)
        if unit.get("confirmed_revision_id"):
            return {"accepted": True}
        interrupt(
            {
                "kind": "source_decision"
                if (Path(root) / "source-shaped").exists()
                else "human_review",
                "unit_id": str(UNIT),
            }
        )
        unit = deps.repository.read("units", UNIT)
        if not unit.get("confirmed_revision_id"):
            raise ValueError("Resume requires a durable domain confirmation")
        return {"accepted": True}

    builder = StateGraph(State)
    builder.add_node("generate", generate)
    builder.add_node("review", review)
    builder.add_edge(START, "generate")
    builder.add_edge("generate", "review")
    builder.add_edge("review", END)
    return builder


def run(deps, context, root, boundary):
    config = thread_config(SESSION)
    with deps.checkpoints.open("p03-interrupted-v1") as saver:
        workflow = graph(deps, context, root, boundary).compile(checkpointer=saver)
        snapshot = workflow.get_state(config)
        if not snapshot.values:
            inputs = {"session_id": str(SESSION), "candidate_operation_id": context.operation_id}
        elif snapshot.interrupts and deps.repository.read("units", UNIT).get(
            "confirmed_revision_id"
        ):
            inputs = Command(resume={"action": "confirmed"})
        elif not snapshot.next:
            return "succeeded"
        else:
            inputs = None
        result = workflow.invoke(inputs, config, durability="sync")
        return "awaiting_human" if result.get("__interrupt__") else "succeeded"
