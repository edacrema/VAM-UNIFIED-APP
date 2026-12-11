"""Versioned HITL 2.0 LangGraph topologies for Seasonal Outlook (`so-preparation-v1`, `so-full-review-v1`)."""

from __future__ import annotations

from typing import Any

from langgraph.graph import END, START, StateGraph

from app.services.seasonal_outlook.nodes.assemble_unit_prompt import (
    assemble_unit_prompt_node,
)
from app.services.seasonal_outlook.nodes.commit_unit import commit_unit_node
from app.services.seasonal_outlook.nodes.draft_unit import draft_unit_node
from app.services.seasonal_outlook.nodes.evidence_review import evidence_review_node
from app.services.seasonal_outlook.nodes.extraction import extraction_node
from app.services.seasonal_outlook.nodes.feedback import feedback_node
from app.services.seasonal_outlook.nodes.human_review import human_review_node
from app.services.seasonal_outlook.nodes.prepare_workspace import prepare_workspace_node
from app.services.seasonal_outlook.nodes.refinement import refinement_node
from app.services.seasonal_outlook.nodes.reopen_unit import reopen_unit_node
from app.services.seasonal_outlook.nodes.review import review_node
from app.services.seasonal_outlook.nodes.rewrite_unit import rewrite_unit_node
from app.services.seasonal_outlook.nodes.select_unit import select_unit_node
from app.services.seasonal_outlook.nodes.validate_and_save_draft import (
    validate_and_save_draft_node,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.state import DraftState, PreparationState
from app.services.seasonal_outlook.storage_policy import (
    FULL_REVIEW_NAMESPACE,
    PREPARATION_NAMESPACE,
)
from app.shared.infrastructure.operation_runtime import OperationContext


def preparation_graph(
    deps: SeasonalRuntime,
    context: OperationContext,
    saver: Any,
    *,
    namespace: str = PREPARATION_NAMESPACE,
) -> Any:
    """Compile `so-preparation-v1`: vision extraction/review/refinement + iterative map evidence HITL gate."""
    if namespace != PREPARATION_NAMESPACE:
        raise ValueError(f"Unsupported Seasonal Outlook preparation namespace: {namespace!r}")

    builder = StateGraph(PreparationState)
    builder.add_node("extraction", lambda state: extraction_node(deps, context, state))
    builder.add_node("review", lambda state: review_node(deps, context, state))
    builder.add_node("refinement", lambda state: refinement_node(deps, context, state))
    builder.add_node(
        "evidence_review", lambda state: evidence_review_node(deps, context, state)
    )
    builder.add_node("feedback", lambda state: feedback_node(deps, context, state))
    builder.add_node(
        "prepare_workspace", lambda state: prepare_workspace_node(deps, context, state)
    )

    builder.add_edge(START, "extraction")
    builder.add_edge("extraction", "review")
    builder.add_edge("review", "refinement")
    builder.add_edge("refinement", "evidence_review")
    builder.add_conditional_edges(
        "evidence_review",
        lambda state: (
            "feedback" if state.get("decision") == "feedback" else "prepare_workspace"
        ),
    )
    builder.add_edge("feedback", "evidence_review")
    builder.add_edge("prepare_workspace", END)
    return builder.compile(checkpointer=saver)


def full_review_graph(
    deps: SeasonalRuntime,
    context: OperationContext,
    saver: Any,
    *,
    namespace: str = FULL_REVIEW_NAMESPACE,
) -> Any:
    """Compile `so-full-review-v1`: 8-node HITL 2.0 prose generation, rich-text editing, AI rewrite, confirm & reopen."""
    if namespace != FULL_REVIEW_NAMESPACE:
        raise ValueError(f"Unsupported Seasonal Outlook full-review namespace: {namespace!r}")

    builder = StateGraph(DraftState)
    builder.add_node("select_unit", lambda state: select_unit_node(deps, context, state))
    builder.add_node(
        "assemble_unit_prompt",
        lambda state: assemble_unit_prompt_node(deps, context, state),
    )
    builder.add_node("draft_unit", lambda state: draft_unit_node(deps, context, state))
    builder.add_node(
        "validate_and_save_draft",
        lambda state: validate_and_save_draft_node(deps, context, state),
    )
    builder.add_node("human_review", lambda state: human_review_node(deps, context, state))
    builder.add_node("commit_unit", lambda state: commit_unit_node(deps, context, state))
    builder.add_node("rewrite_unit", lambda state: rewrite_unit_node(deps, context, state))
    builder.add_node("reopen_unit", lambda state: reopen_unit_node(deps, context, state))

    builder.add_conditional_edges(
        START,
        lambda state: (
            "reopen_unit"
            if (state.get("resume") or {}).get("action") == "reopen"
            else "select_unit"
        ),
    )

    def _after_select(state: DraftState) -> str:
        uid = state.get("unit_id")
        if not uid:
            return END
        unit = deps.repository.read("units", uid) or {}
        if unit.get("status") in {"awaiting_review", "needs_review"}:
            return "human_review"
        return "assemble_unit_prompt"

    builder.add_conditional_edges("select_unit", _after_select)
    builder.add_edge("assemble_unit_prompt", "draft_unit")
    builder.add_edge("draft_unit", "validate_and_save_draft")
    builder.add_edge("validate_and_save_draft", "human_review")
    builder.add_conditional_edges(
        "human_review",
        lambda state: {
            "confirm": "commit_unit",
            "rewrite": "rewrite_unit",
            "reopen": "reopen_unit",
        }[(state.get("resume") or {})["action"]],
    )
    builder.add_edge("rewrite_unit", "validate_and_save_draft")
    builder.add_edge("commit_unit", "select_unit")
    builder.add_edge("reopen_unit", "human_review")
    return builder.compile(checkpointer=saver)
