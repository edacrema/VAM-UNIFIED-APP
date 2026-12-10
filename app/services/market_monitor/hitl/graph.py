"""Versioned LangGraph topologies for HITL Market Bulletin (`mb-preparation-v1`, `mb-full-review-v1`)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from langgraph.graph import END, START, StateGraph

from app.services.market_monitor.hitl.nodes.assemble_unit_prompt import (
    assemble_unit_prompt,
)
from app.services.market_monitor.hitl.nodes.charts import charts
from app.services.market_monitor.hitl.nodes.commit_unit import commit_unit
from app.services.market_monitor.hitl.nodes.context_retrieval import context_retrieval
from app.services.market_monitor.hitl.nodes.draft_unit import draft_unit
from app.services.market_monitor.hitl.nodes.human_review import human_review
from app.services.market_monitor.hitl.nodes.prepare_analysis import prepare_analysis
from app.services.market_monitor.hitl.nodes.prepare_workspace import prepare_workspace
from app.services.market_monitor.hitl.nodes.reopen_unit import reopen_unit
from app.services.market_monitor.hitl.nodes.resolve_context_failure import (
    resolve_context_failure,
)
from app.services.market_monitor.hitl.nodes.rewrite_unit import rewrite_unit
from app.services.market_monitor.hitl.nodes.select_unit import select_unit
from app.services.market_monitor.hitl.nodes.validate_and_save_draft import (
    validate_and_save_draft,
)
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.state import DraftState, PreparationState
from app.services.market_monitor.hitl.storage_policy import (
    FULL_REVIEW_NAMESPACE,
    PREPARATION_NAMESPACE,
)
from app.shared.infrastructure.operation_runtime import OperationContext


def preparation_graph(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    saver: Any,
    renderer_factory: Callable[[], Any] | None = None,
    *,
    namespace: str = PREPARATION_NAMESPACE,
) -> Any:
    """Compile the deterministic zero-LLM `mb-preparation-v1` preparation `StateGraph`."""
    if namespace != PREPARATION_NAMESPACE:
        raise ValueError(
            f"Unsupported Market Bulletin preparation namespace: {namespace!r}"
        )

    def analysis(_state: PreparationState) -> dict[str, Any]:
        prepare_analysis(deps, context)
        return {}

    def figures(_state: PreparationState) -> dict[str, Any]:
        if renderer_factory is not None:
            charts(deps, context, renderer_factory)
        else:
            charts(deps, context)
        return {}

    def retrieve(_state: PreparationState) -> dict[str, Any]:
        context_retrieval(deps, context)
        return {}

    def decision(_state: PreparationState) -> dict[str, Any]:
        return {"decision": resolve_context_failure(deps, context)}

    def after_retrieval(_state: PreparationState) -> str:
        source = deps.repository.read("source_state", context.session_id) or {}
        acked = {
            (a["outcome_id"], a["outcome_revision"])
            for a in source.get("acknowledged_failures", ())
        }
        has_unresolved_failure = any(
            o["status"] == "failed" and (o["outcome_id"], o["revision"]) not in acked
            for o in source.get("outcomes", ())
        )
        return (
            "resolve_context_failure"
            if has_unresolved_failure
            else "prepare_workspace"
        )

    def workspace(_state: PreparationState) -> dict[str, Any]:
        prepare_workspace(deps, context)
        return {}

    builder = StateGraph(PreparationState)
    builder.add_node("prepare_analysis", analysis)
    builder.add_node("charts", figures)
    builder.add_node("context_retrieval", retrieve)
    builder.add_node("resolve_context_failure", decision)
    builder.add_node("prepare_workspace", workspace)

    builder.add_edge(START, "prepare_analysis")
    builder.add_edge("prepare_analysis", "charts")
    builder.add_edge("charts", "context_retrieval")
    builder.add_conditional_edges("context_retrieval", after_retrieval)
    builder.add_conditional_edges(
        "resolve_context_failure",
        lambda state: (
            "context_retrieval"
            if state.get("decision") == "retry_failed"
            else "prepare_workspace"
        ),
    )
    builder.add_edge("prepare_workspace", END)
    return builder.compile(checkpointer=saver)


def full_review_graph(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    saver: Any,
    *,
    namespace: str = FULL_REVIEW_NAMESPACE,
) -> Any:
    """Compile the sequential HITL `mb-full-review-v1` drafting and review `StateGraph`."""
    if namespace != FULL_REVIEW_NAMESPACE:
        raise ValueError(
            f"Unsupported Market Bulletin full-review namespace: {namespace!r}"
        )

    builder = StateGraph(DraftState)
    builder.add_node(
        "select_unit",
        lambda _state: {"unit_id": select_unit(deps, context)},
    )
    builder.add_node(
        "assemble_unit_prompt",
        lambda _state: assemble_unit_prompt(deps, context) or {},
    )
    builder.add_node(
        "draft_unit",
        lambda _state: draft_unit(deps, context) or {},
    )
    builder.add_node(
        "validate_and_save_draft",
        lambda _state: validate_and_save_draft(deps, context) or {},
    )
    builder.add_node(
        "human_review",
        lambda state: {"resume": human_review(deps, context, str(state["unit_id"]))},
    )
    builder.add_node(
        "commit_unit",
        lambda state: (
            commit_unit(deps, context, str(state["unit_id"]), state["resume"]) or {}
        ),
    )
    builder.add_node(
        "rewrite_unit",
        lambda _state: rewrite_unit(deps, context) or {},
    )
    builder.add_node(
        "reopen_unit",
        lambda _state: {"unit_id": reopen_unit(deps, context)},
    )

    builder.add_conditional_edges(
        START,
        lambda state: (
            "reopen_unit"
            if state.get("resume", {}).get("action") == "reopen"
            else "select_unit"
        ),
    )

    def selected(state: DraftState) -> str:
        uid = state.get("unit_id")
        if not uid:
            return END
        unit = deps.repository.read("units", uid) or {}
        return (
            "human_review"
            if unit.get("status") in {"awaiting_review", "needs_review"}
            and not unit.get("summary_refresh_required")
            else "assemble_unit_prompt"
        )

    builder.add_conditional_edges("select_unit", selected)
    builder.add_edge("assemble_unit_prompt", "draft_unit")
    builder.add_edge("draft_unit", "validate_and_save_draft")
    builder.add_edge("rewrite_unit", "validate_and_save_draft")
    builder.add_edge("validate_and_save_draft", "human_review")
    builder.add_conditional_edges(
        "human_review",
        lambda state: {
            "confirm": "commit_unit",
            "rewrite": "rewrite_unit",
            "reopen": "reopen_unit",
        }[state["resume"]["action"]],
    )
    builder.add_edge("commit_unit", "select_unit")
    builder.add_edge("reopen_unit", "human_review")
    return builder.compile(checkpointer=saver)
