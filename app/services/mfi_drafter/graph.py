"""Versioned preparation graph. Stops after readiness; no drafting edge."""

from langgraph.graph import END, START, StateGraph

from app.services.mfi_drafter.nodes.charts import charts
from app.services.mfi_drafter.nodes.context_retrieval import context_retrieval
from app.services.mfi_drafter.nodes.prepare_analysis import prepare_analysis
from app.services.mfi_drafter.nodes.prepare_workspace import prepare_workspace
from app.services.mfi_drafter.nodes.resolve_context_failure import resolve_context_failure
from app.services.mfi_drafter.state import DraftState, PreparationState


def preparation_graph(
    deps, context, saver, renderer_factory=None, *, namespace="mfi-preparation-v3"
):
    if namespace == "mfi-preparation-v2":
        raise ValueError("Legacy mfi-preparation-v2 preanalysis graph has been retired")

    def analysis(state):
        prepare_analysis(deps, context)
        return {}

    def figures(state):
        if renderer_factory:
            charts(deps, context, renderer_factory)
        else:
            charts(deps, context)
        return {}

    builder = StateGraph(PreparationState)
    builder.add_node("prepare_analysis", analysis)
    builder.add_node("charts", figures)
    builder.add_edge(START, "prepare_analysis")
    builder.add_edge("prepare_analysis", "charts")
    if namespace == "mfi-preparation-v1":
        builder.add_edge("charts", END)
    else:

        def retrieve(state):
            context_retrieval(deps, context)
            return {}

        def decision(state):
            return {"decision": resolve_context_failure(deps, context)}

        def after_retrieval(state):
            source = deps.repository.read("source_state", context.session_id)
            return (
                "resolve_context_failure"
                if any(o["status"] == "failed" for o in source["outcomes"])
                else "prepare_workspace"
            )

        def workspace(state):
            prepare_workspace(deps, context)
            return {}

        builder.add_node("context_retrieval", retrieve)
        builder.add_node("resolve_context_failure", decision)
        builder.add_node("prepare_workspace", workspace)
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


def drafting_graph(deps, context, saver):
    from app.services.mfi_drafter.nodes.assemble_unit_prompt import assemble_unit_prompt
    from app.services.mfi_drafter.nodes.commit_unit import commit_unit
    from app.services.mfi_drafter.nodes.draft_unit import draft_unit
    from app.services.mfi_drafter.nodes.human_review import human_review
    from app.services.mfi_drafter.nodes.select_unit import select_unit
    from app.services.mfi_drafter.nodes.validate_and_save_draft import validate_and_save_draft

    builder = StateGraph(DraftState)
    builder.add_node("select_unit", lambda state: {"unit_id": select_unit(deps, context)})
    builder.add_node(
        "assemble_unit_prompt", lambda state: assemble_unit_prompt(deps, context) or {}
    )
    builder.add_node("draft_unit", lambda state: draft_unit(deps, context) or {})
    builder.add_node(
        "validate_and_save_draft", lambda state: validate_and_save_draft(deps, context) or {}
    )
    builder.add_node(
        "human_review", lambda state: {"resume": human_review(deps, context, state["unit_id"])}
    )
    builder.add_node(
        "commit_unit",
        lambda state: commit_unit(deps, context, state["unit_id"], state["resume"]) or {},
    )
    builder.add_edge(START, "select_unit")

    def selected(state):
        if not state.get("unit_id"):
            return END
        unit = deps.repository.read("units", state["unit_id"])
        return "human_review" if unit["status"] == "awaiting_review" else "assemble_unit_prompt"

    builder.add_conditional_edges("select_unit", selected)
    builder.add_edge("assemble_unit_prompt", "draft_unit")
    builder.add_edge("draft_unit", "validate_and_save_draft")
    builder.add_edge("validate_and_save_draft", "human_review")
    builder.add_edge("human_review", "commit_unit")
    builder.add_edge("commit_unit", "select_unit")
    return builder.compile(checkpointer=saver)


def full_review_graph(deps, context, saver):
    """New topology under mfi-full-review-v1; never opens a legacy checkpoint."""
    from app.services.mfi_drafter.nodes.assemble_unit_prompt import assemble_unit_prompt
    from app.services.mfi_drafter.nodes.commit_unit import commit_unit
    from app.services.mfi_drafter.nodes.draft_unit import draft_unit
    from app.services.mfi_drafter.nodes.human_review import human_review
    from app.services.mfi_drafter.nodes.reopen_unit import reopen_unit
    from app.services.mfi_drafter.nodes.rewrite_unit import rewrite_unit
    from app.services.mfi_drafter.nodes.select_unit import select_unit
    from app.services.mfi_drafter.nodes.validate_and_save_draft import validate_and_save_draft

    builder = StateGraph(DraftState)
    builder.add_node("select_unit", lambda state: {"unit_id": select_unit(deps, context)})
    builder.add_node(
        "assemble_unit_prompt", lambda state: assemble_unit_prompt(deps, context) or {}
    )
    builder.add_node("draft_unit", lambda state: draft_unit(deps, context) or {})
    builder.add_node(
        "validate_and_save_draft", lambda state: validate_and_save_draft(deps, context) or {}
    )
    builder.add_node(
        "human_review", lambda state: {"resume": human_review(deps, context, state["unit_id"])}
    )
    builder.add_node(
        "commit_unit",
        lambda state: commit_unit(deps, context, state["unit_id"], state["resume"]) or {},
    )
    builder.add_node("rewrite_unit", lambda state: rewrite_unit(deps, context) or {})
    builder.add_node("reopen_unit", lambda state: {"unit_id": reopen_unit(deps, context)})
    builder.add_conditional_edges(
        START,
        lambda state: (
            "reopen_unit" if state.get("resume", {}).get("action") == "reopen" else "select_unit"
        ),
    )

    def selected(state):
        if not state.get("unit_id"):
            return END
        unit = deps.repository.read("units", state["unit_id"])
        return (
            "human_review"
            if unit["status"] in {"awaiting_review", "needs_review"}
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
