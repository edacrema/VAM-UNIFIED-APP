"""Restore/resume real graph topology with tiny synthetic domain boundaries.

These tests add namespace-isolation and serializer coverage. The existing native
recovery suites test the full preparation/review/report domain across processes.
"""

from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID

import pytest
from langgraph.types import Command, Interrupt

from app.bootstrap import compose
from app.services.mfi_drafter import graph
from app.services.mfi_drafter.nodes import commit_unit, human_review, select_unit
from app.services.mfi_drafter.source_schemas import SourceState
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints, thread_config
from app.shared.persistence.records import record

SESSION = UUID("70000000-0000-4000-8000-000000000001")
UNIT = UUID("70000000-0000-4000-8000-000000000002")
REVIEW = UUID("70000000-0000-4000-8000-000000000003")
REQUEST = UUID("70000000-0000-4000-8000-000000000004")
OPERATION = UUID("70000000-0000-4000-8000-000000000005")
NAMESPACES = (
    "mfi-preparation-v1",
    "mfi-preparation-v3",
    "mfi-review-slice-v1",
    "mfi-full-review-v1",
)


def composition(tmp_path):
    deps = compose(Settings("local", "http://localhost", tmp_path))
    # No source or model access is possible in these reduced fixtures.
    for source in deps.sources.values():
        source.close()
    return replace(deps, sources={})


def test_checkpoint_files_isolate_same_root_thread_and_preserve_primitive_state(tmp_path):
    checkpoints = SQLiteCheckpoints(tmp_path, policy=CHECKPOINT_POLICY)
    config = thread_config(SESSION)
    assert config == {"configurable": {"thread_id": str(SESSION), "checkpoint_ns": ""}}
    for namespace in NAMESPACES:
        with checkpoints.open(namespace) as saver:
            compiled = graph.preparation_graph(None, None, saver, namespace=namespace)
            compiled.update_state(
                config,
                {"session_id": str(SESSION), "decision": namespace},
                as_node="prepare_analysis",
            )
    assert sorted(p.name for p in tmp_path.glob("*.sqlite")) == sorted(
        n + ".sqlite" for n in NAMESPACES
    )
    for namespace in NAMESPACES:
        with SQLiteCheckpoints(tmp_path, policy=CHECKPOINT_POLICY).open(namespace) as saver:
            snapshot = graph.preparation_graph(None, None, saver, namespace=namespace).get_state(
                config
            )
            assert snapshot.values["decision"] == namespace
            assert snapshot.next == ("charts",)


@pytest.mark.parametrize("namespace", NAMESPACES[:2])
def test_preparation_restore_resumes_preserved_topology(tmp_path, monkeypatch, namespace):
    deps = composition(tmp_path)
    context = SimpleNamespace(session_id=str(SESSION), operation_id=str(OPERATION))
    seen = []
    monkeypatch.setattr(graph, "charts", lambda *_: seen.append("charts"))
    monkeypatch.setattr(graph, "context_retrieval", lambda *_: seen.append("sources"))
    monkeypatch.setattr(graph, "prepare_workspace", lambda *_: seen.append("workspace"))
    with deps.repository.transaction() as tx:
        tx.put("source_state", SESSION, {"outcomes": []})
    config = thread_config(SESSION)
    with deps.checkpoints.open(namespace) as saver:
        graph.preparation_graph(deps, context, saver, namespace=namespace).update_state(
            config, {"session_id": str(SESSION)}, as_node="prepare_analysis"
        )
    with deps.checkpoints.open(namespace) as saver:
        compiled = graph.preparation_graph(deps, context, saver, namespace=namespace)
        compiled.invoke(None, config, durability="sync")
        assert not compiled.get_state(config).next
    assert seen == (["charts"] if namespace.endswith("v1") else ["charts", "sources", "workspace"])


@pytest.mark.parametrize("namespace", NAMESPACES[2:])
def test_review_interrupt_restore_and_authoritative_resume(tmp_path, monkeypatch, namespace):
    deps = composition(tmp_path)
    context = SimpleNamespace(session_id=str(SESSION))
    monkeypatch.setattr(human_review, "read_unit", lambda *_: SimpleNamespace(review_id=REVIEW))
    monkeypatch.setattr(commit_unit, "commit_unit", lambda *_: None)
    monkeypatch.setattr(select_unit, "select_unit", lambda *_: None)
    full = namespace == "mfi-full-review-v1"
    factory = graph.full_review_graph if full else graph.drafting_graph
    with deps.repository.transaction() as tx:
        tx.put("reviews", UNIT, {"review_id": str(REVIEW), "status": "pending", "revision": 0})
        if full:
            tx.put("full_review", SESSION, {"session_id": str(SESSION)})
    config = thread_config(SESSION)
    with deps.checkpoints.open(namespace) as saver:
        compiled = factory(deps, context, saver)
        compiled.update_state(
            config,
            {"session_id": str(SESSION), "unit_id": str(UNIT)},
            as_node="validate_and_save_draft",
        )
        result = compiled.invoke(None, config, durability="sync")
        assert result["__interrupt__"][0].value == {
            "type": "human_review",
            "review_id": str(REVIEW),
            "unit_id": str(UNIT),
        }
    with deps.checkpoints.open(namespace) as saver:
        compiled = factory(deps, context, saver)
        snapshot = compiled.get_state(config)
        assert isinstance(snapshot.interrupts[0], Interrupt)
        assert snapshot.next == ("human_review",)
        with deps.repository.transaction() as tx:
            tx.put(
                "reviews",
                UNIT,
                {
                    "revision": 1,
                    "status": "accepted",
                    "review_id": str(REVIEW),
                    "confirmation_request_id": str(REQUEST),
                },
                expected=0,
            )
        resume = {"request_id": str(REQUEST), "review_id": str(REVIEW)}
        if full:
            resume.update(schema_version="1", action="confirm", unit_id=str(UNIT))
        compiled.invoke(Command(resume=resume), config, durability="sync")
        assert not compiled.get_state(config).next


@pytest.mark.parametrize("namespace", ("mfi-preparation-v3",))
def test_source_interrupt_restore_uses_durable_decision(tmp_path, monkeypatch, namespace):
    deps = composition(tmp_path)
    state = SourceState.model_validate(
        {
            "session_id": str(SESSION),
            "outcomes": [
                {
                    "outcome_id": str(REQUEST),
                    "revision": 0,
                    "provider": "reliefweb",
                    "status": "failed",
                    "request_scope": "synthetic",
                    "attempt": 1,
                    "completed_at": "2026-01-31T12:00:00Z",
                    "diagnostic_code": "synthetic_failure",
                }
            ],
        }
    )

    def publish(callback):
        with deps.repository.transaction() as tx:
            return callback(tx, {}, {})

    context = SimpleNamespace(session_id=str(SESSION), operation_id=str(OPERATION), publish=publish)
    monkeypatch.setattr(graph, "prepare_workspace", lambda *_: None)
    with deps.repository.transaction() as tx:
        tx.put("source_state", SESSION, record(state))
    config = thread_config(SESSION)
    with deps.checkpoints.open(namespace) as saver:
        compiled = graph.preparation_graph(deps, context, saver, namespace=namespace)
        compiled.update_state(config, {"session_id": str(SESSION)}, as_node="context_retrieval")
        result = compiled.invoke(None, config, durability="sync")
        assert result["__interrupt__"][0].value["kind"] == "source_decision"
    with deps.repository.transaction() as tx:
        tx.put(
            "source_state",
            SESSION,
            {
                **record(state),
                "revision": 1,
                "decision": "continue_available",
                "resume_operation_id": str(OPERATION),
            },
            expected=0,
        )
    with deps.checkpoints.open(namespace) as saver:
        compiled = graph.preparation_graph(deps, context, saver, namespace=namespace)
        assert compiled.get_state(config).next == ("resolve_context_failure",)
        compiled.invoke(Command(resume={"operation_id": str(OPERATION)}), config, durability="sync")
        assert not compiled.get_state(config).next
    assert deps.repository.read("source_state", SESSION)["resume_operation_id"] is None
