"""Real durable workflow with the new adapter and explicitly controlled responses."""

# ruff: noqa: F811
from dataclasses import replace
from uuid import uuid4

import pytest
from draft_model import DraftModel
from test_drafting import setup as setup_draft
from test_sources import analytical_seed  # noqa: F401

from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
from app.services.mfi_drafter.worker import register
from app.shared.infrastructure.developer.llm import GeminiDeveloperProvider
from app.shared.llm.structured import ModelFailure


def attach(deps, client, model):
    updated = replace(deps, model=model)
    client.app.state.mfi_http.state.mfi.dependencies = updated
    register(updated)
    return updated


def retry_operation(client, base, accepted):
    body = {
        "request_id": str(uuid4()),
        "expected_session_revision": client.get(base).json()["revision"],
        "expected_operation_attempt": client.get(
            base + "/operations/" + accepted["operation_id"]
        ).json()["attempt"],
    }
    result = client.post(base + "/operations/" + accepted["operation_id"] + "/retry", json=body)
    assert result.status_code == 202, result.text
    assert client.post(
        base + "/operations/" + accepted["operation_id"] + "/retry", json=body
    ).json()["replayed"]
    return result.json()


def controlled_developer(monkeypatch, responses):
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-private-sentinel")
    model = GeminiDeveloperProvider(profiles=MODEL_PROFILES)

    def run(request, mode):
        if mode == "describe":
            return {"version": "1.75.0"}
        if mode == "count":
            return {"tokens": responses.count_tokens(request)}
        return responses.generate(request).model_dump(mode="json")

    monkeypatch.setattr(model, "_run", run)
    return model


def test_explicit_retry_preserves_vertex_draft_call_and_mixed_provenance(
    analytical_seed, monkeypatch
):
    _, sid, deps, client, base, old, accepted = setup_draft(analytical_seed, max_units=1)
    describe_old = old.describe
    monkeypatch.setattr(
        old,
        "describe",
        lambda r: {**describe_old(r), "api_backend": "vertex_ai", "location": "global"},
    )
    monkeypatch.setattr(
        old, "generate", lambda request: (_ for _ in ()).throw(ModelFailure("model_quota_exceeded"))
    )
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "operation_failed"
    sources = client.get(base + "/sources").json()
    profile = deps.repository.read("preparation", sid)["profile"]
    with deps.repository.transaction() as tx:
        old_calls = tx.scan("draft_calls", session_id=sid)
    assert len(old_calls) == 1
    assert old_calls[0]["model_settings"]["api_backend"] == "vertex_ai"
    assert old_calls[0]["model_settings"]["location"] == "global"
    responses = DraftModel()
    deps = attach(deps, client, controlled_developer(monkeypatch, responses))
    retried = retry_operation(client, base, accepted)
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "awaiting_review"
    assert client.get(base + "/sources").json() == sources
    assert deps.repository.read("preparation", sid)["profile"] == profile
    for call in old_calls:
        assert deps.repository.read("draft_calls", call["call_id"]) == call
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=sid)
        operations = tx.scan("operations", session_id=sid)
    new_calls = [c for c in calls if c["operation_id"] == retried["operation_id"]]
    assert len(new_calls) == len(responses.requests) == 1
    assert new_calls[0]["model_settings"]["api_backend"] == "gemini_developer_api"
    assert new_calls[0]["model_settings"]["location"] is None
    assert new_calls[0]["retry_of"] == old_calls[0]["call_id"]
    assert sum(o["operation_id"] == retried["operation_id"] for o in operations) == 1


@pytest.mark.parametrize("phase", ["configuration", "count", "generate"])
def test_draft_diagnostics_survive_without_raw_provider_body(analytical_seed, monkeypatch, phase):
    _, sid, deps, client, base, responses, accepted = setup_draft(analytical_seed, max_units=1)
    model = controlled_developer(monkeypatch, responses)
    previous = model._run

    def fail(request, mode):
        if mode == ("describe" if phase == "configuration" else phase):
            raise ModelFailure(
                "model_configuration_failed",
                diagnostic={
                    "api_backend": "gemini_developer_api",
                    "phase": phase,
                    "category": "configuration" if phase == "configuration" else "request_rejected",
                    "outcome": "not_sent" if phase == "configuration" else "rejected",
                    "http_status": None if phase == "configuration" else 400,
                },
            )
        return previous(request, mode)

    monkeypatch.setattr(model, "_run", fail)
    deps = attach(deps, client, model)
    assert deps.executor.run_once()
    operation = client.get(base + "/operations/" + accepted["operation_id"]).json()
    assert operation["failure_diagnostic"]["phase"] == phase
    assert operation["status"] == "failed"
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=sid)
    assert len(calls) == (0 if phase == "configuration" else 1)
    if calls:
        assert calls[0]["failure_diagnostic"]["phase"] == phase
        assert calls[0]["model_settings"]["api_backend"] == "gemini_developer_api"
    assert "synthetic-private-sentinel" not in str(operation) + str(calls)


@pytest.mark.parametrize(
    "fault,code,attempts",
    [
        ("empty", "draft_validation_failed", 2),
        ("invalid_json", "draft_validation_failed", 2),
        ("blocked", "draft_finish_incomplete", 2),
        ("incomplete", "draft_finish_incomplete", 2),
        ("output_tokens", "draft_output_budget_exceeded", 1),
    ],
)
def test_developer_responses_still_require_full_domain_acceptance(
    analytical_seed, monkeypatch, fault, code, attempts
):
    _, sid, deps, client, base, responses, accepted = setup_draft(analytical_seed, max_units=1)
    model = controlled_developer(monkeypatch, responses)
    original = model._run

    def run(request, mode):
        result = original(request, mode)
        if mode == "generate":
            if fault in {"empty", "invalid_json"}:
                result["text"] = "" if fault == "empty" else "invalid JSON"
            elif fault in {"blocked", "incomplete"}:
                result["finish_reason"] = "SAFETY" if fault == "blocked" else "MAX_TOKENS"
            else:
                result["output_tokens"] = request.max_output_tokens + 1
        return result

    monkeypatch.setattr(model, "_run", run)
    deps = attach(deps, client, model)
    assert deps.executor.run_once()
    assert deps.repository.read("operations", accepted["operation_id"])["failure_class"] == code
    assert len(responses.requests) == attempts
    assert client.get(base).json()["status"] == "operation_failed"
    with deps.repository.transaction() as tx:
        assert tx.scan("draft_candidates", session_id=sid) == []
        assert tx.scan("confirmations", session_id=sid) == []
