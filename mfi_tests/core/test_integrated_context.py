"""Source-based preparation and drafting without a preclassification model gate."""

# Imported pytest fixtures intentionally share their names with parameters.
# ruff: noqa: F811
import json
from dataclasses import replace
from uuid import uuid4

import pytest
import round03_support
from draft_model import DraftModel
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes
from test_preparation import start
from test_sources import analytical_seed, copy_seed, decision, scenario  # noqa: F401

from app.services.mfi_drafter.drafting import validate
from app.services.mfi_drafter.schemas import EvidenceManifest
from app.services.mfi_drafter.worker import register
from app.shared.llm.structured import ModelFailure
from app.shared.persistence.ports import StorageError
from app.shared.persistence.records import update
from app.shared.types import ArtifactRef


def integrated(seed):
    values = copy_seed(seed, "integrated-context")
    _, sid, deps, _, _, _ = values
    # Only the immutable analytical seed is reused. No v2 graph has run here.
    with deps.repository.transaction() as tx:
        prep = tx.get("preparation", sid)
        update(tx, "preparation", sid, prep, graph_namespace="mfi-preparation-v3")
    return values


@pytest.mark.parametrize("country", ["Synthetic Islands", "République d’Essai"])
def test_new_sessions_select_integrated_graph(analytical_seed, country):
    _, _, deps, client, _, _ = integrated(analytical_seed)
    accepted, _, _ = start(client, build_csv_bytes(SyntheticSpec(country=country, market_count=2)))
    prepared = deps.repository.read("preparation", accepted["session_id"])
    assert prepared["graph_namespace"] == "mfi-preparation-v3"
    assert prepared["context_analysis"] == "pending"


@pytest.mark.parametrize(
    "rw,sr", [("ok", "ok"), ("metadata", "empty"), ("empty", "empty"), ("failed", "ok")]
)
def test_prepare_without_model_and_draft_from_verified_sources(
    analytical_seed, monkeypatch, rw, sr
):
    text = "À Île d’Ambre, [supply routes](https://example.test/a) closed.\n\n**Unverified** timing; café."
    monkeypatch.setattr(round03_support, "TEXT", text)
    root, sid, deps, client, base, _ = integrated(analytical_seed)
    scenario(root, reliefweb=rw, seerist=sr)
    assert deps.model is None
    assert deps.executor.run_once()
    if rw == "failed":
        assert client.get(base).json()["status"] == "awaiting_context_decision"
        response = client.post(
            base + "/context-decision", json=decision(client, base, "continue_available")
        )
        assert response.status_code == 202, response.text
        assert deps.executor.run_once()
    session = client.get(base).json()
    assert session["status"] == "ready_for_drafting"
    prep = client.get(base + "/preparation").json()
    assert prep["context_analysis"] == "integrated_drafting" and prep["frozen_evidence_ready"]
    context = client.get(base + "/context").json()
    assert context["status"] == "integrated_drafting" and "result_summary" not in context
    evidence = client.get(base + "/evidence").json()
    assert evidence["context_policy"] == "integrated-drafting-v1"
    assert (
        "context_analysis" not in evidence
        and "findings" not in evidence
        and "preparation_artifacts" not in evidence
    )
    internal_evidence = deps.repository.read("evidence", session["evidence_version_id"])
    assert internal_evidence["context_analysis"] is None and not internal_evidence["findings"]
    with deps.repository.transaction() as tx:
        assert not tx.scan("context_calls", session_id=sid)
        assert not tx.scan("context_batches", session_id=sid)
        assert not tx.scan("context_plans", session_id=sid)
    # Reopening the new namespace and rereading evidence must not dispatch work.
    register(deps)
    assert not deps.executor.run_once()
    assert client.get(base + "/evidence").json() == evidence

    model = DraftModel(("valid",), root=root)
    deps = replace(deps, model=model)
    client.app.state.mfi_http.state.mfi.dependencies = deps
    register(deps)
    response = client.post(
        base + "/drafting/start",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": session["revision"],
            "max_units": 1,
        },
    )
    assert response.status_code == 202, response.text
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "awaiting_review"
    assert len(model.requests) == 1 and model.requests[0].profile == "mfi_draft"
    request = model.requests[0]
    payload = json.loads(request.input_text)
    assert payload["context_policy"] == "integrated-drafting-v1"
    expected = [
        {key: val for key, val in s.items() if key != "source"}
        for o in internal_evidence["source_outcomes"]
        for s in o["sources"]
    ]
    assert {item["source"]["source_id"] for item in payload["sources"]} == {
        s["source_id"] for s in expected
    }
    for item in payload["sources"]:
        assert item["source"] in expected
        if item["source"]["quality"] == "full_text":
            retained = deps.artifacts.read_verified(
                ArtifactRef.model_validate(item["source"]["article"])
            ).decode("utf-8")
            assert item["untrusted_article_text"] == retained
            assert " ".join(retained.split()) == " ".join(text.split())
        else:
            assert item["untrusted_article_text"] is None
    assert {c["source_id"] for c in payload["citations"]} == {
        s["source_id"] for s in expected if s["quality"] == "full_text"
    }
    # The generated document still rejects citations outside the frozen snapshot.
    output = json.loads(model.generate(request).text)
    output["document"]["blocks"][0]["content"].append(
        {"type": "citation", "source_id": str(uuid4())}
    )
    with pytest.raises(ModelFailure, match="draft_validation_failed"):
        validate(json.dumps(output), request, EvidenceManifest.model_validate(internal_evidence))
    assert client.get(base + "/evidence").json() == evidence
    if rw == sr == "ok":
        article = expected[0]["article"]
        identity = article["artifact_id"].replace("-", "")
        (root / "artifacts" / identity[:2] / (identity + ".blob")).write_bytes(b"tampered")
        with pytest.raises(StorageError):
            from app.services.mfi_drafter.workspace import read_evidence

            read_evidence(deps, sid)
