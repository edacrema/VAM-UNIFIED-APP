# Imported pytest fixture intentionally shares its name with the test parameter.
# ruff: noqa: F811
import json
from dataclasses import replace
from uuid import uuid4

import pytest
from draft_model import DraftModel
from test_sources import analytical_seed, copy_seed, scenario  # noqa: F401

from app.services.mfi_drafter.worker import register


def setup(seed, max_units=2, modes=("valid",), phase="p07"):
    root, sid, deps, client, base, _ = copy_seed(seed, phase)
    scenario(root, reliefweb="empty", seerist="empty")
    assert deps.executor.run_once()
    model = DraftModel(modes, root=root)
    deps = replace(deps, model=model)
    client.app.state.mfi_http.state.mfi.dependencies = deps
    register(deps)
    body = {
        "request_id": str(uuid4()),
        "expected_session_revision": client.get(base).json()["revision"],
        "max_units": max_units,
    }
    result = client.post(base + "/drafting/start", json=body)
    assert result.status_code == 202, result.text
    assert client.post(base + "/drafting/start", json=body).json()["replayed"]
    return root, sid, deps, client, base, model, result.json()


def current(client, base):
    session = client.get(base).json()
    detail = client.get(base + "/units/" + session["active_unit_id"]).json()
    return session, detail


def command(session, detail, text):
    return {
        "request_id": str(uuid4()),
        "expected_session_revision": session["revision"],
        "expected_unit_revision": detail["unit"]["revision"],
        "expected_review_id": detail["review_id"],
        "document": {
            "blocks": [
                {
                    "type": "heading",
                    "level": 2,
                    "content": [{"type": "text", "text": "Analyst heading"}],
                },
                {
                    "type": "paragraph",
                    "content": [{"type": "text", "text": text, "marks": ["bold"]}],
                },
            ]
        },
    }


def test_one_unit_real_review_and_partial_boundary(analytical_seed):
    _, sid, deps, client, base, model, _ = setup(analytical_seed, 1)
    frozen = client.get(base + "/evidence").json()
    assert deps.executor.run_once()
    session, detail = current(client, base)
    assert session["status"] == "awaiting_review" and session["active_operation_id"] is None
    assert len(model.requests) == 1 and detail["working_revision"]["document_artifact"]
    save = command(session, detail, "Persisted working edits – café")
    assert (
        client.put(base + "/units/" + session["active_unit_id"] + "/draft", json=save).status_code
        == 200
    )
    assert not deps.executor.run_once() and len(model.requests) == 1
    session, detail = current(client, base)
    confirm = command(session, detail, "Exact UNSAVED visible accepted text – café")
    confirm.update(
        expected_evidence_version_id=session["evidence_version_id"],
        dependencies=detail["unit"]["dependencies"],
    )
    url = base + "/units/" + session["active_unit_id"] + "/confirm"
    accepted = client.post(url, json=confirm)
    assert accepted.status_code == 200, accepted.text
    assert accepted.json()["confirmed_revision"]["plain_text"].endswith(
        "Exact UNSAVED visible accepted text – café"
    )
    assert client.post(url, json=confirm).json()["replayed"]
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "slice_complete"
    assert client.get(base + "/evidence").json() == frozen
    assert (
        sum(u["status"] == "confirmed" for u in client.get(base + "/unit-plan").json()["units"])
        == 1
    )
    assert len(model.requests) == 1
    with deps.repository.transaction() as tx:
        assert len(tx.scan("confirmations", session_id=sid)) == 1


def test_two_units_exact_dependencies_and_failed_successor(analytical_seed):
    _, sid, deps, client, base, model, _ = setup(analytical_seed, modes=("valid", "authorization"))
    assert deps.executor.run_once()
    session, detail = current(client, base)
    body = command(session, detail, "Accepted wording used by the second prompt")
    body.update(expected_evidence_version_id=session["evidence_version_id"], dependencies=[])
    url = base + "/units/" + session["active_unit_id"] + "/confirm"
    result = client.post(url, json=body)
    assert result.status_code == 200, result.text
    assert len(model.requests) == 1
    assert deps.executor.run_once()
    session2 = client.get(base).json()
    assert session2["status"] == "operation_failed"
    assert len(model.requests) == 2
    payload = json.loads(model.requests[1].input_text)
    assert (
        "Accepted wording used by the second prompt"
        in payload["earlier_confirmed_narrative"][0]["markdown"]
    )
    assert (
        payload["earlier_confirmed_narrative"][0]["dependency"]["revision_id"]
        == result.json()["confirmed_revision"]["revision_id"]
    )
    assert (
        client.get(base + "/units/" + session["active_unit_id"]).json()["unit"]["status"]
        == "confirmed"
    )
    assert client.post(url, json=body).json()["replayed"]


@pytest.mark.parametrize("mode,count", [("invalid", 2), ("authorization", 1), ("timeout", 2)])
def test_bounded_failures_and_call_lineage(analytical_seed, mode, count):
    _, sid, deps, client, base, model, _ = setup(analytical_seed, modes=(mode,))
    assert deps.executor.run_once()
    assert len(model.requests) == count
    assert client.get(base).json()["status"] == "operation_failed"
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=sid)
        assert len(calls) == count
        if count == 2:
            assert any(c["retry_of"] for c in calls)


def test_stale_review_save_and_confirmation_conflict(analytical_seed):
    _, _, deps, client, base, model, _ = setup(analytical_seed)
    assert deps.executor.run_once()
    session, detail = current(client, base)
    url = base + "/units/" + session["active_unit_id"] + "/draft"
    stale = command(session, detail, "Second tab unsaved")
    assert client.put(url, json=command(session, detail, "First tab saved")).status_code == 200
    assert client.put(url, json=stale).status_code == 409
    latest = current(client, base)
    bad = command(*latest, "Wrong review")
    bad["expected_review_id"] = str(uuid4())
    assert client.put(url, json=bad).status_code == 409
    assert len(model.requests) == 1


@pytest.mark.parametrize("artifact", ["draft", "evidence"])
def test_corrupt_artifacts_cannot_claim_saved_or_confirmed(analytical_seed, artifact):
    from app.shared.types import ArtifactRef

    _, _, deps, client, base, _, _ = setup(analytical_seed)
    assert deps.executor.run_once()
    session, detail = current(client, base)
    ref = ArtifactRef.model_validate(
        detail["working_revision"]["document_artifact"]
        if artifact == "draft"
        else client.get(base + "/evidence").json()["analytical_profile"]
    )
    path = deps.artifacts.path(ref.artifact_id)
    original = path.read_bytes()
    path.write_bytes(b"corrupt")
    try:
        assert client.get(base + "/units/" + session["active_unit_id"]).status_code == 503
        body = command(session, detail, "Must not report Saved")
        result = client.put(base + "/units/" + session["active_unit_id"] + "/draft", json=body)
        assert result.status_code == 503
    finally:
        path.write_bytes(original)


def test_unknown_citations_are_structured_and_preserve_text(analytical_seed):
    _, _, deps, client, base, model, _ = setup(analytical_seed)
    assert deps.executor.run_once()
    session, detail = current(client, base)
    body = command(session, detail, "Retained")
    body["document"]["blocks"][1]["content"].append({"type": "citation", "source_id": str(uuid4())})
    assert (
        client.put(base + "/units/" + session["active_unit_id"] + "/draft", json=body).status_code
        == 422
    )
    assert current(client, base)[1]["working_revision"] == detail["working_revision"]
    assert len(model.requests) == 1


@pytest.mark.parametrize("replacement", ["expired", "unit_changed"])
def test_late_model_output_cannot_publish(analytical_seed, replacement):
    from datetime import timedelta

    from app.services.mfi_drafter.operation_runtime import now
    from app.shared.persistence.records import update

    _, sid, deps, client, base, model, accepted = setup(analytical_seed)

    def invalidate():
        with deps.repository.transaction() as tx:
            op = tx.get("operations", accepted["operation_id"])
            if replacement == "expired":
                update(
                    tx,
                    "operations",
                    op["operation_id"],
                    op,
                    deadline=(now() - timedelta(seconds=1)).isoformat(),
                )
            else:
                unit = tx.get("units", op["unit_id"])
                update(
                    tx,
                    "units",
                    unit["unit_id"],
                    unit,
                    invalidation_reasons=["Explicit test replacement"],
                )

    model.before_return = invalidate
    assert deps.executor.run_once()
    with deps.repository.transaction() as tx:
        assert not tx.scan("revisions")
        assert not tx.get("operation_results", accepted["operation_id"])
    assert (
        client.get(base + "/units/" + client.get(base).json()["active_unit_id"]).json()[
            "working_revision"
        ]
        is None
    )


def test_response_bytes_precede_publication_and_replay_checks_integrity(analytical_seed):
    _, _, deps, client, base, _, _ = setup(analytical_seed)
    assert deps.executor.run_once()
    session, detail = current(client, base)
    body = command(session, detail, "Saved once")
    url = base + "/units/" + session["active_unit_id"] + "/draft"
    result = client.put(url, json=body)
    assert result.status_code == 200
    assert client.put(url, json=body).json()["replayed"]
    ref = result.json()["working_revision"]["document_artifact"]
    from app.shared.types import ArtifactRef

    path = deps.artifacts.path(ArtifactRef.model_validate(ref).artifact_id)
    original = path.read_bytes()
    path.write_bytes(b"corrupt")
    try:
        assert client.put(url, json=body).status_code == 503
    finally:
        path.write_bytes(original)
