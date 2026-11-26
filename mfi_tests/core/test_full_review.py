# ruff: noqa: F811
"""Round 5 journeys use real domain/artifacts/checkpoints and injected model calls."""

import json
from uuid import uuid4

from test_drafting import command, current, setup
from test_sources import analytical_seed  # noqa: F401

from app.shared.documents.rich_text.schema import CanonicalDocument


def full(seed, modes=("valid",)):
    result = setup(seed, modes=modes, phase="round5")
    root, sid, deps, client, base, model, _ = result
    assert deps.executor.run_once()
    body = {
        "request_id": str(uuid4()),
        "expected_session_revision": client.get(base).json()["revision"],
    }
    response = client.post(base + "/drafting/continue", json=body)
    assert response.status_code == 202, response.text
    assert client.post(base + "/drafting/continue", json=body).json()["replayed"]
    assert deps.executor.run_once()
    assert len(model.requests) == 1
    return result


def visible(client, base, text=None, comment=""):
    session, detail = current(client, base)
    body = command(session, detail, text or "Kept")
    if text is None:
        body["document"] = detail["working_revision"]["document"]
    body.update(
        expected_evidence_version_id=session["evidence_version_id"],
        dependencies=detail["unit"]["dependencies"],
        comment=comment,
    )
    return session, detail, body


def confirm(client, base, text=None):
    session, detail, body = visible(client, base, text)
    url = base + "/units/" + detail["unit"]["unit_id"] + "/confirm"
    result = client.post(url, json=body)
    assert result.status_code == 200, result.text
    assert client.post(url, json=body).json()["replayed"]
    return result.json()


def complete(deps, client, base):
    visited = []
    for _ in range(40):
        session = client.get(base).json()
        if session["status"] == "review_complete":
            return visited
        assert session["status"] in {"awaiting_review", "needs_review"}, session
        visited.append(session["active_unit_id"])
        confirm(client, base)
        assert deps.executor.run_once()
    raise AssertionError("queue did not settle")


def reopen(client, base, target, suspended_text=None, comment=""):
    session = client.get(base).json()
    detail = client.get(base + "/units/" + target).json()
    body = {
        "request_id": str(uuid4()),
        "expected_session_revision": session["revision"],
        "expected_unit_revision": detail["unit"]["revision"],
        "expected_evidence_version_id": session["evidence_version_id"],
        "dependencies": detail["unit"]["dependencies"],
        "confirmed_revision_id": detail["unit"]["confirmed_revision_id"],
    }
    if session["active_unit_id"]:
        body.update(
            suspended_unit_id=session["active_unit_id"],
            suspended_review=visible(client, base, suspended_text, comment)[2],
        )
    url = base + "/units/" + target + "/reopen"
    result = client.post(url, json=body)
    assert result.status_code == 202, result.text
    assert client.post(url, json=body).json()["replayed"]
    return result.json()


def test_complete_queue_rewrites_and_exact_inputs(analytical_seed):
    _, sid, deps, client, base, model, _ = full(analytical_seed)
    frozen = client.get(base + "/evidence").json()
    for index in range(2):
        session, detail, body = visible(
            client, base, f"Latest unsaved {index}", f"Exact separate comment {index}"
        )
        url = base + "/units/" + session["active_unit_id"] + "/rewrite"
        result = client.post(url, json=body)
        assert result.status_code == 202, result.text
        assert client.post(url, json=body).json()["replayed"]
        assert deps.executor.run_once()
        payload = json.loads(model.requests[-1].input_text)
        assert model.requests[-1].profile == "mfi_rewrite"
        assert payload["rewrite_input"]["document"] == CanonicalDocument.model_validate(
            body["document"]
        ).model_dump(mode="json")
        assert payload["rewrite_input"]["comment"] == body["comment"]
        assert current(client, base)[1]["unit"]["working_comment"] == body["comment"]
        assert not deps.executor.run_once()
    confirmed = confirm(client, base, "Exact accepted earlier section")
    assert deps.executor.run_once()
    assert (
        json.loads(model.requests[-1].input_text)["earlier_confirmed_narrative"][0]["dependency"][
            "revision_id"
        ]
        == confirmed["confirmed_revision"]["revision_id"]
    )
    complete(deps, client, base)
    units = client.get(base + "/unit-plan").json()["units"]
    generated = [
        json.loads(r.input_text)["unit"] for r in model.requests if r.profile == "mfi_draft"
    ]
    assert [u["unit_id"] for u in generated] == [u["unit_id"] for u in units]
    assert [u["kind"] for u in generated][-2:] == ["country_context", "executive_summary"]
    assert len(model.requests) == len(units) + 2
    summary = json.loads(model.requests[-1].input_text)
    assert summary["confirmed_body_revision_vector"] == units[-1]["dependencies"]
    assert len(summary["confirmed_body_revision_vector"]) == len(units) - 1
    assert client.get(base + "/evidence").json() == frozen
    assert client.get(base).json()["current_report_snapshot_id"] is None
    with deps.repository.transaction() as tx:
        assert len(tx.scan("confirmations", session_id=sid)) == len(units)
        assert len(tx.scan("review_actions", session_id=sid)) == 2


def test_reopen_unchanged_suspended_edits_and_changed_body(analytical_seed):
    _, _, deps, client, base, model, _ = full(analytical_seed)
    first = current(client, base)[1]["unit"]["unit_id"]
    original = confirm(client, base)["confirmed_revision"]
    assert deps.executor.run_once()
    second = current(client, base)[1]["unit"]["unit_id"]
    reopen(client, base, first, "Suspended exact rich edits", "Suspended comment")
    assert deps.executor.run_once()
    assert current(client, base)[0]["active_unit_id"] == first
    same = confirm(client, base)
    assert same["confirmed_revision"]["revision_id"] == original["revision_id"]
    calls = len(model.requests)
    assert deps.executor.run_once()
    restored = current(client, base)[1]
    assert restored["unit"]["unit_id"] == second
    assert restored["working_revision"]["plain_text"].endswith("Suspended exact rich edits")
    assert restored["unit"]["working_comment"] == "Suspended comment"
    assert len(model.requests) == calls
    complete(deps, client, base)
    count = len(model.requests)
    summary_before = client.get(base + "/unit-plan").json()["units"][-1]
    reopen(client, base, first)
    assert deps.executor.run_once()
    confirm(client, base)
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "review_complete"
    assert len(model.requests) == count
    assert client.get(base + "/unit-plan").json()["units"][-1] == summary_before
    reopen(client, base, first)
    assert deps.executor.run_once()
    confirm(client, base, "Changed upstream text")
    affected = client.get(base + "/unit-plan").json()["units"]
    assert all(u["status"] == "needs_review" for u in affected[1:])
    assert deps.executor.run_once()
    complete(deps, client, base)
    assert len(model.requests) == count + 1  # only fresh summary, never automatic body rewrites
    final = client.get(base + "/unit-plan").json()["units"]
    assert not any(u["invalidation_reasons"] for u in final)
    assert (
        final[-1]["confirmed_revision_id"] != summary_before["confirmed_revision_id"]
        or final[-1]["dependencies"] != summary_before["dependencies"]
    )


def test_failed_rewrite_preserves_submission_and_retry_lineage(analytical_seed):
    _, sid, deps, client, base, model, _ = full(
        analytical_seed, modes=("valid", "authorization", "valid")
    )
    session, detail, body = visible(
        client, base, "Survives failed rewrite", "Keep this exact comment"
    )
    result = client.post(base + "/units/" + session["active_unit_id"] + "/rewrite", json=body)
    assert result.status_code == 202, result.text
    assert deps.executor.run_once()
    saved = current(client, base)[1]
    assert saved["working_revision"]["plain_text"].endswith("Survives failed rewrite")
    assert saved["unit"]["working_comment"] == body["comment"]
    op = client.get(base + "/operations/" + result.json()["operation_id"]).json()
    assert op["failure_class"] == "model_authorization_failed"
    retry = client.post(
        base + "/operations/" + op["operation_id"] + "/retry",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": client.get(base).json()["revision"],
            "expected_operation_attempt": 1,
        },
    )
    assert retry.status_code == 202, retry.text
    assert deps.executor.run_once()
    assert current(client, base)[0]["status"] == "awaiting_review"
    assert len(model.requests) == 3
    with deps.repository.transaction() as tx:
        assert not tx.scan("confirmations", session_id=sid)
        assert tx.get("operations", retry.json()["operation_id"])["retry_of"] == op["operation_id"]


def test_late_market_country_and_summary_failure_cycles(analytical_seed):
    _, _, deps, client, base, model, _ = full(analytical_seed)
    complete(deps, client, base)
    units = client.get(base + "/unit-plan").json()["units"]
    for target in [next(u for u in reversed(units) if u["kind"] == "market"), units[-2]]:
        prior_summary = client.get(base + "/units/" + units[-1]["unit_id"]).json()
        before_calls = len(model.requests)
        reopen(client, base, target["unit_id"])
        assert deps.executor.run_once()
        confirm(client, base, "Changed " + target["title"])
        after = client.get(base + "/unit-plan").json()["units"]
        assert all(u["status"] == "confirmed" for u in after[: target["drafting_position"]])
        if target["kind"] == "country_context":
            model.modes = (*(["valid"] * len(model.requests)), "authorization", "valid")
        assert deps.executor.run_once()
        if target["kind"] == "market":
            complete(deps, client, base)
        else:
            session = client.get(base).json()
            assert session["status"] == "operation_failed"
            detail = current(client, base)[1]
            assert detail["confirmed_revision"] == prior_summary["confirmed_revision"]
            assert (
                detail["unit"]["invalidation_reasons"]
                and detail["unit"]["summary_refresh_required"]
            )
            vector = json.loads(model.requests[-1].input_text)["confirmed_body_revision_vector"]
            failures = [
                o
                for o in client.get(base + "/operations").json()["operations"]
                if o["status"] == "failed"
            ]
            failed = failures[-1]
            result = client.post(
                base + "/operations/" + failed["operation_id"] + "/retry",
                json={
                    "request_id": str(uuid4()),
                    "expected_session_revision": session["revision"],
                    "expected_operation_attempt": failed["attempt"],
                },
            )
            assert result.status_code == 202, result.text
            assert deps.executor.run_once()
            assert (
                json.loads(model.requests[-1].input_text)["confirmed_body_revision_vector"]
                == vector
            )
            assert current(client, base)[1]["unit"]["status"] == "awaiting_review"
            complete(deps, client, base)
        assert len(model.requests) == before_calls + (
            2 if target["kind"] == "country_context" else 1
        )
        assert client.get(base).json()["status"] == "review_complete"


def test_explicit_slice_completion_preserves_old_checkpoints(analytical_seed):
    from hashlib import sha256
    from pathlib import Path

    root, _, deps, client, base, model, _ = setup(analytical_seed, 1, phase="round5")
    assert deps.executor.run_once()
    confirm(client, base)
    assert deps.executor.run_once()
    before = client.get(base + "/unit-plan").json()
    checkpoints = {
        str(p): sha256(p.read_bytes()).hexdigest()
        for p in (root / "checkpoints").glob("*")
        if p.is_file()
    }
    for _ in range(2):
        assert client.get(base).json()["status"] == "slice_complete"
        assert not deps.executor.run_once()
    assert len(model.requests) == 1
    body = {
        "request_id": str(uuid4()),
        "expected_session_revision": client.get(base).json()["revision"],
    }
    result = client.post(base + "/drafting/continue", json=body)
    assert result.status_code == 202, result.text
    assert deps.executor.run_once()
    assert len(model.requests) == 2
    after = client.get(base + "/unit-plan").json()
    assert after["units"][0] == before["units"][0]
    assert [u["unit_id"] for u in after["units"]] == [u["unit_id"] for u in before["units"]]
    assert all(
        sha256(Path(p).read_bytes()).hexdigest() == digest for p, digest in checkpoints.items()
    )


def test_rewrite_conflicts_corruption_and_single_accepted_action(analytical_seed):
    from app.shared.types import ArtifactRef

    _, sid, deps, client, base, model, _ = full(analytical_seed)
    session, detail, body = visible(client, base, "Exact protected text", "Keep the evidence")
    url = base + "/units/" + session["active_unit_id"] + "/rewrite"
    for field, invalid in [
        ("expected_review_id", str(uuid4())),
        ("expected_unit_revision", 0),
        ("expected_evidence_version_id", str(uuid4())),
        (
            "dependencies",
            [{"unit_id": str(uuid4()), "revision_id": str(uuid4()), "content_sha256": "a" * 64}],
        ),
    ]:
        bad = {**body, "request_id": str(uuid4()), field: invalid}
        assert client.post(url, json=bad).status_code == 409
    assert len(model.requests) == 1
    assert current(client, base)[1]["working_revision"] == detail["working_revision"]
    accepted = client.post(url, json=body)
    assert accepted.status_code == 202, accepted.text
    assert client.post(url, json=body).json()["replayed"]
    assert client.post(url, json={**body, "comment": "Different intent"}).status_code == 409
    assert client.post(url, json={**body, "request_id": str(uuid4())}).status_code == 409
    with deps.repository.transaction() as tx:
        assert len(tx.scan("review_actions", session_id=sid)) == 1
        receipt = tx.get("review_actions", body["request_id"])
    ref = ArtifactRef.model_validate(receipt["submitted_artifact"])
    path = deps.artifacts.path(ref.artifact_id)
    original = path.read_bytes()
    path.write_bytes(b"corrupt")
    try:
        assert client.post(url, json=body).status_code == 503
    finally:
        path.write_bytes(original)
    assert deps.executor.run_once()
    assert len(model.requests) == 2
    assert current(client, base)[0]["status"] == "awaiting_review"


def test_equivalent_serialization_reconfirmation_retains_dependency_identity(analytical_seed):
    from copy import deepcopy

    _, _, deps, client, base, model, _ = full(analytical_seed)
    first = current(client, base)[1]["unit"]["unit_id"]
    original = confirm(client, base)["confirmed_revision"]
    assert deps.executor.run_once()
    reopen(client, base, first)
    assert deps.executor.run_once()
    session, detail, body = visible(client, base)
    doc = deepcopy(body["document"])
    run = doc["blocks"][0]["content"][0]
    doc["blocks"][0]["content"] = [
        {**run, "text": run["text"][:8]},
        {**run, "text": run["text"][8:]},
    ]
    result = client.post(base + "/units/" + first + "/confirm", json={**body, "document": doc})
    assert result.status_code == 200, result.text
    assert result.json()["confirmed_revision"]["revision_id"] == original["revision_id"]
    assert result.json()["confirmation"]["content_sha256"] == original["content_sha256"]
    assert deps.executor.run_once()
    assert len(model.requests) == 2
    assert not current(client, base)[1]["unit"]["invalidation_reasons"]
