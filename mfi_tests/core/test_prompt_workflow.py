"""Version pinning and rendered caveats through the real HTTP/workflow boundary."""

# ruff: noqa: F811
import json
from dataclasses import replace
from io import BytesIO
from uuid import uuid4
from zipfile import ZipFile

import pytest
from draft_model import DraftModel
from test_full_review import complete, confirm, reopen
from test_reports import assembled, exported, reviewed, reviewed_seed  # noqa: F401
from test_sources import analytical_seed, copy_seed, scenario  # noqa: F401

from app.services.mfi_drafter import prompt_policy
from app.services.mfi_drafter.worker import register
from app.shared.persistence.records import update


@pytest.mark.parametrize(
    "version",
    [prompt_policy.VERSION_V2, prompt_policy.VERSION_V1, "mfi-integrated-context-v1"],
)
def test_version_survives_preparation_slice_and_new_full_operations(analytical_seed, version):
    root, sid, deps, client, base, _ = copy_seed(analytical_seed, "session-04b/pinning")
    # A fresh synthetic copy explicitly represents either a new or legacy session.
    # No saved request is edited or upgraded by this seed.
    with deps.repository.transaction() as tx:
        session = tx.get("sessions", sid)
        session = update(tx, "sessions", sid, session, prompt_version=version)
        op = tx.get("operations", session["active_operation_id"])
        update(
            tx, "operations", op["operation_id"], op, expected_session_revision=session["revision"]
        )
    scenario(root, reliefweb="empty", seerist="empty")
    assert deps.executor.run_once()
    session = client.get(base).json()
    assert session["prompt_version"] == version
    model = DraftModel(("valid",))
    deps = replace(deps, model=model)
    client.app.state.mfi_http.state.mfi.dependencies = deps
    register(deps)
    result = client.post(
        base + "/drafting/start",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": session["revision"],
            "max_units": 1,
        },
    )
    assert result.status_code == 202, result.text
    assert deps.executor.run_once()
    confirm(client, base)
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "slice_complete"
    old_checkpoint = deps.repository.read("draft_slice", sid)
    result = client.post(
        base + "/drafting/continue",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": client.get(base).json()["revision"],
        },
    )
    assert result.status_code == 202, result.text
    assert deps.executor.run_once()
    assert deps.repository.read("draft_slice", sid) == old_checkpoint
    assert len(model.requests) == 2
    is_4b = version in prompt_policy.SUPPORTED_VERSIONS
    expected_analytical = (
        prompt_policy.ANALYTICAL_POLICY_V2
        if version == prompt_policy.VERSION_V2
        else prompt_policy.ANALYTICAL_POLICY
    )
    assert (client.get(base).json()["prompt_version"] == version) == is_4b
    for request in model.requests:
        template = json.loads(request.input_text)["template_version"]
        assert template.startswith(version) == is_4b
        assert (expected_analytical in request.instructions) == is_4b
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=sid)
    if is_4b:
        assert {call["template_version"] for call in calls} == {
            json.loads(r.input_text)["template_version"] for r in model.requests
        }


def test_new_mfi_session_defaults_to_4b_v2(analytical_seed):
    _, _, _, client, base, _ = copy_seed(analytical_seed, "session-04b/default-v2")
    assert client.get(base).json()["prompt_version"] == prompt_policy.VERSION_V2 == "mfi-prompt-4b-v2"


def test_material_local_caveat_and_global_limits_reach_preview_and_docx(reviewed):
    _, _, deps, client, base = reviewed
    units = client.get(base + "/unit-plan").json()["units"]
    caveat = "The disputed adverse proportion was omitted because it was outside its stated scale. This prevents interpretation of that indicator; the valid availability score remains 7.2/10."
    reopen(client, base, units[0]["unit_id"])
    assert deps.executor.run_once()
    confirm(client, base, caveat)
    assert deps.executor.run_once()
    complete(deps, client, base)
    before = len(deps.model.requests)
    snapshot_id, _ = assembled(reviewed)
    _, export = exported(reviewed, snapshot_id)
    preview = client.get(base + "/reports/" + snapshot_id).json()
    assert caveat in json.dumps(preview["document"], ensure_ascii=False)
    inputs = deps.repository.read("report_inputs", snapshot_id)
    notes = [
        b["text"]
        for b in preview["document"]["blocks"]
        if b["kind"] == "note" and b["role"] == "limitation"
    ]
    for limitation in dict.fromkeys(inputs["limitations"]):
        assert notes.count(limitation) == 1
    assert inputs["limitations"], "The fixture must exercise a real global limitation"
    data = client.get(base + "/exports/" + export["export_id"] + "/download").content
    with ZipFile(BytesIO(data)) as archive:
        xml = archive.read("word/document.xml").decode("utf-8")
    assert caveat in xml
    for limitation in dict.fromkeys(inputs["limitations"]):
        # The supplied synthetic limitations contain no XML metacharacters.
        assert limitation in xml
    assert len(deps.model.requests) == before
