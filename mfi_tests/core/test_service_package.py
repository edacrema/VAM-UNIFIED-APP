"""Application boundary checks with real synthetic storage and explicit doubles."""

import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import create_autospec
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes

from app.api import create_app
from app.bootstrap import compose
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter import service
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.execution import OperationExecutor
from app.shared.persistence.ports import StorageConflict, StorageError
from scripts.check_architecture import inspect_python

ROOT = Path(__file__).resolve().parents[2]


def test_facade_commands_replay_and_reads_match_http_without_dispatch(tmp_path):
    settings = Settings("local", "http://localhost", tmp_path)
    deps = compose(settings)
    dispatch = create_autospec(OperationExecutor, instance=True, spec_set=True)
    deps = replace(deps, executor=dispatch, model=None, sources={})
    preview = service.validate_csv(deps, build_csv_bytes(SyntheticSpec(market_count=2)), uuid4())
    command = s.CreateSession(
        request_id=uuid4(),
        validated_input_id=preview.validation_id,
        input_sha256=preview.input_sha256,
    )
    outcome = service.create_session(command, deps).model_dump(mode="json")
    session_id = UUID(str(outcome["session_id"]))
    client = TestClient(create_app(settings, deps))
    response = client.post("/api/v1/mfi/sessions", json=command.model_dump(mode="json"))
    assert response.status_code == 202
    assert response.json() == {**outcome, "replayed": True}
    dispatch.reset_mock()
    base = f"/api/v1/mfi/sessions/{session_id}"
    assert client.get(base).json() == service.get_session(session_id, deps).model_dump(mode="json")
    assert client.get("/api/v1/mfi/sessions?limit=1").json() == service.list_sessions(
        deps, limit=1
    ).model_dump(mode="json")
    assert client.get(base + "/operations?limit=1").json() == service.list_operations(
        session_id, deps, limit=1
    ).model_dump(mode="json")
    assert service.list_sessions(deps, cursor=str(session_id), limit=1).sessions == ()
    with pytest.raises(StorageConflict, match="record_not_found"):
        service.get_operation(uuid4(), UUID(outcome["operation_id"]), deps)
    assert (
        client.get(
            f"/api/v1/mfi/sessions/{uuid4()}/operations/{outcome['operation_id']}"
        ).status_code
        == 404
    )
    with pytest.raises(StorageConflict) as error:
        service.create_session(command.model_copy(update={"input_sha256": "f" * 64}), deps)
    response = client.post(
        "/api/v1/mfi/sessions",
        json=command.model_copy(update={"input_sha256": "f" * 64}).model_dump(mode="json"),
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == error.value.code
    dispatch.submit.assert_not_called()


def test_facade_artifact_ownership_and_bytes_are_verified(tmp_path):
    deps = compose(Settings("local", "http://localhost", tmp_path))
    session_id = uuid4()
    ref = deps.artifacts.put_immutable(b"synthetic download", "text/csv")
    private_ref = deps.artifacts.put_immutable(b"private article text", "text/plain")
    with deps.repository.transaction() as tx:
        tx.put("sessions", session_id, {"session_id": str(session_id)})
        tx.put(
            "preparation",
            session_id,
            {
                "session_id": str(session_id),
                "numerical_tables": [
                    {"name": "mfi_dimension_raw.csv", "artifact": ref.model_dump(mode="json")}
                ],
                "figures": [],
            },
        )
        tx.put(
            "artifacts",
            f"{session_id}:{ref.artifact_id}",
            {"session_id": str(session_id), "artifact": ref.model_dump(mode="json")},
        )
        tx.put(
            "artifacts",
            f"{session_id}:{private_ref.artifact_id}",
            {"session_id": str(session_id), "artifact": private_ref.model_dump(mode="json")},
        )
    result = service.get_artifact(session_id, ref.artifact_id, deps)
    assert (result.content, result.sha256, result.mime_type) == (
        b"synthetic download",
        ref.sha256,
        "text/csv",
    )
    with pytest.raises(StorageConflict, match="record_not_found"):
        service.get_artifact(session_id, private_ref.artifact_id, deps)
    with pytest.raises(StorageConflict, match="record_not_found"):
        service.get_artifact(uuid4(), ref.artifact_id, deps)
    deps.artifacts.path(ref.artifact_id).write_bytes(b"corrupt")
    with pytest.raises(StorageError):
        service.get_artifact(session_id, ref.artifact_id, deps)


def test_download_requires_the_export_snapshot_to_belong_to_session(tmp_path):
    deps = compose(Settings("local", "http://localhost", tmp_path))
    session_id, snapshot_id, export_id = uuid4(), uuid4(), uuid4()
    ref = deps.artifacts.put_immutable(b"synthetic saved export", "application/octet-stream")
    value = s.ReportExport(
        export_id=export_id,
        session_id=session_id,
        snapshot_id=snapshot_id,
        operation_id=uuid4(),
        artifact=ref,
        filename=f"mfi-report-v1-{snapshot_id}.docx",
        created_at=datetime.now(UTC),
    )
    with deps.repository.transaction() as tx:
        tx.put("report_exports", export_id, value.model_dump(mode="json"))
        tx.put("report_snapshots", snapshot_id, {"session_id": str(uuid4())})
    with pytest.raises(StorageConflict, match="record_not_found"):
        service.download_report(session_id, export_id, deps)


def test_service_import_is_inert_and_does_not_require_fastapi(tmp_path):
    script = """
import builtins, socket, sqlite3, threading
from pathlib import Path
from unittest.mock import patch
import dotenv
original = builtins.__import__
def independent(name, *args, **kwargs):
    if name == 'fastapi' or name.startswith('fastapi.'):
        raise AssertionError('HTTP framework imported by application')
    return original(name, *args, **kwargs)
def forbidden(*args, **kwargs):
    raise AssertionError('Import initialized a resource')
with patch.object(builtins, '__import__', independent), \
     patch.object(Path, 'mkdir', forbidden), \
     patch.object(sqlite3, 'connect', forbidden), \
     patch.object(threading.Thread, 'start', forbidden), \
     patch.object(socket, 'getaddrinfo', forbidden), \
     patch.object(dotenv, 'load_dotenv', forbidden):
    from app.services.mfi_drafter import service, runtime, worker, state
    from app.services.mfi_drafter import model_contracts, source_policy, storage_policy
    from app import bootstrap
"""
    from subprocess_support import python_child

    arguments, child_env = python_child(
        ["-c", script],
        {
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "mfi_tests/core")]),
            "PYTHON_DOTENV_DISABLED": "1",
        },
    )
    result = subprocess.run(
        arguments,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env=child_env,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert list(tmp_path.iterdir()) == []


def test_runtime_policies_are_connected_before_single_initial_recovery(tmp_path, monkeypatch):
    from app.services.mfi_drafter.operation_runtime import MfiOperationQueue
    from app.services.mfi_drafter.runtime import MfiRuntime
    from app.services.mfi_drafter.source_policy import SOURCE_POLICY
    from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
    from app.services.mfi_drafter.worker import register

    seen = []
    original = MfiOperationQueue.recover

    def recover(queue):
        assert queue.repository.policy is STORAGE_POLICY
        seen.append(queue.repository)
        return original(queue)

    monkeypatch.setattr(MfiOperationQueue, "recover", recover)
    deps = compose(Settings("local", "http://localhost", tmp_path))
    assert isinstance(deps, MfiRuntime)
    assert seen == [deps.repository]
    assert deps.checkpoints.policy is CHECKPOINT_POLICY
    assert all(source.policy is SOURCE_POLICY for source in deps.sources.values())
    register(deps)
    assert seen == [deps.repository]


def test_graphs_use_the_authoritative_state_schemas():
    from app.services.mfi_drafter import graph, state

    assert graph.preparation_graph(None, None, None).builder.state_schema is state.PreparationState
    for factory in (graph.drafting_graph, graph.full_review_graph):
        assert factory(None, None, None).builder.state_schema is state.DraftState
    assert state.PreparationState.__total__ is True
    assert state.DraftState.__total__ is False
    assert state.PreparationState.__required_keys__ == {"session_id", "decision"}
    assert state.DraftState.__optional_keys__ == {"session_id", "unit_id", "resume"}
    assert not hasattr(state, "GraphState")


def test_model_request_keeps_the_producer_schema_and_closed_profile_validation():
    from pydantic import ValidationError

    from app.services.mfi_drafter.model_contracts import ModelRequest

    expected = json.loads((ROOT / "contracts/model-request-session-02.json").read_text())
    assert ModelRequest.model_json_schema() == expected
    request = dict(
        instructions="synthetic",
        input_text="evidence",
        response_schema={},
        max_output_tokens=32,
        timeout_seconds=1,
    )
    for profile in ("mfi_draft", "mfi_rewrite"):
        assert (
            ModelRequest(profile=profile, **request).model_dump(mode="json")["profile"] == profile
        )
    for profile in ("mfi_context", "draft", "", "unknown", None, 1):
        with pytest.raises(ValidationError):
            ModelRequest(profile=profile, **request)


@pytest.mark.parametrize(
    "source",
    [
        "from app import services",
        "from ...services.mfi_drafter import graph",
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from app.services.mfi_drafter.runtime import MfiRuntime",
        "from importlib import import_module as load\nload('app.services.mfi_drafter.runtime')",
        "import importlib\nimportlib.import_module('app.' + 'services.mfi_drafter.runtime')",
        "MODULE = 'app.services.mfi_drafter.runtime'",
        "def callback():\n    from app.services.mfi_drafter import service",
    ],
)
def test_shared_rejects_hidden_or_indirect_product_dependencies(source):
    assert inspect_python("backend/app/shared/persistence/records.py", source)


@pytest.mark.parametrize(
    "source",
    [
        "from app.services.mfi_drafter import graph",
        "from ..worker import register",
        "from .. import router",
        "from fastapi import Request",
    ],
)
def test_nodes_reject_orchestration_and_http_dependencies(source):
    assert inspect_python("backend/app/services/mfi_drafter/nodes/draft_unit.py", source)
