"""Real composition and structural doubles retain independent dispatch/worker roles."""

from dataclasses import replace
from unittest.mock import create_autospec

import pytest

from app.bootstrap import compose
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.worker import local_worker, register
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.execution import LocalWorkerControl, OperationExecutor
from app.shared.persistence.ports import ArtifactStore


def test_required_storage_dependencies_and_optional_model(tmp_path):
    with pytest.raises(TypeError):
        MfiRuntime()
    deps = compose(Settings("local", "http://localhost", tmp_path))
    assert deps.model is None
    assert local_worker(deps) is deps.executor
    register(deps)
    assert set(local_worker(deps).handlers) == {
        "assemble",
        "export",
        "draft",
        "confirm",
        "rewrite",
        "reopen",
        "prepare",
        "context_retry",
        "preparation_continue",
    }
    assert not local_worker(deps).run_once()
    local_worker(deps).stop()
    local_worker(deps).run()


def test_dispatch_only_double_needs_no_poller(tmp_path):
    deps = compose(Settings("local", "http://localhost", tmp_path))
    dispatcher = create_autospec(OperationExecutor, instance=True, spec_set=True)
    injected = replace(deps, executor=dispatcher)
    dispatcher.submit("session", "operation")
    assert not hasattr(dispatcher, "run_once")
    assert not hasattr(dispatcher, "recover_pending")
    with pytest.raises(TypeError, match="Local worker requires"):
        register(injected)


def test_structural_worker_double_and_artifact_reference_port(tmp_path):
    deps = compose(Settings("local", "http://localhost", tmp_path))
    worker = create_autospec(LocalWorkerControl, instance=True)
    worker.handlers = {}
    dispatcher = replace(deps, executor=worker)
    register(dispatcher)
    assert "prepare" in worker.handlers
    artifact = create_autospec(ArtifactStore, instance=True, spec_set=True)
    artifact.verify_references({"nested": []})
    artifact.verify_references.assert_called_once_with({"nested": []})
