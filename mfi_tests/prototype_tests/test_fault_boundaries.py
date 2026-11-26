"""Additional fail-closed cases; no cloud service is contacted."""

from datetime import timedelta

import httpx
import pytest
from cloud_support import ControlledObjectTransport
from langgraph.checkpoint.base import empty_checkpoint
from test_checkpoints import config, seed

from app.services.mfi_drafter import operation_runtime
from app.services.mfi_drafter.worker import checkpoint_owner
from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
from app.shared.infrastructure.gcp.gcs_transport import GCSJsonTransport
from app.shared.persistence.ports import StorageConflict, StorageError


@pytest.mark.parametrize("status", [403, 404, 500, 503])
def test_gcs_failure_is_explicit_and_sanitized(status):
    transport = GCSJsonTransport(
        "synthetic-bucket",
        "phase5/failure",
        lambda: "private-token",
        client=httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(status, text="private-payload")
            )
        ),
    )
    artifacts = GCSArtifacts(transport)
    with pytest.raises(StorageError) as error:
        artifacts.put_immutable(b"controlled", "text/plain")
    assert all(
        value not in str(error.value)
        for value in ("private-token", "private-payload", "synthetic-bucket", "https://")
    )
    artifacts.close()


def test_gcs_network_error_never_silently_falls_back():
    def fail(request):
        raise httpx.ConnectError("private endpoint", request=request)

    transport = GCSJsonTransport(
        "synthetic-bucket",
        "phase5/failure",
        lambda: "private-token",
        client=httpx.Client(transport=httpx.MockTransport(fail)),
    )
    with pytest.raises(StorageError, match="transport failed"):
        GCSArtifacts(transport).put_immutable(b"synthetic", "text/plain")
    transport.close()


def test_receipt_expiry_rolls_back_all_records(stores, monkeypatch):
    import app.shared.infrastructure.gcp.artifacts as module

    ref = stores.artifacts.put_immutable(b"receipt", "text/plain")
    original = module.time.monotonic
    with pytest.raises(StorageError, match="expired"):
        with stores.repository.transaction() as tx:
            tx.put("generic", "rollback", {})
            tx.put("generic", "artifact", ref.model_dump(mode="json"))
            monkeypatch.setattr(module.time, "monotonic", lambda: original() + 61)
    monkeypatch.undo()
    assert stores.repository.read("generic", "rollback") is None
    assert stores.repository.read("generic", "artifact") is None


def test_generation_change_is_detected_after_reopen(stores, tmp_path):
    ref = stores.artifacts.put_immutable(b"retained", "text/plain")
    with stores.repository.transaction() as tx:
        tx.put("generic", "ref", {"ref": ref.model_dump(mode="json")})
    transport = ControlledObjectTransport(tmp_path / "objects.sqlite")
    transport.damage(ref, b"retained")
    fresh = GCSArtifacts(transport)
    fresh.generation_lookup = stores.repository.artifact_generation
    with pytest.raises(StorageError):
        fresh.read_verified(ref)


def test_final_checkpoint_fence_rolls_back_actual_write(stores, monkeypatch):
    seed(stores.repository)
    context = operation_runtime.claim(stores.repository, "op")
    real_fence = operation_runtime.fence
    count = 0

    def fence(tx, operation, token):
        nonlocal count
        count += 1
        if count == 2:
            clock = operation_runtime.now
            monkeypatch.setattr(operation_runtime, "now", lambda: clock() + timedelta(minutes=6))
        return real_fence(tx, operation, token)

    import app.services.mfi_drafter.worker as worker

    monkeypatch.setattr(worker, "fence", fence)
    with stores.checkpoints.open(owner=checkpoint_owner(context)) as saver:
        with pytest.raises(StorageConflict, match="ownership_lost"):
            saver.put(config(), empty_checkpoint(), {"source": "input", "step": 0}, {})
        assert saver.get_tuple(config()) is None
    assert count == 2
