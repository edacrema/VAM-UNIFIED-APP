"""MFI policy conformance, separate from generic persistence tests.

The workflow integration/restart suites remain authoritative for human review,
retry lineage, frozen dependencies and report publication.
"""

import pytest

from app.services.mfi_drafter.operation_runtime import MfiOperationQueue, claim, recover
from app.shared.infrastructure.local.executor import LocalExecutor
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import update


def seed(repo, operation_id="op"):
    with repo.transaction() as tx:
        tx.put(
            "sessions",
            "s",
            {
                "session_id": "s",
                "revision": 0,
                "active_operation_id": operation_id,
                "status": "drafting",
                "evidence_version_id": None,
            },
        )
        tx.put(
            "operations",
            operation_id,
            {
                "operation_id": operation_id,
                "session_id": "s",
                "revision": 0,
                "status": "pending",
                "kind": "draft",
                "expected_session_revision": 0,
                "evidence_version_id": None,
            },
        )


@pytest.mark.parametrize(
    "collection",
    [
        "revisions",
        "confirmations",
        "evidence",
        "validated_inputs",
        "operation_results",
        "artifacts",
    ],
)
def test_protected_collections_are_immutable_without_caller_flag(storage, collection):
    with storage.repository.transaction() as tx:
        tx.put(collection, "record", {"revision": 0})
    with pytest.raises(StorageConflict):
        with storage.repository.transaction() as tx:
            tx.put(collection, "record", {"revision": 1}, expected=0)
    assert storage.repository.read(collection, "record") == {"revision": 0}


def test_active_slot_and_operation_session_constraint(storage):
    seed(storage.repository)
    for status in ("pending", "running"):
        with pytest.raises(StorageConflict):
            with storage.repository.transaction() as tx:
                tx.put("operations", "other", {"session_id": "s", "status": status})
    with pytest.raises(StorageConflict):
        with storage.repository.transaction() as tx:
            tx.put("operations", "orphan", {"session_id": "absent", "status": "pending"})
    with storage.repository.transaction() as tx:
        update(tx, "operations", "op", tx.get("operations", "op"), status="failed")
        tx.put("operations", "next", {"session_id": "s", "status": "pending"})
    # Session ownership for arbitrary reads belongs to the domain, not Repository.read.
    from types import SimpleNamespace

    from app.services.mfi_drafter.service import read_record

    with pytest.raises(StorageConflict, match="record_not_found"):
        read_record(SimpleNamespace(repository=storage.repository), "operations", "next", "other")


def test_claim_replacement_and_expired_publication_are_fenced(storage):
    seed(storage.repository)
    first = claim(storage.repository, "op", seconds=0)
    assert recover(storage.repository) == ["op"]
    second = claim(storage.repository, "op")
    assert second.token != first.token
    assert claim(storage.repository, "op") is None
    with pytest.raises(StorageConflict, match="ownership_lost"):
        first.publish(lambda tx, *_: tx.put("generic", "forbidden", {}))
    assert storage.repository.read("generic", "forbidden") is None
    second.publish(lambda tx, *_: tx.put("operation_results", "op", {"result": "retained"}))
    second.finish()
    assert storage.reopen().repository.read("operations", "op")["status"] == "succeeded"


@pytest.mark.parametrize("saved,status", [(False, "uncertain"), (True, "pending")])
def test_recovery_never_implicitly_repeats_unknown_external_work(storage, saved, status):
    seed(storage.repository)
    owner = claim(storage.repository, "op")
    owner.external_call_started()
    if saved:
        owner.publish(lambda tx, *_: tx.put("operation_results", "op", {"result": "retained"}))
    with storage.repository.transaction() as tx:
        update(
            tx, "operations", "op", tx.get("operations", "op"), deadline="2000-01-01T00:00:00+00:00"
        )
    recover(storage.repository)
    assert storage.repository.read("operations", "op")["status"] == status
    if not saved:
        assert claim(storage.repository, "op") is None
        assert storage.repository.read("sessions", "s")["active_operation_id"] is None


@pytest.mark.parametrize("external,status", [(False, "failed"), (True, "uncertain")])
def test_local_worker_failure_distinguishes_unknown_external_outcome(storage, external, status):
    seed(storage.repository)
    queue = MfiOperationQueue(storage.repository)
    worker = LocalExecutor(queue, queue.submit)
    calls = []

    def fail(context):
        calls.append(context.operation_id)
        if external:
            context.external_call_started()
        raise RuntimeError("synthetic failure")

    worker.handlers["draft"] = fail
    assert worker.run_once()
    assert not worker.run_once()
    assert calls == ["op"]
    assert storage.repository.read("operations", "op")["status"] == status
