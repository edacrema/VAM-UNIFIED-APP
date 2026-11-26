"""Generic storage guarantees; no MFI workflow, graph or provider."""

from uuid import UUID

import pytest

from app.shared.persistence.ports import StorageConflict, StorageError

REQUEST = UUID("50000000-0000-4000-8000-000000000001")


def test_atomic_read_your_writes_and_rollback(storage):
    repo = storage.repository
    with repo.transaction() as tx:
        tx.put("generic", "a", {"revision": 0, "value": "first"})
        assert tx.get("generic", "a")["value"] == "first"
        tx.put("generic", "a", {"revision": 1, "value": "second"}, expected=0)
        assert tx.get("generic", "a")["value"] == "second"
        assert tx.scan("generic") == [tx.get("generic", "a")]
    with pytest.raises(RuntimeError, match="abort"):
        with repo.transaction() as tx:
            tx.put("generic", "a", {"revision": 2, "value": "lost"}, expected=1)
            tx.put("generic", "b", {"revision": 0})
            raise RuntimeError("abort")
    reopened = storage.reopen().repository
    assert reopened.read("generic", "a") == {"revision": 1, "value": "second"}
    assert reopened.read("generic", "b") is None


@pytest.mark.parametrize(
    "expected,revision,code",
    [(None, 1, "record_exists"), (4, 5, "stale_revision"), (0, 0, "revision_must_increment")],
)
def test_compare_and_swap_rejects_without_mutation(storage, expected, revision, code):
    with storage.repository.transaction() as tx:
        tx.put("generic", "a", {"revision": 0})
    with pytest.raises(StorageConflict, match=code):
        with storage.repository.transaction() as tx:
            tx.put("generic", "a", {"revision": revision}, expected=expected)
    assert storage.repository.read("generic", "a") == {"revision": 0}
    with pytest.raises(StorageConflict, match="stale_revision"):
        with storage.repository.transaction() as tx:
            tx.put("generic", "absent", {"revision": 1}, expected=0)


def test_explicit_immutable_record_cannot_be_replaced(storage):
    with storage.repository.transaction() as tx:
        tx.put("generic", "a", {"revision": 0}, immutable=True)
    with pytest.raises(StorageConflict):
        with storage.repository.transaction() as tx:
            tx.put("generic", "a", {"revision": 1}, expected=0)
    assert storage.reopen().repository.read("generic", "a") == {"revision": 0}


def test_command_receipt_and_writes_commit_or_rollback_together(storage):
    repo = storage.repository

    def abort(tx):
        tx.put("generic", "a", {"revision": 0})
        raise RuntimeError("abort")

    with pytest.raises(RuntimeError, match="abort"):
        repo.command("scope", REQUEST, "a" * 64, {"payload": 1}, abort)
    assert repo.read("generic", "a") is None

    def accept(tx):
        tx.put("generic", "a", {"revision": 0})
        assert tx.get("generic", "a") == {"revision": 0}
        return {"accepted": "a"}

    assert repo.command("scope", REQUEST, "a" * 64, {"payload": 1}, accept) == (
        {"accepted": "a"},
        False,
    )
    reopened = storage.reopen().repository
    assert reopened.command(
        "scope", REQUEST, "a" * 64, {"payload": 1}, lambda _: pytest.fail("replay called accept")
    ) == ({"accepted": "a"}, True)
    with pytest.raises(StorageConflict, match="idempotency_conflict"):
        reopened.command("scope", REQUEST, "b" * 64, {"payload": 2}, accept)
    # Namespaces isolate request identities; the fingerprint is supplied by the caller.
    assert reopened.command("another", REQUEST, "b" * 64, {}, lambda _: {"other": True}) == (
        {"other": True},
        False,
    )


def test_scans_are_lexical_exclusive_bounded_and_session_filtered(storage):
    repo = storage.repository
    with repo.transaction() as tx:
        for identity in ["c", "a", "d", "b"]:
            tx.put(
                "generic",
                identity,
                {"id": identity, "session_id": "s1" if identity != "b" else "s2"},
            )
        assert [v["id"] for v in tx.scan("generic", limit=2)] == ["a", "b"]
        assert [v["id"] for v in tx.scan("generic", after="b")] == ["c", "d"]
        assert [v["id"] for v in tx.scan("generic", session_id="s1", after="a", limit=1)] == ["c"]
        assert tx.scan("generic", after="z") == []
        for limit in (0, 101, -1):
            with pytest.raises(ValueError):
                tx.scan("generic", limit=limit)
    with repo.transaction() as tx:
        for identity in ["c", "a", "b"]:
            tx.put("sessions", identity, {"session_id": identity})
    first, cursor = repo.list_sessions(None, 2)
    assert [v["session_id"] for v in first] == ["a", "b"] and cursor == "b"
    assert repo.list_sessions(cursor, 2) == ([{"session_id": "c"}], None)
    # An exactly full final page returns its last identity, followed by an empty page.
    assert repo.list_sessions("b", 1) == ([{"session_id": "c"}], "c")
    assert repo.list_sessions("c", 1) == ([], None)


def test_artifacts_are_content_addressed_immutable_and_reopenable(storage):
    a = storage.artifacts.put_immutable(b"synthetic bytes", "text/plain")
    b = storage.artifacts.put_immutable(b"synthetic bytes", "application/octet-stream")
    assert a.artifact_id == b.artifact_id and a.sha256 == b.sha256
    assert a.size == 15 and b.mime_type == "application/octet-stream"
    assert storage.reopen().artifacts.read_verified(a) == b"synthetic bytes"
    different = storage.artifacts.put_immutable(b"other", "text/plain")
    assert different.artifact_id != a.artifact_id
    assert storage.artifacts.read_verified(a) == b"synthetic bytes"
    storage.artifacts.verify_references({"nested": [({"ref": a.model_dump(mode="json")},)]})


@pytest.mark.parametrize("fault", ["missing", "corrupt", "size", "identity", "hash"])
def test_artifact_integrity_fails_explicitly(storage, fault):
    ref = storage.artifacts.put_immutable(b"synthetic", "text/plain")
    altered = ref
    if fault in {"missing", "corrupt"}:
        storage.damage(ref, None if fault == "missing" else b"corrupted")
    else:
        altered = ref.model_copy(
            update={
                "size": ref.size + 1,
            }
            if fault == "size"
            else {
                "artifact_id": REQUEST,
            }
            if fault == "identity"
            else {
                "sha256": "0" * 64,
            }
        )
    with pytest.raises(StorageError):
        storage.artifacts.read_verified(altered)
    with pytest.raises(StorageError):
        storage.artifacts.verify_references({"nested": [{"ref": altered.model_dump(mode="json")}]})
    if fault == "corrupt":
        with pytest.raises(StorageError):
            storage.artifacts.put_immutable(b"synthetic", "text/plain")


def test_missing_reference_rolls_back_record_and_replay_checks_bytes(storage):
    ref = storage.artifacts.put_immutable(b"retained", "text/plain")
    outcome = {"nested": [ref.model_dump(mode="json")]}
    assert storage.repository.command("scope", REQUEST, "a" * 64, {}, lambda _: outcome) == (
        outcome,
        False,
    )
    storage.damage(ref, None)
    with pytest.raises(StorageError):
        storage.repository.command("scope", REQUEST, "a" * 64, {}, lambda _: pytest.fail("replay"))
    with pytest.raises(StorageError):
        with storage.repository.transaction() as tx:
            tx.put("generic", "first", {})
            tx.put("generic", "second", outcome)
    assert storage.repository.read("generic", "first") is None
    assert storage.repository.read("generic", "second") is None
