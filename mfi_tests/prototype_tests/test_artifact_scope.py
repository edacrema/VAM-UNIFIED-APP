"""Scoped verification on real PostgreSQL, with controlled objects and no GCP."""

import hashlib
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest
from psycopg.types.json import Jsonb

from app.shared.infrastructure.postgres.database import lock_id
from app.shared.persistence.ports import ArtifactScope, StorageError


def publish(stores, session, content=b"active report"):
    ref = stores.artifacts.put_immutable(content, "text/plain")
    with stores.repository.transaction(artifact_scope=ArtifactScope(session_id=session)) as tx:
        tx.put(
            "artifacts",
            str(ref.artifact_id),
            {"session_id": session, "artifact": ref.model_dump(mode="json"), "revision": 0},
        )
    return ref


def test_other_sessions_and_orphan_uploads_do_not_block_control_transactions(stores, monkeypatch):
    repo, artifacts = stores.repository, stores.artifacts
    # Seed a historical catalog above both previous global limits. Its objects
    # are unavailable: an active report must never attempt to read them.
    template = artifacts.put_immutable(b"historical", "text/plain")
    with repo.database.connection() as conn, conn.transaction():
        for index in range(2050):
            reference = template.model_dump(mode="json")
            digest = hashlib.sha256(str(index).encode()).hexdigest()
            reference.update(
                artifact_id=str(uuid5(NAMESPACE_URL, "mfi:sha256:" + digest)),
                sha256=digest,
                size=1024 * 1024,
            )
            conn.execute(
                "INSERT INTO artifact_generations VALUES(%s,%s,'1')",
                (reference["artifact_id"], Jsonb(reference)),
            )
    active = publish(stores, "active")
    artifacts.put_immutable(b"orphan from an interrupted request", "text/plain")
    original = artifacts.transport.read
    read_ids = []

    def read(identity, generation, size):
        assert identity == str(active.artifact_id)
        assert artifacts._scope.get() is None
        with repo.database.connection() as conn:
            assert conn.execute(
                "SELECT pg_try_advisory_xact_lock(%s) AS free",
                (lock_id(repo.database.config.schema),),
            ).fetchone()["free"]
        read_ids.append(identity)
        return original(identity, generation, size)

    monkeypatch.setattr(artifacts.transport, "read", read)
    with repo.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
        tx.put("metadata", "check", {"status": "ok"})
    assert read_ids == []
    with repo.transaction(
        artifact_scope=ArtifactScope(session_id="active", include_new=False)
    ) as tx:
        old = tx.get("artifacts", active.artifact_id)
        tx.put("artifacts_copy", "checked", old)
    assert read_ids == [str(active.artifact_id)]


def test_scoped_upload_reuse_replay_and_corruption(stores):
    repo, artifacts = stores.repository, stores.artifacts
    ref = publish(stores, "first")
    # Re-uploading an already registered object still supplies it to a new
    # validation command, before it belongs to that command's session.
    same = artifacts.put_immutable(b"active report", "application/octet-stream")
    outcome = {"artifact": same.model_dump(mode="json")}
    calls = []

    def accept(tx):
        calls.append(True)
        tx.put("validated_inputs", "new", outcome, immutable=True)
        return outcome

    args = ("validate", uuid4(), "a" * 64, {}, accept)
    assert repo.command(*args, artifact_scope=ArtifactScope()) == (outcome, False)
    assert repo.command(*args, artifact_scope=ArtifactScope()) == (outcome, True)
    assert calls == [True]
    artifacts.transport.damage(ref, None)
    with pytest.raises(StorageError):
        repo.command(*args, artifact_scope=ArtifactScope())
    assert calls == [True]
    with pytest.raises(StorageError):
        with repo.transaction(artifact_scope=ArtifactScope(session_id="first")) as tx:
            tx.put("metadata", "rolled-back", {"value": 1})
            tx.put("artifacts_copy", "broken", outcome)
    assert repo.read("metadata", "rolled-back") is None


def test_changed_scope_reprepares_without_repeating_command_callback(stores, monkeypatch):
    repo, artifacts = stores.repository, stores.artifacts
    ref = publish(stores, "active")
    original = artifacts.transport.read
    reads, calls = [], []

    def read(*args):
        result = original(*args)
        reads.append(True)
        if len(reads) == 1:
            with repo.database.connection() as conn:
                conn.execute(
                    "INSERT INTO records(collection,id,session_id,revision,immutable,value) "
                    "VALUES('metadata','concurrent','active',0,false,%s)",
                    (Jsonb({"session_id": "active", "version": "new"}),),
                )
        return result

    monkeypatch.setattr(artifacts.transport, "read", read)

    def accept(tx):
        calls.append(True)
        assert tx.get("metadata", "concurrent")["version"] == "new"
        return {"artifact": ref.model_dump(mode="json")}

    repo.command(
        "active",
        uuid4(),
        "a" * 64,
        {},
        accept,
        artifact_scope=ArtifactScope(session_id="active"),
    )
    assert len(reads) == 2
    assert calls == [True]


def test_concurrent_duplicate_upload_hints_are_request_local(stores):
    repo, artifacts = stores.repository, stores.artifacts
    publish(stores, "existing")
    uploaded, first_done = Barrier(2), Event()

    def validate(index):
        ref = artifacts.put_immutable(b"active report", "text/plain")
        uploaded.wait(timeout=10)
        if index:
            assert first_done.wait(timeout=10)
        value = {"artifact": ref.model_dump(mode="json")}

        def accept(tx):
            tx.put("validated_inputs", str(index), value, immutable=True)
            return value

        result = repo.command(
            "validation", uuid4(), "a" * 64, {}, accept, artifact_scope=ArtifactScope()
        )
        first_done.set()
        return result

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(validate, (0, 1)))
    assert all(not replayed for _, replayed in results)
    assert repo.read("validated_inputs", "0") == repo.read("validated_inputs", "1")
