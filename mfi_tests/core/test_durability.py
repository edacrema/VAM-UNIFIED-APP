import json
import os
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest
from durable_graph import graph
from durable_support import SESSION, UNIT, command, dependencies, seed
from subprocess_support import fault_marker, python_child

from app.services.mfi_drafter.operation_runtime import claim, recover
from app.services.mfi_drafter.operation_runtime import now as utc_now
from app.services.mfi_drafter.revisions import commit_editor
from app.services.mfi_drafter.storage_policy import STORAGE_POLICY
from app.shared.infrastructure.local.checkpoints import thread_config
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.persistence.ports import StorageConflict, StorageError

QA = Path(__file__).resolve().parents[2] / "qa/p03"


@pytest.fixture
def root():
    path = QA / ("run-" + uuid4().hex)
    path.mkdir(parents=True)
    return path


def process(root, fault="none", action="run", kill=False):
    repo_root = Path(__file__).resolve().parents[2]
    core_dir = Path(__file__).resolve().parent
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(repo_root), str(core_dir)]),
        "PYTHONUTF8": "1",
    }
    marker, env = fault_marker(root, env)
    log = (root / (action + "-" + fault + ".log")).open("w", encoding="utf-8")
    arguments, env = python_child(
        [str(Path(__file__).with_name("durable_process.py")), str(root), action, fault], env
    )
    proc = subprocess.Popen(
        arguments,
        env=env,
        stdout=log,
        stderr=log,
    )
    try:
        if kill:
            deadline = time.monotonic() + 45
            while (
                not marker.with_suffix(".json").exists()
                and proc.poll() is None
                and time.monotonic() < deadline
            ):
                time.sleep(0.02)
            assert marker.with_suffix(".json").exists(), (
                root / (action + "-" + fault + ".log")
            ).read_text()
            assert json.loads(marker.with_suffix(".json").read_text())["pid"] == proc.pid
            proc.kill()
        assert proc.wait(timeout=45) == (0 if not kill else proc.returncode)
        if kill:
            marker.with_suffix(".death.json").write_text(
                json.dumps({"pid": proc.pid, "boundary": fault, "exit_code": proc.returncode})
            )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        log.close()


def expire(root):
    # Actual wall-clock deadline, no DB replacement or reconstructed in-memory state.
    deps = dependencies(root)
    from datetime import datetime

    with deps.repository.transaction() as tx:
        deadlines = [
            datetime.fromisoformat(operation["deadline"])
            for operation in tx.scan("operations", session_id=SESSION)
            if operation["status"] == "running" and operation.get("deadline")
        ]
    if deadlines:
        time.sleep(max(0, (max(deadlines) - utc_now()).total_seconds()) + 0.05)
    recover(deps.repository)
    return deps


@pytest.mark.parametrize("fault", ["intent_committed", "candidate_saved", "human_review"])
def test_process_restart_restores_candidate_edit_confirmation_and_checkpoint(root, fault):
    deps, op = seed(root)
    process(root, fault, kill=True)
    deps = expire(root)
    process(root)
    assert deps.repository.read("operations", op.operation_id)["status"] == "awaiting_human"
    saved = commit_editor(
        deps.repository,
        SESSION,
        UNIT,
        command(deps, text="Saved working text before the final unsaved edit"),
    )
    process(root, "human_review", kill=True)
    assert (
        dependencies(root).repository.read("revisions", saved["working_revision"]["revision_id"])[
            "document"
        ]
        == saved["working_revision"]["document"]
    )
    process(root, "confirmation_committed", action="confirm", kill=True)
    confirmation = json.loads((root / "confirmed.json").read_text())
    assert confirmation["confirmed_revision"]["plain_text"] == "Latest unsaved edit – Україна"
    process(root)
    with deps.repository.transaction() as tx:
        assert len(tx.scan("confirmations", session_id=SESSION)) == 1
        assert len(tx.scan("operations", session_id=SESSION)) == 2
        assert tx.get("operations", confirmation["next_operation_id"])["status"] == "succeeded"
    assert (root / "generator-calls.txt").read_text().count("synthetic-call") == 1
    with deps.checkpoints.open("p03-interrupted-v1") as saver:
        snapshot = (
            graph(deps, None, root, lambda _: None)
            .compile(checkpointer=saver)
            .get_state(thread_config(SESSION))
        )
        assert snapshot.values["accepted"] is True and not snapshot.next
        assert "document" not in snapshot.values


def test_source_shaped_pause_survives_real_termination(root):
    deps, _ = seed(root)
    (root / "source-shaped").touch()
    process(root, "human_review", kill=True)
    with deps.checkpoints.open("p03-interrupted-v1") as saver:
        snapshot = (
            graph(deps, None, root, lambda _: None)
            .compile(checkpointer=saver)
            .get_state(thread_config(SESSION))
        )
        assert snapshot.interrupts[0].value["kind"] == "source_decision"
    process(root)
    assert (root / "generator-calls.txt").read_text().count("synthetic-call") == 1


@pytest.mark.parametrize("fault", ["artifact_written", "external_uncertain"])
def test_unsaved_external_outcome_is_explicitly_uncertain(root, fault):
    deps, op = seed(root)
    process(root, fault, kill=True)
    deps = expire(root)
    assert deps.repository.read("operations", op.operation_id)["status"] == "uncertain"
    assert deps.repository.read("operation_results", op.operation_id) is None
    process(root)
    assert (root / "generator-calls.txt").read_text().count("synthetic-call") == 1
    if fault == "artifact_written":
        a = deps.artifacts.put_immutable(b"Synthetic candidate bytes", "text/plain")
        assert deps.artifacts.read_verified(a) == b"Synthetic candidate bytes"


def test_duplicate_concurrent_confirmation_and_stale_writes(root):
    deps, _ = seed(root)
    process(root)
    confirm = command(deps, confirm=True)
    with ThreadPoolExecutor(2) as pool:
        futures = [
            pool.submit(commit_editor, deps.repository, SESSION, UNIT, confirm, confirm=True)
            for _ in range(2)
        ]
        results = [f.result() for f in futures]
    assert results[0]["next_operation_id"] == results[1]["next_operation_id"]
    assert sorted(r["replayed"] for r in results) == [False, True]
    # Replay after successor has advanced the session still returns the original outcome.
    process(root)
    assert (
        commit_editor(deps.repository, SESSION, UNIT, confirm, confirm=True)["confirmation"]
        == results[0]["confirmation"]
    )
    for target, changed, is_confirm in [
        (uuid4(), confirm, True),
        (UNIT, confirm, False),
        (UNIT, confirm.model_copy(update={"expected_session_revision": 99}), True),
    ]:
        with pytest.raises(StorageConflict, match="idempotency_conflict"):
            commit_editor(deps.repository, SESSION, target, changed, confirm=is_confirm)


def test_competing_saves_do_not_overwrite(root):
    deps, _ = seed(root)
    process(root)
    a, b = command(deps, text="first"), command(deps, text="second")

    def save(cmd):
        try:
            return commit_editor(deps.repository, SESSION, UNIT, cmd)
        except Exception as error:
            return error

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(save, [a, b]))
    assert sum(isinstance(r, dict) for r in results) == 1
    assert next(r for r in results if not isinstance(r, dict)).status == 409


def test_expired_replaced_owner_cannot_publish(root):
    deps, op = seed(root)
    first = claim(deps.repository, op.operation_id, seconds=0)
    recover(deps.repository)
    second = claim(deps.repository, op.operation_id)
    with pytest.raises(StorageConflict, match="ownership_lost"):
        first.publish(lambda tx, op, session: tx.put("bad", uuid4(), {}))
    assert second.token != first.token


def test_artifact_failure_rollback_immutability_and_safe_paths(root):
    deps, _ = seed(root)
    artifact = deps.artifacts.put_immutable(b"bytes", "text/plain")
    deps.artifacts.path(artifact.artifact_id).write_bytes(b"bad")
    with pytest.raises(StorageError, match="corrupt"):
        deps.artifacts.put_immutable(b"bytes", "text/plain")
    request = uuid4()

    def fail(tx):
        tx.put("test", request, {"artifact": artifact.model_dump(mode="json")})
        return {"ok": True}

    with pytest.raises(StorageError):
        deps.repository.command("creation", request, "a" * 64, {}, fail)
    assert deps.repository.read("test", request) is None
    with deps.repository.connect() as db:
        assert db.execute("SELECT count(*) FROM commands").fetchone()[0] == 0
    with pytest.raises(ValueError):
        deps.artifacts.path("../escape")
    with pytest.raises(StorageConflict):
        with deps.repository.transaction() as tx:
            tx.put("evidence", "other", {"revision": 0}, immutable=True)
            tx.put("evidence", "other", {"revision": 1}, expected=0)


def test_schema_future_version_rejected_and_backup_restored(root):
    deps, _ = seed(root)
    backup = root / "domain-backup.sqlite"
    with deps.repository.connect() as source, sqlite3.connect(backup) as target:
        source.backup(target)
    with deps.repository.connect() as db:
        db.execute("PRAGMA user_version=999")
    with pytest.raises(StorageError, match="Incompatible"):
        SQLiteRepository(deps.repository.path, deps.artifacts, policy=STORAGE_POLICY)
    # Restore using SQLite backup, preserving all records; no delete-and-recreate.
    with sqlite3.connect(backup) as source, sqlite3.connect(deps.repository.path) as target:
        source.backup(target)
    assert dependencies(root).repository.read("sessions", SESSION)["session_id"] == str(SESSION)


def test_uncertain_retry_has_new_identity_and_recorded_lineage(root):
    from app.services.mfi_drafter.operations import retry
    from app.services.mfi_drafter.schemas import RetryOperation

    deps, original = seed(root)
    process(root, "external_uncertain", kill=True)
    deps = expire(root)
    session = deps.repository.read("sessions", SESSION)
    request = RetryOperation(
        request_id=uuid4(),
        expected_session_revision=session["revision"],
        expected_operation_attempt=1,
    )
    result = retry(deps.repository, SESSION, original.operation_id, request)
    operation = deps.repository.read("operations", result["operation_id"])
    assert operation["retry_of"] == str(original.operation_id) and operation["attempt"] == 2
    assert operation["operation_id"] != str(original.operation_id)
    assert retry(deps.repository, SESSION, original.operation_id, request)["replayed"]
    process(root)
    assert deps.repository.read("operations", result["operation_id"])["status"] == "awaiting_human"
    assert deps.repository.read("operation_results", original.operation_id) is None
    assert deps.repository.read("operation_results", result["operation_id"]) is not None
    assert (root / "generator-calls.txt").read_text().count("synthetic-call") == 2


def test_interrupted_file_publish_and_missing_bytes_never_succeed(root, monkeypatch):
    deps, _ = seed(root)

    def disk_failure(*args):
        raise OSError("injected full disk")

    with monkeypatch.context() as patch:
        patch.setattr(os, "link", disk_failure)
        with pytest.raises(StorageError, match="write failed"):
            deps.artifacts.put_immutable(b"unpublished", "text/plain")
    assert not list((root / "artifacts").rglob("*.pending"))
    artifact = deps.artifacts.put_immutable(b"now durable", "text/plain")
    deps.artifacts.path(artifact.artifact_id).unlink()
    with pytest.raises(StorageError, match="missing"):
        deps.artifacts.read_verified(artifact)


def test_creation_ledger_is_durable_without_session_id_and_failed_commit_has_no_outcome(root):
    deps, _ = seed(root)
    request = uuid4()

    def accept(tx):
        tx.put("creation-proof", request, {"revision": 0}, immutable=True)
        return {"identity": str(request)}

    outcome, replayed = deps.repository.command(
        "create-session:v1", request, "b" * 64, {"expected": None}, accept
    )
    assert not replayed
    assert dependencies(root).repository.command(
        "create-session:v1", request, "b" * 64, {}, lambda _: pytest.fail("must replay")
    ) == (outcome, True)
    with pytest.raises(StorageConflict):
        deps.repository.command("create-session:v1", request, "c" * 64, {}, accept)
    failure = uuid4()
    with deps.repository.connect() as db:
        db.execute(
            "CREATE TRIGGER reject_commands BEFORE INSERT ON commands BEGIN SELECT RAISE(ABORT,'injected failure'); END"
        )
    with pytest.raises(StorageError):
        deps.repository.command(
            "create-session:v1",
            failure,
            "d" * 64,
            {},
            lambda tx: (tx.put("failed", failure, {}), {"ok": True})[1],
        )
    assert deps.repository.read("failed", failure) is None


def test_current_dependency_is_checked_inside_confirmation_transaction(root):
    from app.services.mfi_drafter.schemas import RevisionRef
    from app.shared.persistence.records import update

    deps, _ = seed(root)
    process(root)
    upstream_id = uuid4()
    working = deps.repository.read("units", UNIT)["working_revision_id"]
    rev = deps.repository.read("revisions", working)
    dep = RevisionRef(
        unit_id=upstream_id, revision_id=working, content_sha256=rev["content_sha256"]
    )
    with deps.repository.transaction() as tx:
        unit = tx.get("units", UNIT)
        tx.put(
            "units",
            upstream_id,
            {
                **unit,
                "unit_id": str(upstream_id),
                "status": "confirmed",
                "confirmed_revision_id": working,
            },
        )
        update(tx, "units", UNIT, unit, dependencies=[dep.model_dump(mode="json")])
    cmd = command(deps, confirm=True).model_copy(update={"dependencies": (dep,)})
    with deps.repository.transaction() as tx:
        upstream = tx.get("units", upstream_id)
        update(tx, "units", upstream_id, upstream, status="needs_review")
    from app.services.mfi_drafter.contracts import ContractError

    with pytest.raises(ContractError, match="upstream"):
        commit_editor(deps.repository, SESSION, UNIT, cmd, confirm=True)
