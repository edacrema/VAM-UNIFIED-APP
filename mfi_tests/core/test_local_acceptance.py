# ruff: noqa: F811
"""P12 gaps: actual late worker result, storage faults, coherent restore and retention."""

import errno
import hashlib
import json
import os
import sqlite3
import time
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from test_drafting import command, current, setup
from test_drafting_recovery import child
from test_full_review import full, reopen, visible
from test_reports import assembled, exported, reviewed, reviewed_seed  # noqa: F401
from test_sources import analytical_seed  # noqa: F401

from app.api import create_app
from app.bootstrap import bootstrap
from app.services.mfi_drafter import operation_runtime as operations
from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact
from app.services.mfi_drafter.revisions import new_revision
from app.services.mfi_drafter.schemas import ReviewUnit
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.infrastructure.config import Settings
from app.shared.persistence.records import record, update
from scripts.local_bundle import inventory, restore, snapshot, verify
from scripts.trial_metrics import measurements


@pytest.mark.parametrize(
    "fault", ["mkdir_denied", "write_full", "link_full", "read_denied", "transaction"]
)
def test_failed_confirm_preserves_exact_authority_and_explicit_retry(
    analytical_seed, monkeypatch, fault
):
    root, sid, deps, client, base, _, _ = setup(analytical_seed)
    assert deps.executor.run_once()
    session, detail = current(client, base)
    body = command(session, detail, "Unsaved confirmed wording must survive explicit retry — Ω")
    body.update(
        expected_evidence_version_id=session["evidence_version_id"],
        dependencies=detail["unit"]["dependencies"],
    )
    url = base + "/units/" + session["active_unit_id"] + "/confirm"
    with deps.repository.connect() as db:
        before = db.execute("SELECT * FROM records ORDER BY collection,id").fetchall()
        commands = db.execute("SELECT * FROM commands ORDER BY namespace,request_id").fetchall()
    original_open = Path.open
    original_mkdir = Path.mkdir
    target = deps.artifacts.path(detail["working_revision"]["document_artifact"]["artifact_id"])

    def storage_failure(*args, **kwargs):
        raise OSError(errno.ENOSPC, "controlled full storage")

    def deny_open(path, *args, **kwargs):
        if path == target:
            raise PermissionError(errno.EACCES, "controlled inaccessible required artifact")
        return original_open(path, *args, **kwargs)

    def deny_mkdir(path, *args, **kwargs):
        if path.is_relative_to(deps.artifacts.root):
            raise PermissionError(errno.EACCES, "controlled unwritable artifact store")
        return original_mkdir(path, *args, **kwargs)

    class FailedCommit(sqlite3.Connection):
        def commit(self):
            if self.total_changes:
                raise sqlite3.OperationalError("controlled disk full at transaction commit")
            return super().commit()

    with monkeypatch.context() as patch:
        if fault == "mkdir_denied":
            patch.setattr(Path, "mkdir", deny_mkdir)
        elif fault == "write_full":
            patch.setattr(
                "app.shared.infrastructure.local.artifacts.tempfile.NamedTemporaryFile",
                storage_failure,
            )
        elif fault == "link_full":
            patch.setattr(os, "link", storage_failure)
        elif fault == "read_denied":
            patch.setattr(Path, "open", deny_open)
        else:
            patch.setattr(
                deps.repository,
                "connect",
                lambda: sqlite3.connect(
                    deps.repository.path, isolation_level=None, factory=FailedCommit
                ),
            )
        response = client.post(url, json=body)
        assert response.status_code == 503, response.text
        assert response.json()["error"]["retryable"]
    with deps.repository.connect() as db:
        assert db.execute("SELECT * FROM records ORDER BY collection,id").fetchall() == before
        assert (
            db.execute("SELECT * FROM commands ORDER BY namespace,request_id").fetchall()
            == commands
        )
    assert client.get(base).json() == session
    assert current(client, base)[1]["working_revision"] == detail["working_revision"]
    retried = client.post(url, json=body)
    assert retried.status_code == 200, retried.text
    assert retried.json()["confirmed_revision"]["document"] == CanonicalDocument.model_validate(
        body["document"]
    ).model_dump(mode="json")
    assert client.post(url, json=body).json()["replayed"]
    with deps.repository.transaction() as tx:
        assert len(tx.scan("confirmations", session_id=sid)) == 1


@pytest.mark.parametrize("replacement", ["ownership", "revision"])
def test_native_late_result_is_fenced_and_restart_retains_newer_authority(
    analytical_seed, replacement
):
    root, sid, deps, client, base, _, _ = full(analytical_seed)
    session, detail, body = visible(
        client, base, "Latest accepted rewrite input", "Keep this separate comment"
    )
    result = client.post(base + "/units/" + session["active_unit_id"] + "/rewrite", json=body)
    assert result.status_code == 202, result.text
    oid = result.json()["operation_id"]
    previous_calls = len((root / "draft-model-calls.jsonl").read_text().splitlines())
    process = child(root, "unreturned_call")
    marker = process.boundary_path
    try:
        until = time.monotonic() + 45
        while not marker.with_suffix(".json").exists():
            assert process.poll() is None and time.monotonic() < until, str(root)
            time.sleep(0.05)
        assert json.loads(marker.with_suffix(".json").read_text())["pid"] == process.pid
        with deps.repository.transaction() as tx:
            op = tx.get("operations", oid)
            unit = tx.get("units", op["unit_id"])
            if replacement == "ownership":
                update(tx, "operations", oid, op, ownership_token=str(uuid4()))
            else:
                newer_document = CanonicalDocument.model_validate(
                    command(session, detail, "Newer authoritative wording from replacement owner")[
                        "document"
                    ]
                )
                newer_ref = json_artifact(deps.artifacts, record(newer_document))
                newer = new_revision(ReviewUnit.model_validate(unit), newer_document).model_copy(
                    update={"document_artifact": newer_ref}
                )
                publish_artifact(tx, sid, newer_ref)
                tx.put("revisions", newer.revision_id, record(newer), immutable=True)
                update(
                    tx,
                    "units",
                    op["unit_id"],
                    unit,
                    working_comment="Newer authoritative comment",
                    working_revision_id=str(newer.revision_id),
                )
            expected_unit = tx.get("units", op["unit_id"])
            expected_revisions = tx.scan("revisions")
        marker.with_suffix(".release").touch()
        assert process.wait(30) == 0
        with deps.repository.transaction() as tx:
            assert tx.get("units", op["unit_id"]) == expected_unit
            assert tx.scan("revisions") == expected_revisions
            assert tx.get("operation_results", oid) is None
            assert not tx.scan("confirmations", session_id=sid)
            current_op = tx.get("operations", oid)
            update(
                tx,
                "operations",
                oid,
                current_op,
                deadline=(operations.now() - timedelta(seconds=1)).isoformat(),
            )
        restarted = child(root)
        assert restarted.wait(30) == 0
        assert deps.repository.read("operations", oid)["status"] == "uncertain"
        assert deps.repository.read("units", op["unit_id"]) == expected_unit
        assert (
            len((root / "draft-model-calls.jsonl").read_text().splitlines()) == previous_calls + 1
        )
        (root / "late-result-receipt.json").write_text(
            json.dumps(
                {
                    "worker_pid": process.pid,
                    "worker_exit": process.returncode,
                    "restart_pid": restarted.pid,
                    "boundary": replacement,
                    "operation_id": oid,
                    "result": "fenced_uncertain_no_repeat",
                }
            ),
            encoding="utf-8",
        )
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(10)


def test_coherent_bundle_restore_retention_and_completed_graph_resume(reviewed, monkeypatch):
    root, sid, deps, client, base = reviewed
    snapshot_id, preview = assembled(reviewed)
    content, export = exported(reviewed, snapshot_id)
    preview = client.get(base + "/reports/" + snapshot_id).json()
    before = inventory(root / "artifacts")
    with deps.repository.connect() as db:
        rows = db.execute("SELECT * FROM records ORDER BY collection,id").fetchall()
        commands = db.execute("SELECT * FROM commands ORDER BY namespace,request_id").fetchall()
    measured = measurements(root, sid)
    assert measured["assessment"]["input_bytes"] > 0
    assert measured["assessment"]["units_by_kind"] == {
        "dimension": 9,
        "market": 2,
        "country_context": 1,
        "executive_summary": 1,
    }
    assert measured["exports"][0]["sha256"] == export["artifact"]["sha256"]
    assert measured["human_review_seconds"] is None
    assert measured["edits"]["working_revision_count"] > 0
    # No pending operations and all synchronous fixture services are idle/stopped here.
    bundle = root.parent / ("bundle-" + uuid4().hex)
    restored = root.parent / ("restored-" + uuid4().hex)
    manifest = snapshot(root, bundle, services_stopped=True)
    assert "domain.sqlite" in manifest["databases"]
    assert len([p for p in manifest["databases"] if p.startswith("checkpoints/")]) >= 3
    assert all(
        name in manifest["code"]
        for name in (
            "uv.lock",
            "frontend/package-lock.json",
            "app/shared/infrastructure/gcp/requirements.lock",
        )
    )
    assert verify(bundle) == manifest
    restore(bundle, restored)
    data = restored / "data"
    assert inventory(data / "artifacts") == before
    monkeypatch.setattr(
        operations, "now", lambda: operations.datetime(2099, 1, 1, tzinfo=operations.UTC)
    )
    app = bootstrap(Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(data)}))
    assert app.dependencies.model is None
    restored_client = TestClient(create_app(app.settings, app.dependencies))
    assert restored_client.get(base + "/reports/" + snapshot_id).json() == preview
    downloaded = restored_client.get(base + "/exports/" + export["export_id"] + "/download")
    assert downloaded.content == content
    assert hashlib.sha256(downloaded.content).hexdigest() == export["artifact"]["sha256"]
    with app.dependencies.repository.connect() as db:
        assert db.execute("SELECT * FROM records ORDER BY collection,id").fetchall() == rows
        assert (
            db.execute("SELECT * FROM commands ORDER BY namespace,request_id").fetchall()
            == commands
        )
        assert not any(
            "ttl" in row[0].lower()
            for row in db.execute("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL")
        )
    monkeypatch.undo()
    # Matching code/locks plus all retained checkpoints can actually resume a completed graph.
    target = restored_client.get(base).json()["ordered_unit_ids"][-2]
    reopen(restored_client, base, target)
    restarted = child(data)
    assert restarted.wait(60) == 0
    assert restored_client.get(base).json()["status"] == "awaiting_review"
    assert not (data / "draft-model-calls.jsonl").exists()
    after_artifacts = inventory(data / "artifacts")
    assert all(after_artifacts.get(name) == value for name, value in before.items())
    (root / "bundle-receipt.json").write_text(
        json.dumps(
            {
                "bundle": str(bundle),
                "restored": str(restored),
                "databases": manifest["databases"],
                "artifact_count": len(before),
                "session_id": sid,
                "export_sha256": export["artifact"]["sha256"],
                "retention_clock": "2099-01-01",
                "resume_pid": restarted.pid,
                "status": "passed",
            },
            indent=2,
        ),
        encoding="utf-8",
    )


def test_bundle_rejects_missing_quiescence_and_overwrite(tmp_path):
    with pytest.raises(ValueError, match="Stop every"):
        snapshot(tmp_path, tmp_path / "backup", services_stopped=False)
