"""Authentic phase-6 PostgreSQL copy through packaged preflight/three lifespans."""

import json
import os
from pathlib import Path

from execution_support import execution
from fastapi.testclient import TestClient
from support import assembled_host, builders, load_workflow_helpers, user_token
from test_backup import snapshot


def test_phase6_database_opens_without_ddl_or_history_changes(tmp_path, monkeypatch):
    load_workflow_helpers()
    from test_migration_restore import restored_database

    from app.mfi_migrate import database_command

    baseline = Path(os.environ["MFI_PHASE6_BASELINE"])
    manifest = json.loads((baseline / "manifest.json").read_text())
    assert manifest["source_commit"] == "e354d5d3992e891c82eaf86bbb5b0d7ada23e985"
    original = execution(baseline, manifest["schema"])
    try:
        with original.outbox.db.connection() as db:
            before = snapshot(db, manifest["schemas"])
        assert before == manifest["tables"]
        with restored_database(
            original.outbox.db.config, manifest["schemas"], tmp_path, baseline / "objects.sqlite"
        ) as (dsn, copied):
            monkeypatch.setenv("MFI_TEST_POSTGRES_DSN", dsn)
            database_command(
                {"MFI_POSTGRES_DSN": dsn, "MFI_POSTGRES_SCHEMA": manifest["schema"]},
                migrate=False,
            )
            closed = []
            for role in ("api", "worker", "reconciler"):
                with builders(copied, manifest["schema"]) as control:
                    app = (
                        assembled_host(control.environment, control.build)
                        if role == "api"
                        else control.build(role, control.environment)
                    )
                    with TestClient(app) as client:
                        if role == "api":
                            client.headers["Authorization"] = user_token(copied)
                            assert client.get("/api/v1/health").status_code == 200
                        state = control.executions[0]
                        with state.outbox.db.connection() as db:
                            assert snapshot(db, manifest["schemas"]) == before
                        for status, ids in manifest["ids"].items():
                            if not status.startswith("outbox_"):
                                assert (
                                    state.runtime.repository.read(
                                        "operations", ids["operation_id"]
                                    )["status"]
                                    == status
                                )
                            else:
                                assert state.outbox.read(ids["operation_id"])[
                                    "state"
                                ] == status.removeprefix("outbox_")
                    assert state.closed and control.providers[0].closes == 1
                    closed.append(role)
            (tmp_path / "phase6-packaged-restore.json").write_text(
                json.dumps(
                    {
                        "source_commit": manifest["source_commit"],
                        "before": before,
                        "after": before,
                        "roles_closed": closed,
                        "migrations_run": False,
                        "namespaces": manifest["schemas"][1:],
                        "queue_not_restored": True,
                    },
                    indent=2,
                )
            )
        with original.outbox.db.connection() as db:
            assert snapshot(db, manifest["schemas"]) == before
    finally:
        original.close()
