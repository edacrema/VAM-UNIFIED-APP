"""Upgrade a genuine phase-5 database copy; quiescent backup includes dispatch authority."""

import json
import multiprocessing as mp
import os
import shutil
import subprocess
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from cloud_support import persistence
from execution_support import ControlledQueue, execution, force_due, keys, seed
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from test_backup import snapshot

from app.shared.infrastructure.postgres.outbox import PostgresOutbox
from app.shared.persistence.ports import StorageError

ROOT = Path(__file__).resolve().parents[2]


@contextmanager
def restored_database(config, schemas, root, objects):
    binary = Path(os.environ["MFI_TEST_PG_BIN"])
    env = dict(os.environ)
    for key, value in conninfo_to_dict(config.dsn).items():
        env["PG" + {"dbname": "DATABASE"}.get(key, key.upper())] = value
    dump = root / "database.dump"
    subprocess.run(
        [
            str(binary / "pg_dump"),
            "-Fc",
            "-f",
            str(dump),
            *[part for schema in schemas for part in ("--schema", schema)],
        ],
        env=env,
        check=True,
        capture_output=True,
    )
    name = "mfi_restore_" + uuid4().hex[:16]
    with psycopg.connect(config.dsn, autocommit=True) as db:
        db.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        env["PGDATABASE"] = name
        subprocess.run(
            [str(binary / "pg_restore"), "--no-owner", "--no-privileges", "-d", name, str(dump)],
            env=env,
            check=True,
            capture_output=True,
        )
        copied = root / "restored"
        copied.mkdir()
        shutil.copyfile(objects, copied / "objects.sqlite")
        keys(copied)
        yield make_conninfo(config.dsn, dbname=name), copied
    finally:
        with psycopg.connect(config.dsn, autocommit=True) as db:
            db.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def migrate_child(dsn, root, schema, barrier, pipe):
    os.environ["MFI_TEST_POSTGRES_DSN"] = dsn
    barrier.wait(20)
    value = execution(root, schema, migrate=True)
    value.close()
    pipe.send({"pid": os.getpid(), "status": "migrated"})


def test_upgrade_genuine_phase5_copy_concurrent_start_preserves_history(tmp_path, monkeypatch):
    baseline = Path(os.environ.get("MFI_PHASE5_BASELINE", ROOT / "qa/session-06/baseline-pg-01"))
    manifest = json.loads((baseline / "manifest.json").read_text())
    assert manifest["source_commit"] == "b365eb968b527580b46cedb1e29929cce7a22710"
    source = persistence(baseline, manifest["schema"])
    schemas = [manifest["schema"], *source.checkpoints.mapping.values()]
    try:
        with source.repository.database.connection() as db:
            before = snapshot(db, schemas)
        assert before == manifest["tables"]
        with restored_database(
            source.repository.database.config, schemas, tmp_path, baseline / "objects.sqlite"
        ) as (dsn, copied):
            ctx = mp.get_context("spawn")
            barrier = ctx.Barrier(2)
            children = []
            for _ in range(2):
                parent, child = ctx.Pipe()
                process = ctx.Process(
                    target=migrate_child,
                    args=(dsn, str(copied), manifest["schema"], barrier, child),
                )
                process.start()
                children.append((process, parent))
            receipts = []
            try:
                for process, pipe in children:
                    assert pipe.poll(60)
                    receipts.append(pipe.recv())
                    process.join(15)
                    assert process.exitcode == 0
            finally:
                for process, _ in children:
                    if process.is_alive():
                        process.kill()
                        process.join()
            monkeypatch.setenv("MFI_TEST_POSTGRES_DSN", dsn)
            migrated = execution(copied, manifest["schema"])
            try:
                with migrated.outbox.db.connection() as db:
                    after = snapshot(db, schemas)
                    for table, digest in before.items():
                        if table.endswith(".repository_metadata"):
                            assert (
                                db.execute("SELECT version FROM repository_metadata").fetchone()[
                                    "version"
                                ]
                                == 2
                            )
                        else:
                            assert after[table] == digest
                    assert (
                        db.execute("SELECT count(*) AS n FROM dispatch_outbox").fetchone()["n"] == 2
                    )
                migrated.reconciler.run_batch()
                for status, ids in manifest["ids"].items():
                    op = migrated.runtime.repository.read("operations", ids["operation_id"])
                    assert op["status"] == ("pending" if status == "running" else status)
                    assert bool(migrated.outbox.read(ids["operation_id"])) == (
                        status in {"pending", "running"}
                    )
                (tmp_path / "migration-receipt.json").write_text(
                    json.dumps(
                        {
                            "source_commit": manifest["source_commit"],
                            "before": before,
                            "after_migration": after,
                            "concurrent": receipts,
                            "historical_records_unchanged": True,
                        },
                        indent=2,
                    )
                )
            finally:
                migrated.close()
    finally:
        source.close()


def test_backup_restore_reconstructs_queue_and_ignores_old_terminal_messages(
    executed, tmp_path, monkeypatch
):
    from app.shared.infrastructure.dispatch import DispatchMessage

    sid, oid = seed(executed)
    terminal_sid, terminal = seed(executed, status="awaiting_human")
    executed.reconciler.run_batch()
    old_generation = str(executed.outbox.read(terminal)["generation"])
    config = executed.outbox.db.config
    schemas = [config.schema, *executed.persistence.checkpoints.mapping.values()]
    with executed.outbox.db.connection() as db:
        before = snapshot(db, schemas)
    backup_root = tmp_path / "backup"
    backup_root.mkdir()
    with restored_database(config, schemas, backup_root, tmp_path / "objects.sqlite") as (
        dsn,
        copied,
    ):
        monkeypatch.setenv("MFI_TEST_POSTGRES_DSN", dsn)
        restored = execution(copied, config.schema)
        try:
            with restored.outbox.db.connection() as db:
                assert snapshot(db, schemas) == before
            assert not ControlledQueue(copied).tasks()  # DB restore does not restore remote queue
            force_due(restored, oid)
            assert restored.reconciler.run_batch()["sent"] == 1
            called = []
            restored.delivery.handlers = {
                "draft": lambda ctx: called.append(ctx.operation_id) or "succeeded"
            }
            assert (
                restored.delivery.deliver(
                    DispatchMessage(
                        session_id=terminal_sid, operation_id=terminal, generation=old_generation
                    )
                )[0]
                == 204
            )
            assert called == []
            # Old generation after DB restore remains targeted and fenced.
            assert (
                restored.delivery.deliver(
                    DispatchMessage(
                        session_id=sid,
                        operation_id=oid,
                        generation=str(executed.outbox.read(oid)["generation"]),
                    )
                )[0]
                == 204
            )
            assert called == [oid]
            (tmp_path / "restore-receipt.json").write_text(
                json.dumps(
                    {
                        "quiescent": True,
                        "tables": before,
                        "queue_restored": False,
                        "reconstructed": 1,
                        "terminal_model_calls": 0,
                    },
                    indent=2,
                )
            )
        finally:
            restored.close()


def test_unknown_version_and_missing_migration_fail(executed, tmp_path):
    old = persistence(tmp_path / "v1", "mfi_old_" + uuid4().hex[:12], migrate=True)
    try:
        with pytest.raises(StorageError, match="explicit dispatch migration"):
            PostgresOutbox(old.repository)
        with old.repository.database.connection() as db:
            db.execute("UPDATE repository_metadata SET version=99")
        with pytest.raises(StorageError):
            PostgresOutbox(old.repository, migrate=True)
    finally:
        old.close()


def test_runtime_role_has_dispatch_without_ddl(executed, tmp_path, monkeypatch):
    config = executed.outbox.db.config
    role = "mfi_er_" + uuid4().hex[:12]
    schemas = [config.schema, *executed.persistence.checkpoints.mapping.values()]
    with executed.outbox.db.connection() as db:
        db.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
        for schema in schemas:
            db.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                    sql.Identifier(schema), sql.Identifier(role)
                )
            )
            db.execute(
                sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
                    sql.Identifier(schema), sql.Identifier(role)
                )
            )
            mutable = (
                ["records", "dispatch_outbox", "dispatch_cursor"]
                if schema == config.schema
                else ["checkpoints", "checkpoint_blobs", "checkpoint_writes"]
            )
            for table in mutable:
                db.execute(
                    sql.SQL("GRANT INSERT,UPDATE ON {}.{} TO {}").format(
                        sql.Identifier(schema), sql.Identifier(table), sql.Identifier(role)
                    )
                )
            if schema == config.schema:
                for table in ("commands", "artifact_generations"):
                    db.execute(
                        sql.SQL("GRANT INSERT ON {}.{} TO {}").format(
                            sql.Identifier(schema), sql.Identifier(table), sql.Identifier(role)
                        )
                    )
    limited = None
    try:
        monkeypatch.setenv("MFI_TEST_POSTGRES_DSN", make_conninfo(config.dsn, user=role))
        limited = execution(tmp_path, config.schema)
        _, oid = seed(limited)
        assert limited.outbox.read(oid)
        assert limited.reconciler.run_batch()["sent"] == 1
        with pytest.raises(StorageError):
            with limited.outbox.db.connection() as db:
                db.execute("CREATE TABLE forbidden(id integer)")
        with pytest.raises(StorageError):
            with limited.outbox.db.connection() as db:
                db.execute("UPDATE repository_metadata SET version=99")
    finally:
        if limited:
            limited.close()
        with executed.outbox.db.connection() as db:
            for schema in schemas:
                db.execute(
                    sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}").format(
                        sql.Identifier(schema), sql.Identifier(role)
                    )
                )
                db.execute(
                    sql.SQL("REVOKE ALL ON SCHEMA {} FROM {}").format(
                        sql.Identifier(schema), sql.Identifier(role)
                    )
                )
            db.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))
