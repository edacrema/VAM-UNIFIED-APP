"""Coordinated quiescent dump: domain, ledger, all savers and object generation manifest."""

import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path
from uuid import uuid4

from cloud_support import NAMESPACES, ControlledObjectTransport
from langgraph.checkpoint.base import empty_checkpoint
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from test_checkpoints import config, seed

from app.services.mfi_drafter.operation_runtime import claim
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.services.mfi_drafter.worker import checkpoint_owner
from app.shared.infrastructure.gcp.prototype import PrototypePersistence
from app.shared.infrastructure.postgres.database import PostgresConfig


def snapshot(conn, schemas):
    result = {}
    for schema in schemas:
        tables = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname=%s ORDER BY tablename", (schema,)
        ).fetchall()
        for table in tables:
            name = table["tablename"]
            rows = conn.execute(
                sql.SQL("SELECT row_to_json(t) AS value FROM {}.{} t").format(
                    sql.Identifier(schema), sql.Identifier(name)
                )
            ).fetchall()
            encoded = sorted(json.dumps(row["value"], sort_keys=True) for row in rows)
            result[schema + "." + name] = {
                "count": len(rows),
                "sha256": hashlib.sha256("\n".join(encoded).encode()).hexdigest(),
            }
    return result


def test_quiescent_database_and_objects_restore(stores, tmp_path):
    repo = stores.repository
    seed(repo)
    owner = checkpoint_owner(claim(repo, "op"))
    ref = stores.artifacts.put_immutable(b"coordinated synthetic snapshot", "text/plain")
    repo.command(
        "backup",
        uuid4(),
        "b" * 64,
        {"kept": True},
        lambda tx: (
            tx.put("generic", "artifact", {"ref": ref.model_dump(mode="json")})
            or {"ref": ref.model_dump(mode="json")}
        ),
    )
    for namespace in NAMESPACES:
        with stores.checkpoints.open(namespace, owner=owner) as saver:
            saved = saver.put(config(), empty_checkpoint(), {"source": "input", "step": 0}, {})
            saver.put_writes(saved, [("pending", {"value": namespace})], "synthetic-task")
    # No writers run between these barriers, dump, object copy and restore.
    schemas = [repo.database.config.schema, *stores.checkpoints.mapping.values()]
    with repo.database.connection() as conn:
        before = snapshot(conn, schemas)
    values = conninfo_to_dict(repo.database.config.dsn)
    env = dict(os.environ)
    for key, value in values.items():
        env["PG" + {"dbname": "DATABASE"}.get(key, key.upper())] = value
    pg_bin = Path(os.environ["MFI_TEST_PG_BIN"])
    dump = tmp_path / "coordinated.dump"
    subprocess.run(
        [
            str(pg_bin / "pg_dump"),
            "-Fc",
            "-f",
            str(dump),
            *[arg for schema in schemas for arg in ("--schema", schema)],
        ],
        env=env,
        check=True,
        capture_output=True,
    )
    restored_root = tmp_path / "restored"
    restored_root.mkdir()
    shutil.copyfile(tmp_path / "objects.sqlite", restored_root / "objects.sqlite")
    database = "mfi_restore_" + uuid4().hex[:16]
    with repo.database.connection() as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    restored = None
    try:
        env["PGDATABASE"] = database
        subprocess.run(
            [
                str(pg_bin / "pg_restore"),
                "--no-owner",
                "--no-privileges",
                "-d",
                database,
                str(dump),
            ],
            env=env,
            check=True,
            capture_output=True,
        )
        restored = PrototypePersistence(
            PostgresConfig(
                dsn=make_conninfo(repo.database.config.dsn, dbname=database),
                schema=repo.database.config.schema,
            ),
            ControlledObjectTransport(restored_root / "objects.sqlite"),
            storage_policy=STORAGE_POLICY,
            checkpoint_policy=CHECKPOINT_POLICY,
            namespaces=NAMESPACES,
        )
        with restored.repository.database.connection() as conn:
            after = snapshot(conn, schemas)
        assert after == before
        assert restored.artifacts.read_verified(ref) == b"coordinated synthetic snapshot"
        for namespace in NAMESPACES:
            with restored.checkpoints.open(namespace) as saver:
                assert saver.get_tuple(config()).pending_writes == [
                    ("synthetic-task", "pending", {"value": namespace})
                ]
        (tmp_path / "backup-receipt.json").write_text(
            json.dumps(
                {
                    "quiescence_required": True,
                    "schemas": schemas,
                    "tables": before,
                    "restored_database": database,
                    "objects": "controlled transport, exact quiescent copy",
                    "status": "passed",
                },
                indent=2,
            )
        )
    finally:
        if restored:
            restored.close()
        with repo.database.connection() as conn:
            conn.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(database)))
