"""Adapter registration only. Tests below do not reach into SQLite or the filesystem.

Add PostgreSQL/GCS factories here once implemented. Each factory must own an
isolated namespace and dispose it after the fixture; never point at user data.
"""

import os
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest

from app.services.mfi_drafter.storage_policy import STORAGE_POLICY
from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.persistence.ports import ArtifactStore, Repository
from app.shared.types import ArtifactRef


@dataclass
class StorageHarness:
    repository: Repository
    artifacts: ArtifactStore
    reopen: Callable[[], "StorageHarness"]
    damage: Callable[[ArtifactRef, bytes | None], None]


def local_storage(root: Path) -> StorageHarness:
    artifacts = LocalArtifacts(root / "artifacts")
    repository = SQLiteRepository(root / "domain.sqlite", artifacts, policy=STORAGE_POLICY)

    def damage(ref, content):
        path = artifacts.path(ref.artifact_id)
        if content is None:
            path.unlink()
        else:
            path.write_bytes(content)

    return StorageHarness(repository, artifacts, lambda: local_storage(root), damage)


def postgres_storage(root: Path) -> StorageHarness:
    from cloud_support import ControlledObjectTransport, pg_config

    from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
    from app.shared.infrastructure.postgres.repository import PostgresRepository

    schema = "mfi_c_" + uuid4().hex[:16]
    repositories = []

    def open_store():
        transport = ControlledObjectTransport(root / "objects.sqlite")
        artifacts = GCSArtifacts(transport)
        repository = PostgresRepository(
            pg_config(schema), artifacts, policy=STORAGE_POLICY, migrate=True
        )
        repositories.append(repository)
        return StorageHarness(repository, artifacts, open_store, transport.damage)

    value = open_store()
    value.close = lambda: [repo.close() for repo in repositories]
    return value


FACTORIES = [local_storage]
IDS = ["sqlite-files"]
if os.environ.get("MFI_CONFORMANCE_POSTGRES") == "1":
    FACTORIES.append(postgres_storage)
    IDS.append("postgres-gcs-controlled")


@pytest.fixture(params=FACTORIES, ids=IDS)
def storage_factory(request, tmp_path):
    counter = 0
    opened = []

    def create():
        nonlocal counter
        counter += 1
        value = request.param(tmp_path / str(counter))
        opened.append(value)
        return value

    yield create
    for value in opened:
        if hasattr(value, "close"):
            value.close()


@pytest.fixture
def storage(storage_factory):
    return storage_factory()
