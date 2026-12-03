"""Controlled GCS transport tests. No claim about a live bucket or IAM."""

import concurrent.futures
import hashlib
from uuid import NAMESPACE_URL, uuid5

import httpx
import pytest
from cloud_support import ControlledObjectTransport

from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
from app.shared.infrastructure.gcp.gcs_transport import GCSJsonTransport
from app.shared.persistence.ports import StorageError
from app.shared.types import ArtifactRef


def test_concurrent_objects_mime_generation_and_private_receipts(tmp_path):
    transport = ControlledObjectTransport(tmp_path / "objects")

    def upload(index):
        return GCSArtifacts(ControlledObjectTransport(tmp_path / "objects")).put_immutable(
            b"same", "text/plain" if index % 2 else "application/octet-stream"
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        refs = list(pool.map(upload, range(8)))
    assert len({r.artifact_id for r in refs}) == 1
    artifacts = GCSArtifacts(transport)
    assert artifacts.read_verified(refs[0]) == b"same"
    with artifacts.prepare_transaction([]):
        transport.read = lambda *_: pytest.fail("Remote IO under SQL scope")
        for ref in refs:
            assert artifacts.read_verified(ref) == b"same"
        assert len(artifacts.commit_receipts()) == 1
        fake = refs[0].model_copy(update={"size": 7})
        with pytest.raises(StorageError):
            artifacts.read_verified(fake)
        with pytest.raises(StorageError, match="Upload"):
            artifacts.put_immutable(b"new", "text/plain")


@pytest.mark.parametrize("fault", ["missing", "corrupt", "same-generation-replaced"])
def test_existing_object_is_not_silently_repaired(tmp_path, fault):
    transport = ControlledObjectTransport(tmp_path / "objects")
    artifacts = GCSArtifacts(transport)
    ref = artifacts.put_immutable(b"same", "text/plain")
    transport.damage(
        ref, None if fault == "missing" else b"other" if fault == "corrupt" else b"same"
    )
    with pytest.raises(StorageError):
        artifacts.read_verified(ref)
    if fault != "missing":
        with pytest.raises(StorageError):
            artifacts.put_immutable(b"same", "text/plain")


def test_json_api_conditional_create_and_pinned_read():
    seen = []

    def handle(request):
        seen.append(request)
        if request.method == "POST":
            assert request.url.params["ifGenerationMatch"] == "0"
            assert request.headers["Content-Type"] == "text/plain"
            return httpx.Response(412)
        if request.url.params.get("alt") == "media":
            assert request.url.params["ifGenerationMatch"] == "17"
            return httpx.Response(200, content=b"data")
        return httpx.Response(200, json={"generation": "17", "size": "4"})

    transport = GCSJsonTransport(
        "synthetic-bucket",
        "phase5/run",
        lambda: "synthetic",
        client=httpx.Client(transport=httpx.MockTransport(handle)),
    )
    artifacts = GCSArtifacts(transport)
    ref = artifacts.put_immutable(b"data", "text/plain")
    assert artifacts.read_verified(ref) == b"data"
    assert len(seen) == 5
    assert set(ref.model_dump()) == {"schema_version", "artifact_id", "sha256", "size", "mime_type"}
    artifacts.close()


def test_transaction_manifest_can_exceed_old_project_byte_and_count_caps():
    class Objects:
        def __init__(self):
            self.values, self.reads = {}, []

        def read(self, identity, generation, size):
            assert generation == "1"
            self.reads.append(identity)
            return self.values[identity], "1"

    transport = Objects()
    catalog = []
    # Actual verified bytes exceed 64 MiB, while each object remains within
    # its individual limit. Small objects also exceed the old 2048-row cap.
    for index in range(2050):
        content = bytes([index]) * (23 * 1024 * 1024) if index < 3 else str(index).encode()
        digest = hashlib.sha256(content).hexdigest()
        ref = ArtifactRef(
            artifact_id=uuid5(NAMESPACE_URL, "mfi:sha256:" + digest),
            sha256=digest,
            size=len(content),
            mime_type="application/octet-stream",
        )
        transport.values[str(ref.artifact_id)] = content
        catalog.append({"reference": ref.model_dump(mode="json"), "generation": "1"})
    artifacts = GCSArtifacts(transport)
    with artifacts.prepare_transaction(catalog, selected=[]):
        for row in catalog:
            ref = ArtifactRef.model_validate(row["reference"])
            assert len(artifacts.read_verified(ref)) == ref.size
        assert len(artifacts.commit_receipts()) == 2050
    assert len(transport.reads) == 2050


def test_empty_scope_ignores_previously_touched_objects(tmp_path):
    artifacts = GCSArtifacts(ControlledObjectTransport(tmp_path / "objects"))
    ref = artifacts.put_immutable(b"unrelated", "text/plain")
    artifacts.transport.read = lambda *_: pytest.fail("Unrelated object was downloaded")
    with artifacts.prepare_transaction([], selected=[]):
        assert artifacts.commit_receipts() == []
        with pytest.raises(StorageError, match="receipt"):
            artifacts.read_verified(ref)


def test_lru_cache_parallel_prefetch_ttl_and_generation_pinning(tmp_path, monkeypatch):
    import threading
    import time as std_time

    transport = ControlledObjectTransport(tmp_path / "objects")
    reads = []
    lock = threading.Lock()
    original_read = transport.read

    def counting_read(identity, generation=None, max_bytes=None):
        with lock:
            reads.append((identity, generation))
        return original_read(identity, generation, max_bytes)

    transport.read = counting_read
    clock = [1000.0]
    monkeypatch.setattr("app.shared.infrastructure.gcp.artifacts.time.monotonic", lambda: clock[0])

    # Max 16 bytes -> holds two 6-byte objects, evicting oldest when a third arrives.
    artifacts = GCSArtifacts(transport, cache_ttl_seconds=900.0, cache_max_bytes=16)
    ref_a = artifacts.put_immutable(b"alpha!", "text/plain")
    ref_b = artifacts.put_immutable(b"bravo!", "text/plain")
    reads.clear()

    # Warm hits on read_verified and prepare_transaction issue zero transport reads.
    assert artifacts.read_verified(ref_a) == b"alpha!"
    assert artifacts.read_verified(ref_b) == b"bravo!"
    assert reads == []
    catalog = [
        {"reference": ref_a.model_dump(mode="json"), "generation": "1"},
        {"reference": ref_b.model_dump(mode="json"), "generation": "1"},
    ]
    with artifacts.prepare_transaction(catalog, selected=[ref_a, ref_b]):
        assert artifacts.read_verified(ref_a) == b"alpha!"
        assert artifacts.read_verified(ref_b) == b"bravo!"
        assert len(artifacts.commit_receipts()) == 2
    assert reads == []

    # Touch ref_a so ref_b becomes LRU, then insert 6-byte ref_c -> evicts ref_b.
    assert artifacts.read_verified(ref_a) == b"alpha!"
    ref_c = artifacts.put_immutable(b"charli", "text/plain")
    reads.clear()
    assert artifacts.read_verified(ref_a) == b"alpha!"
    assert artifacts.read_verified(ref_c) == b"charli"
    assert reads == []
    assert artifacts.read_verified(ref_b) == b"bravo!"
    assert len(reads) == 1 and reads[0][0] == str(ref_b.artifact_id)

    # Cold parallel prefetch across multiple misses populates cache once.
    cold = GCSArtifacts(transport, cache_ttl_seconds=900.0, cache_max_bytes=1024)
    reads.clear()
    full_catalog = [
        {"reference": ref_a.model_dump(mode="json"), "generation": "1"},
        {"reference": ref_b.model_dump(mode="json"), "generation": "1"},
        {"reference": ref_c.model_dump(mode="json"), "generation": "1"},
    ]
    with cold.prepare_transaction(full_catalog, selected=[ref_a, ref_b, ref_c]):
        assert cold.read_verified(ref_a) == b"alpha!"
        assert cold.read_verified(ref_b) == b"bravo!"
        assert cold.read_verified(ref_c) == b"charli"
    assert len(reads) == 3
    reads.clear()
    with cold.prepare_transaction(full_catalog, selected=[ref_a, ref_b, ref_c]):
        assert cold.read_verified(ref_a) == b"alpha!"
    assert reads == []

    # TTL expiry forces re-fetch; receipt >60s inside open transaction still fails closed.
    with cold.prepare_transaction(full_catalog, selected=[ref_a]):
        clock[0] += 61.0
        with pytest.raises(StorageError, match="expired"):
            cold.read_verified(ref_a)
    clock[0] += 901.0
    assert cold.read_verified(ref_a) == b"alpha!"
    assert len(reads) == 1

    # Pinned generation change misses old generation and fails closed.
    stale_catalog = [{"reference": ref_a.model_dump(mode="json"), "generation": "99"}]
    with (
        pytest.raises(StorageError, match="generation"),
        cold.prepare_transaction(stale_catalog, selected=[ref_a]),
    ):
        pass
    _ = std_time


def test_server_config_and_post_commit_flush_middleware():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.execution_server import ServerConfig, _PostCommitFlush

    base_env = {
        "MFI_POSTGRES_DSN": "host=127.0.0.1 dbname=synthetic",
        "MFI_POSTGRES_SCHEMA": "mfi_synthetic",
        "MFI_TASKS_PROJECT": "synthetic",
        "MFI_TASKS_REGION": "europe-west3",
        "MFI_TASKS_QUEUE": "queue",
        "MFI_WORKER_URL": "https://worker.synthetic/execute",
        "MFI_WORKER_EMAIL": "worker@synthetic.iam.gserviceaccount.com",
        "MFI_WORKER_AUDIENCE": "https://worker.synthetic",
        "MFI_WORKER_SUBJECT": "123",
        "MFI_RECONCILER_EMAIL": "reconcile@synthetic.iam.gserviceaccount.com",
        "MFI_RECONCILER_SUBJECT": "456",
        "MFI_RECONCILER_AUDIENCE": "https://reconcile.synthetic",
        "MFI_ARTIFACT_BUCKET": "synthetic-bucket",
        "MFI_ARTIFACT_PREFIX": "phase5/synthetic",
        "FRONTEND_ORIGIN": "https://frontend.synthetic",
    }
    default_cfg = ServerConfig.from_environment(base_env)
    assert not default_cfg.immediate_dispatch and default_cfg.artifact_cache_max_bytes == 0

    opt_cfg = ServerConfig.from_environment(
        {
            **base_env,
            "MFI_IMMEDIATE_DISPATCH": "true",
            "MFI_ARTIFACT_CACHE_TTL_SECONDS": "900",
            "MFI_ARTIFACT_CACHE_MAX_BYTES": "268435456",
        }
    )
    assert opt_cfg.immediate_dispatch
    assert opt_cfg.artifact_cache_ttl_seconds == 900.0
    assert opt_cfg.artifact_cache_max_bytes == 268435456

    with pytest.raises(ValueError, match="MFI_IMMEDIATE_DISPATCH"):
        ServerConfig.from_environment({**base_env, "MFI_IMMEDIATE_DISPATCH": "maybe"})

    flushes = []
    app = FastAPI()
    app.add_middleware(_PostCommitFlush, trigger=lambda: flushes.append("flushed"))

    @app.post("/mfi/sessions", status_code=202)
    def create_session():
        return {"accepted": True}

    @app.post("/mfi/validate-csv")
    def validate_csv():
        return {"valid": True}

    @app.get("/mfi/sessions")
    def list_sessions():
        return {"sessions": []}

    with TestClient(app) as client:
        assert client.get("/mfi/sessions").status_code == 200
        assert client.post("/mfi/validate-csv").status_code == 200
        assert flushes == []
        assert client.post("/mfi/sessions").status_code == 202
        assert flushes == ["flushed"]


def test_server_config_and_post_commit_flush_middleware():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.execution_server import ServerConfig, _PostCommitFlush

    base_env = {
        "MFI_POSTGRES_DSN": "host=127.0.0.1 dbname=synthetic",
        "MFI_POSTGRES_SCHEMA": "mfi_synthetic",
        "MFI_TASKS_PROJECT": "synthetic",
        "MFI_TASKS_REGION": "europe-west3",
        "MFI_TASKS_QUEUE": "queue",
        "MFI_WORKER_URL": "https://worker.synthetic/execute",
        "MFI_WORKER_EMAIL": "worker@synthetic.iam.gserviceaccount.com",
        "MFI_WORKER_AUDIENCE": "https://worker.synthetic",
        "MFI_WORKER_SUBJECT": "123",
        "MFI_RECONCILER_EMAIL": "reconcile@synthetic.iam.gserviceaccount.com",
        "MFI_RECONCILER_SUBJECT": "456",
        "MFI_RECONCILER_AUDIENCE": "https://reconcile.synthetic",
        "MFI_ARTIFACT_BUCKET": "synthetic-bucket",
        "MFI_ARTIFACT_PREFIX": "phase5/synthetic",
        "FRONTEND_ORIGIN": "https://frontend.synthetic",
    }
    default_cfg = ServerConfig.from_environment(base_env)
    assert not default_cfg.immediate_dispatch and default_cfg.artifact_cache_max_bytes == 0

    opt_cfg = ServerConfig.from_environment(
        {
            **base_env,
            "MFI_IMMEDIATE_DISPATCH": "true",
            "MFI_ARTIFACT_CACHE_TTL_SECONDS": "900",
            "MFI_ARTIFACT_CACHE_MAX_BYTES": "268435456",
        }
    )
    assert opt_cfg.immediate_dispatch
    assert opt_cfg.artifact_cache_ttl_seconds == 900.0
    assert opt_cfg.artifact_cache_max_bytes == 268435456

    with pytest.raises(ValueError, match="MFI_IMMEDIATE_DISPATCH"):
        ServerConfig.from_environment({**base_env, "MFI_IMMEDIATE_DISPATCH": "maybe"})

    flushes = []
    app = FastAPI()
    app.add_middleware(_PostCommitFlush, trigger=lambda: flushes.append("flushed"))

    @app.post("/mfi/sessions", status_code=202)
    def create_session():
        return {"accepted": True}

    @app.post("/mfi/validate-csv")
    def validate_csv():
        return {"valid": True}

    @app.get("/mfi/sessions")
    def list_sessions():
        return {"sessions": []}

    with TestClient(app) as client:
        assert client.get("/mfi/sessions").status_code == 200
        assert client.post("/mfi/validate-csv").status_code == 200
        assert flushes == []
        assert client.post("/mfi/sessions").status_code == 202
        assert flushes == ["flushed"]
