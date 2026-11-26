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
