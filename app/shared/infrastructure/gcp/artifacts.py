"""Immutable GCS objects with opaque references and transaction-scoped receipts."""

import hashlib
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import NAMESPACE_URL, uuid5

from app.shared.persistence.artifact_references import references
from app.shared.persistence.ports import StorageError
from app.shared.types import ArtifactRef


@dataclass(frozen=True)
class VerifiedObject:
    reference: ArtifactRef
    generation: str
    content: bytes
    verified_at: float


class GCSArtifacts:
    """Transport is explicit. No credentials, network or SDK initialization on import.

    Individual objects are bounded to 64 MiB; there is no aggregate project cap.
    Receipts expire after 60s. Scoped transactions prepare their declared
    manifests before SQL locks, excluding unrelated sessions' bytes.
    MIME is per-reference; identical bytes with another MIME retain the same ID.
    """

    def __init__(self, transport):
        self.transport = transport
        self._known = {}
        self._uncommitted = ContextVar("gcs_uncommitted", default=None)
        self.generation_lookup = None
        self._scope = ContextVar("gcs_verified_scope", default=None)

    def _validate(self, ref):
        if ref.artifact_id != uuid5(NAMESPACE_URL, "mfi:sha256:" + ref.sha256):
            raise StorageError("Artifact identity/hash mismatch")
        if not 0 <= ref.size <= 64 * 1024 * 1024:
            raise StorageError("Artifact exceeds prototype verification bound")

    def _fetch(self, ref, generation=None):
        self._validate(ref)
        content, observed = self.transport.read(str(ref.artifact_id), generation, ref.size)
        if len(content) != ref.size or hashlib.sha256(content).hexdigest() != ref.sha256:
            raise StorageError("Referenced artifact is corrupt")
        if generation is not None and observed != generation:
            raise StorageError("Artifact generation changed")
        return VerifiedObject(ref, observed, content, time.monotonic())

    def put_immutable(self, content, mime_type):
        if self._scope.get() is not None:
            raise StorageError("Upload must precede the SQL transaction")
        digest = hashlib.sha256(content).hexdigest()
        ref = ArtifactRef(
            artifact_id=uuid5(NAMESPACE_URL, "mfi:sha256:" + digest),
            sha256=digest,
            size=len(content),
            mime_type=mime_type,
        )
        self._validate(ref)
        self.transport.create(str(ref.artifact_id), content, mime_type)
        receipt = self._fetch(ref, self._generation(ref))
        self._known[str(ref.artifact_id)] = (ref, receipt.generation)
        pending = dict(self._uncommitted.get() or {})
        pending[str(ref.artifact_id)] = (ref, receipt.generation)
        self._uncommitted.set(pending)
        return ref

    def read_verified(self, artifact):
        self._validate(artifact)
        scope = self._scope.get()
        if scope is not None:
            found = scope["receipts"].get(str(artifact.artifact_id))
            if not isinstance(found, VerifiedObject):
                raise StorageError("Artifact has no valid pre-transaction receipt")
            self._check(found, artifact)
            scope["used"][str(artifact.artifact_id)] = (artifact, found)
            return found.content
        found = self._fetch(artifact, self._generation(artifact))
        self._known[str(artifact.artifact_id)] = (artifact, found.generation)
        return found.content

    def _generation(self, ref):
        known = self._known.get(str(ref.artifact_id))
        saved = self.generation_lookup(str(ref.artifact_id)) if self.generation_lookup else None
        if known and saved and known[1] != saved:
            raise StorageError("Artifact generation changed")
        return saved or (known[1] if known else None)

    def _check(self, receipt, ref):
        if any(
            getattr(ref, key) != getattr(receipt.reference, key)
            for key in ("artifact_id", "sha256", "size")
        ):
            raise StorageError("Artifact receipt mismatch")
        if time.monotonic() - receipt.verified_at > 60:
            raise StorageError("Artifact verification receipt expired")

    def verify_references(self, value):
        for ref in references(value):
            self.read_verified(ref)

    @contextmanager
    def prepare_transaction(self, catalog, *, selected=None):
        if self._scope.get() is not None:
            raise StorageError("Nested artifact transaction is not supported")
        expected = (
            dict(self._known)
            if selected is None
            else {
                str(ref.artifact_id): (ref, self._known.get(str(ref.artifact_id), (None, None))[1])
                for ref in selected
            }
        )
        for row in catalog:
            ref = ArtifactRef.model_validate(row["reference"])
            key = str(ref.artifact_id)
            if key in expected and expected[key][1] not in (None, row["generation"]):
                raise StorageError("Artifact generation changed")
            if key in expected and any(
                getattr(ref, field) != getattr(expected[key][0], field)
                for field in ("artifact_id", "sha256", "size")
            ):
                raise StorageError("Artifact reference changed")
            expected[key] = (ref, row["generation"])
        receipts = {}
        for key, (ref, generation) in expected.items():
            if generation is None:
                # Existing SQL references must retain their pinned generation.
                # Only an upload verified by this store may introduce a new one.
                receipts[key] = None
                continue
            try:
                receipts[key] = self._fetch(ref, generation)
            except StorageError:
                # An unrelated damaged artifact must not prevent recovery/reads.
                # Referencing it within this transaction still fails closed.
                receipts[key] = None
        self._known.update(expected)
        token = self._scope.set({"receipts": receipts, "used": {}})
        try:
            yield
        finally:
            self._scope.reset(token)

    def commit_receipts(self):
        scope = self._scope.get()
        if scope is None:
            raise StorageError("No artifact verification scope")
        values = []
        for ref, receipt in scope["used"].values():
            self._check(receipt, ref)
            values.append((ref, receipt.generation))
        return values

    def new_references(self):
        return [ref for ref, _ in (self._uncommitted.get() or {}).values()]

    def registered(self, catalog):
        # Called only for generations already committed in PostgreSQL.
        # An independent request cannot consume this request's upload hints.
        pending_refs = dict(self._uncommitted.get() or {})
        for row in catalog:
            key = str(row["reference"]["artifact_id"])
            pending = pending_refs.get(key)
            if pending and pending[1] == row["generation"]:
                pending_refs.pop(key, None)
        self._uncommitted.set(pending_refs)

    def close(self):
        self.transport.close()
