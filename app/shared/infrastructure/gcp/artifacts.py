"""Immutable GCS objects with opaque references and transaction-scoped receipts."""

import concurrent.futures
import hashlib
import re
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import NAMESPACE_URL, uuid5

from app.shared.persistence.artifact_references import references
from app.shared.persistence.ports import StorageError
from app.shared.types import ArtifactRef

_ID_PREFIX_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")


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

    def __init__(
        self,
        transport,
        *,
        cache_ttl_seconds: float = 0.0,
        cache_max_bytes: int = 0,
        id_prefix: str = "mfi",
    ):
        if cache_ttl_seconds < 0 or cache_max_bytes < 0:
            raise ValueError("Invalid artifact cache bounds")
        if not _ID_PREFIX_RE.fullmatch(id_prefix):
            raise ValueError(f"Invalid artifact id_prefix: {id_prefix!r}")
        self.id_prefix = id_prefix
        self.transport = transport
        self.cache_ttl_seconds = float(cache_ttl_seconds)
        self.cache_max_bytes = int(cache_max_bytes)
        self._known = {}
        self._cache_lock = threading.Lock()
        self._cache: OrderedDict[tuple[str, str, str, int], tuple[bytes, float]] = OrderedDict()
        self._cache_bytes = 0
        self._uncommitted = ContextVar("gcs_uncommitted", default=None)
        self.generation_lookup = None
        self._scope = ContextVar("gcs_verified_scope", default=None)

    @property
    def _caching_enabled(self) -> bool:
        return self.cache_ttl_seconds > 0.0 and self.cache_max_bytes > 0

    def _cache_key(self, ref: ArtifactRef, generation: str) -> tuple[str, str, str, int]:
        return (str(ref.artifact_id), str(generation), ref.sha256, ref.size)

    def _cache_get(self, ref: ArtifactRef, generation: str | None) -> bytes | None:
        if not self._caching_enabled or not generation:
            return None
        key = self._cache_key(ref, generation)
        now = time.monotonic()
        with self._cache_lock:
            entry = self._cache.get(key)
            if entry is None:
                return None
            content, stored_at = entry
            if now - stored_at > self.cache_ttl_seconds:
                self._cache.pop(key, None)
                self._cache_bytes -= len(content)
                return None
            self._cache.move_to_end(key)
            return content

    def _cache_put(self, ref: ArtifactRef, generation: str | None, content: bytes) -> None:
        if not self._caching_enabled or not generation:
            return
        size = len(content)
        if size > self.cache_max_bytes:
            return
        key = self._cache_key(ref, generation)
        now = time.monotonic()
        with self._cache_lock:
            old = self._cache.pop(key, None)
            if old is not None:
                self._cache_bytes -= len(old[0])
            while self._cache and self._cache_bytes + size > self.cache_max_bytes:
                _, (evicted_bytes, _) = self._cache.popitem(last=False)
                self._cache_bytes -= len(evicted_bytes)
            self._cache[key] = (content, now)
            self._cache_bytes += size

    def _expected_id(self, digest: str):
        return uuid5(NAMESPACE_URL, f"{self.id_prefix}:sha256:" + digest)

    def _validate(self, ref):
        if ref.artifact_id != self._expected_id(ref.sha256):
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
        self._cache_put(ref, observed, content)
        return VerifiedObject(ref, observed, content, time.monotonic())

    def put_immutable(self, content, mime_type):
        if self._scope.get() is not None:
            raise StorageError("Upload must precede the SQL transaction")
        digest = hashlib.sha256(content).hexdigest()
        ref = ArtifactRef(
            artifact_id=self._expected_id(digest),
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
        generation = self._generation(artifact)
        cached = self._cache_get(artifact, generation)
        if cached is not None:
            self._known[str(artifact.artifact_id)] = (artifact, generation)
            return cached
        found = self._fetch(artifact, generation)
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
        misses = []
        for key, (ref, generation) in expected.items():
            if generation is None:
                # Existing SQL references must retain their pinned generation.
                # Only an upload verified by this store may introduce a new one.
                receipts[key] = None
                continue
            try:
                self._validate(ref)
            except StorageError:
                receipts[key] = None
                continue
            cached = self._cache_get(ref, generation)
            if cached is not None:
                receipts[key] = VerifiedObject(ref, generation, cached, time.monotonic())
                continue
            misses.append((key, ref, generation))
        if self._caching_enabled and len(misses) > 1:
            def _load(item):
                item_key, item_ref, item_gen = item
                try:
                    return item_key, self._fetch(item_ref, item_gen)
                except StorageError:
                    return item_key, None

            with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(misses))) as pool:
                for key, value in pool.map(_load, misses):
                    receipts[key] = value
        else:
            for key, ref, generation in misses:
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
