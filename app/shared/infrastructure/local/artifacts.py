"""Immutable content-addressed files, verified before and after atomic publication."""

import hashlib
import os
import re
import tempfile
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

from app.shared.persistence.ports import StorageError
from app.shared.types import ArtifactRef

_ID_PREFIX_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")


class LocalArtifacts:
    def __init__(self, root: Path, *, id_prefix: str = "mfi"):
        if not _ID_PREFIX_RE.fullmatch(id_prefix):
            raise ValueError(f"Invalid artifact id_prefix: {id_prefix!r}")
        self.id_prefix = id_prefix
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _expected_id(self, digest: str) -> UUID:
        return uuid5(NAMESPACE_URL, f"{self.id_prefix}:sha256:" + digest)

    def path(self, identity: UUID) -> Path:
        identity = UUID(str(identity))
        path = (self.root / identity.hex[:2] / (identity.hex + ".blob")).resolve()
        if not path.is_relative_to(self.root):
            raise StorageError("Invalid artifact path")
        return path

    def put_immutable(self, content: bytes, mime_type: str) -> ArtifactRef:
        digest = hashlib.sha256(content).hexdigest()
        ref = ArtifactRef(
            artifact_id=self._expected_id(digest),
            sha256=digest,
            size=len(content),
            mime_type=mime_type,
        )
        target = self.path(ref.artifact_id)
        temporary = None
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                with tempfile.NamedTemporaryFile(
                    dir=target.parent, suffix=".pending", delete=False
                ) as out:
                    temporary = Path(out.name)
                    out.write(content)
                    out.flush()
                    os.fsync(out.fileno())
                if hashlib.sha256(temporary.read_bytes()).hexdigest() != digest:
                    raise StorageError("Artifact write verification failed")
                try:
                    # Hard-link is atomic and cannot replace a published file, including on Windows.
                    os.link(temporary, target)
                except FileExistsError:
                    pass  # Concurrent same-content write; verify the winner below.
            self.read_verified(ref)
            return ref
        except OSError as error:
            raise StorageError("Artifact write failed; no reference was published") from error
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def read_verified(self, artifact: ArtifactRef) -> bytes:
        if artifact.artifact_id != self._expected_id(artifact.sha256):
            raise StorageError("Artifact identity/hash mismatch")
        try:
            with self.path(artifact.artifact_id).open("rb") as source:
                content = source.read(artifact.size + 1)
        except OSError as error:
            raise StorageError("Referenced artifact is missing or unreadable") from error
        if len(content) != artifact.size or hashlib.sha256(content).hexdigest() != artifact.sha256:
            raise StorageError("Referenced artifact is corrupt")
        return content

    def verify_references(self, value: object) -> None:
        if isinstance(value, dict):
            if {"artifact_id", "sha256", "size", "mime_type"} <= value.keys():
                self.read_verified(ArtifactRef.model_validate(value))
            else:
                for item in value.values():
                    self.verify_references(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                self.verify_references(item)
