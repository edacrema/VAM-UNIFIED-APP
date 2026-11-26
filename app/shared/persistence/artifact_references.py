"""Find opaque artifact references in durable JSON values."""

from app.shared.types import ArtifactRef


def references(value):
    if isinstance(value, dict):
        if {"artifact_id", "sha256", "size", "mime_type"} <= value.keys():
            yield ArtifactRef.model_validate(value)
        else:
            for item in value.values():
                yield from references(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from references(item)
