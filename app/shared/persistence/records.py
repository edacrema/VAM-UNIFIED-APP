"""Neutral record serialization, required reads and revision updates."""

from typing import Any

from app.shared.persistence.ports import StorageConflict


def record(value: Any) -> dict:
    return value.model_dump(mode="json")


def update(tx, collection, identity, value, **changes):
    revised = {**value, **changes, "revision": value.get("revision", 0) + 1}
    tx.put(collection, identity, revised, expected=value.get("revision", 0))
    return revised


def require(tx, collection, identity):
    value = tx.get(collection, identity)
    if value is None:
        raise StorageConflict("record_not_found")
    return value
