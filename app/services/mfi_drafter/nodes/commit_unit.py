"""Reconcile the one authoritative HTTP commit; never confirm independently."""

from app.shared.persistence.ports import StorageConflict


def commit_unit(deps, context, unit_id, resume):
    review = deps.repository.read("reviews", unit_id)
    unit = deps.repository.read("units", unit_id)
    if (
        review["status"] != "accepted"
        or resume.get("request_id") != review["confirmation_request_id"]
        or unit["confirmed_revision_id"] != review["confirmed_revision_id"]
    ):
        raise StorageConflict("confirmation_not_accepted")
    event = deps.repository.read("confirmations", review["confirmation_id"])
    if not event or event["request_id"] != resume["request_id"]:
        raise StorageConflict("confirmation_not_accepted")
