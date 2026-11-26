"""Invalidate recorded narrative edges without rewriting historical inputs or text."""

from app.services.mfi_drafter import schemas as s
from app.shared.persistence.records import require, update


def invalidate(tx, session, changed, old_revision_id, new_revision_id):
    affected = {str(changed.unit_id)}
    reason = (
        f"{changed.title} changed from revision {old_revision_id} to {new_revision_id}. "
        "Review this section against the current confirmed text."
    )
    for identity in session.ordered_unit_ids[changed.drafting_position + 1 :]:
        unit = require(tx, "units", identity)
        if not unit["working_revision_id"]:
            continue  # No narrative has been generated from an earlier dependency.
        summary = unit["kind"] == "executive_summary"
        linked = any(d["unit_id"] in affected for d in unit["dependencies"])
        legacy = not unit.get("dependency_tracking_complete", False)
        if not (summary or linked or legacy):
            continue
        affected.add(str(identity))
        reasons = [*unit["invalidation_reasons"], reason]
        if legacy and not summary:
            reasons.append("Earlier dependency coverage is incomplete; review is required.")
        update(
            tx,
            "units",
            identity,
            unit,
            status=s.UnitStatus.NEEDS_REVIEW if unit["working_revision_id"] else unit["status"],
            invalidation_reasons=list(dict.fromkeys(reasons)),
            summary_refresh_required=summary or unit.get("summary_refresh_required", False),
        )
    return affected
