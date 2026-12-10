"""Market Bulletin bottom-up downstream narrative invalidation."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl import schemas as s
from app.shared.persistence.records import require, update


def downstream_target_kinds(changed_kind: s.UnitKind) -> frozenset[str]:
    """Return the downstream synthesis unit kinds affected when `changed_kind` changes content.

    Bottom-up Market Bulletin topology:
      - Granular analytical units (`commodity_analysis`, `regional_highlights`, optional modules)
        are mutually independent; changing one invalidates `market_overview` (preserving edits)
        and `highlights` (`summary_refresh_required=True`).
      - Changing `market_overview` invalidates `highlights` (`summary_refresh_required=True`).
      - Changing `highlights` has no downstream dependents.
    """
    if changed_kind not in {"market_overview", "highlights"}:
        return frozenset({"market_overview", "highlights"})
    if changed_kind == "market_overview":
        return frozenset({"highlights"})
    return frozenset()


def invalidate(
    tx: Any,
    session: s.ReportSession,
    changed: s.ReviewUnit,
    old_revision_id: UUID,
    new_revision_id: UUID,
) -> set[str]:
    """Mark affected downstream synthesis units `needs_review` when confirmed content changes."""
    targets = downstream_target_kinds(changed.kind)
    affected = {str(changed.unit_id)}
    if not targets:
        return affected

    reason = (
        f"{changed.title} changed from revision {old_revision_id} to {new_revision_id}. "
        "Review this section against the current confirmed text."
    )
    for identity in session.ordered_unit_ids[changed.drafting_position + 1 :]:
        unit = require(tx, "units", identity)
        if unit.get("kind") not in targets or not unit.get("working_revision_id"):
            continue
        is_highlights = unit["kind"] == "highlights"
        affected.add(str(identity))
        reasons = [*unit.get("invalidation_reasons", ()), reason]
        update(
            tx,
            "units",
            identity,
            unit,
            status=s.UnitStatus.NEEDS_REVIEW.value,
            invalidation_reasons=list(dict.fromkeys(reasons)),
            summary_refresh_required=(
                True if is_highlights else bool(unit.get("summary_refresh_required", False))
            ),
        )
    return affected
