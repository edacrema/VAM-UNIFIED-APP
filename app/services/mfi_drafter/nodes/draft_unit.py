"""One P07 workflow action; reusable behavior lives in drafting."""

from app.services.mfi_drafter.drafting import draft


def draft_unit(deps, context):
    return draft(deps, context)
