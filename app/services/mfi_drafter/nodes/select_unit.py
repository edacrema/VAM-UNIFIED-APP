"""One P07 workflow action; reusable behavior lives in drafting."""

from app.services.mfi_drafter.drafting import select


def select_unit(deps, context):
    return select(deps, context)
