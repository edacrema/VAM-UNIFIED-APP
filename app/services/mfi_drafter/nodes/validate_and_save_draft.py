"""One P07 workflow action; reusable behavior lives in drafting."""

from app.services.mfi_drafter.drafting import publish_draft


def validate_and_save_draft(deps, context):
    return publish_draft(deps, context)
