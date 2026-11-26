"""Generate one replacement from the durably submitted document and separate comment."""

from app.services.mfi_drafter.drafting import assemble, draft


def rewrite_unit(deps, context):
    assemble(deps, context)
    draft(deps, context)
