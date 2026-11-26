"""One P07 workflow action; reusable behavior lives in drafting."""

from app.services.mfi_drafter.drafting import assemble


def assemble_unit_prompt(deps, context):
    return assemble(deps, context)
