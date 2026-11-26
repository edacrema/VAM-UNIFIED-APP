"""Restore a confirmed section for editing without preparation or model work."""

from app.services.mfi_drafter.review_flow import reopen


def reopen_unit(deps, context):
    return reopen(deps, context)
