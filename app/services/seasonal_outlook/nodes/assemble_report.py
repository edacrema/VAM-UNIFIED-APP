"""Deterministic report assembly node producing an immutable `ReportDocument` snapshot."""

from __future__ import annotations

from app.services.seasonal_outlook.report_models import ReportDocument
from app.services.seasonal_outlook.report_service import execute_assemble_report
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext


def assemble_report_node(
    deps: SeasonalRuntime,
    context: OperationContext,
) -> ReportDocument:
    return execute_assemble_report(deps, context)
