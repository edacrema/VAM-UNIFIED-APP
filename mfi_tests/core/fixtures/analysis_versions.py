"""Exact allowed delta from frozen v1 analysis to unit-aware v2 analysis."""

from copy import deepcopy

from app.services.mfi_drafter.analysis import ANALYSIS_VERSION, LEGACY_ANALYSIS_VERSION
from app.services.mfi_drafter.methodology import METRIC_DEFINITIONS_BY_ID


def assert_only_adverse_rate_changes(legacy, current):
    assert legacy["analysis_version"] == LEGACY_ANALYSIS_VERSION
    expected = deepcopy(legacy)
    expected["analysis_version"] = ANALYSIS_VERSION
    removed = {
        key
        for key, entry in legacy["metric_ledger"].items()
        if entry["statistic"] == "derived_unfavorable_rate"
        and entry["source_metric_ids"]
        and all(
            METRIC_DEFINITIONS_BY_ID[metric_id].unit != "proportion"
            for metric_id in entry["source_metric_ids"]
        )
    }
    for key in removed:
        del expected["metric_ledger"][key]

    def visit(value):
        if isinstance(value, dict):
            definition = METRIC_DEFINITIONS_BY_ID.get(value.get("metric_id"))
            if definition and definition.unit != "proportion" and "unfavorable_rate" in value:
                value["unfavorable_rate"] = None
            for reference_field in ("ledger_metric_ids", "metric_ids"):
                if reference_field in value:
                    value[reference_field] = [
                        key for key in value[reference_field] if key not in removed
                    ]
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    visit(expected)
    # This compares every other numeric value, rank, identifier, selection, coverage,
    # denominator, driver rate, ledger entry and table cell exactly, without tolerance.
    assert current == expected
    return len(removed)
