"""Unit-aware rates, complete analytical delta and frozen preparation compatibility."""

from copy import deepcopy

import pytest
from fixtures.analysis_versions import assert_only_adverse_rate_changes
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes, build_loaded
from test_preparation import setup, start

from app.services.mfi_drafter.analysis import (
    ANALYSIS_VERSION,
    LEGACY_ANALYSIS_VERSION,
    _unfavorable_rate,
    build_assessment_profile,
)
from app.services.mfi_drafter.coverage import annex_blocks
from app.services.mfi_drafter.nodes.prepare_analysis import prepare_analysis
from app.services.mfi_drafter.operation_runtime import claim
from app.services.mfi_drafter.preparation_service import read_json
from app.services.mfi_drafter.render_worker import figure_jobs
from app.shared.persistence.records import update


@pytest.mark.parametrize(
    "unit,orientation,value,expected",
    [
        ("score", "higher_is_better", 4.36, None),
        ("score", "higher_is_better", 0.6, None),
        ("score", "higher_is_worse", 0.6, None),
        ("proportion", "higher_is_better", 0.0, 1.0),
        ("proportion", "higher_is_better", 1.0, 0.0),
        ("proportion", "higher_is_better", 0.75, 0.25),
        ("proportion", "higher_is_worse", 0.75, 0.75),
        ("proportion", "descriptive", 0.75, None),
        ("proportion", "higher_is_better", None, None),
        ("proportion", "higher_is_better", -0.1, None),
        ("proportion", "higher_is_worse", 1.1, None),
        ("proportion", "higher_is_better", float("nan"), None),
        ("proportion", "higher_is_better", float("inf"), None),
        ("", "higher_is_better", 0.75, None),
    ],
)
def test_rate_requires_valid_proportion_unit(unit, orientation, value, expected):
    assert (
        _unfavorable_rate(value, orientation, unit=unit, analysis_version=ANALYSIS_VERSION)
        == expected
    )


def test_complete_profile_delta_preserves_scores_ranks_drivers_and_charts():
    loaded = build_loaded(SyntheticSpec(market_count=4))
    before = deepcopy(loaded)
    args = loaded["markets_data"], loaded["metric_summaries"], loaded
    legacy = build_assessment_profile(*args, analysis_version=LEGACY_ANALYSIS_VERSION).model_dump(
        mode="json"
    )
    current = build_assessment_profile(*args).model_dump(mode="json")
    assert assert_only_adverse_rate_changes(legacy, current) > 0
    assert loaded == before
    assert figure_jobs(
        {**loaded, "assessment_profile": legacy, "run_id": "same-comparison-run"}
    ) == figure_jobs({**loaded, "assessment_profile": current, "run_id": "same-comparison-run"})
    old_annex = annex_blocks({**loaded, "assessment_profile": legacy})
    new_annex = annex_blocks({**loaded, "assessment_profile": current})
    old_table = next(b for b in old_annex if b.text.startswith("Assortment: Official"))
    new_table = next(b for b in new_annex if b.text.startswith("Assortment: Official"))
    assert old_table.meta["rows"][0]["values"]["adverse"] == "-336.0%"
    assert new_table.meta["rows"][0]["values"]["adverse"] == "Not applicable (score)"
    for old, new in zip(old_annex, new_annex, strict=True):
        if old != new:
            expected = old.model_copy(deep=True)
            for row in expected.meta["rows"]:
                row["values"]["adverse"] = "Not applicable (score)"
            assert new == expected


@pytest.mark.parametrize("version", [None, LEGACY_ANALYSIS_VERSION, ANALYSIS_VERSION])
def test_persisted_version_controls_pending_preparation_and_reuses_saved_result(
    tmp_path, monkeypatch, version
):
    client, deps = setup(tmp_path)
    accepted, _, _ = start(client, build_csv_bytes(SyntheticSpec(market_count=2)))
    sid = accepted["session_id"]
    session = deps.repository.read("sessions", sid)
    prep = deps.repository.read("preparation", sid)
    assert session["analytical_version"] == ANALYSIS_VERSION
    assert prep["configuration"]["analysis_version"] == ANALYSIS_VERSION
    with deps.repository.transaction() as tx:
        configuration = {**prep["configuration"]}
        if version is None:
            del configuration["analysis_version"]
        else:
            configuration["analysis_version"] = version
        update(tx, "preparation", sid, prep, configuration=configuration)
        if version != ANALYSIS_VERSION:
            update(tx, "sessions", sid, session, analytical_version="2.1")
            op = tx.get("operations", accepted["operation_id"])
            update(tx, "operations", op["operation_id"], op, expected_session_revision=1)
    context = claim(deps.repository, accepted["operation_id"])
    prepare_analysis(deps, context)
    saved = deps.repository.read("preparation", sid)
    profile = read_json(deps.artifacts, saved["profile"])
    assert profile["analysis_version"] == (version or LEGACY_ANALYSIS_VERSION)
    breadth = profile["dimensions"][0]["subsections"][0]
    assert (breadth["unfavorable_rate"] is None) == (version == ANALYSIS_VERSION)

    def forbidden(*args, **kwargs):
        raise AssertionError("Saved analysis must never be recomputed on resume")

    monkeypatch.setattr(
        "app.services.mfi_drafter.nodes.prepare_analysis.build_assessment_profile", forbidden
    )
    prepare_analysis(deps, context)
    assert deps.repository.read("preparation", sid) == saved
    assert read_json(deps.artifacts, saved["profile"]) == profile


def test_unknown_analysis_version_cannot_publish_new_evidence(tmp_path):
    client, deps = setup(tmp_path)
    accepted, _, _ = start(client, build_csv_bytes(SyntheticSpec(market_count=2)))
    sid = accepted["session_id"]
    with deps.repository.transaction() as tx:
        prep = tx.get("preparation", sid)
        update(
            tx,
            "preparation",
            sid,
            prep,
            configuration={**prep["configuration"], "analysis_version": "unknown"},
        )
    before = deps.repository.read("preparation", sid)
    context = claim(deps.repository, accepted["operation_id"])
    with pytest.raises(ValueError, match="Unsupported analysis version"):
        prepare_analysis(deps, context)
    assert deps.repository.read("preparation", sid) == before
