"""Phase 4 regression tests for MFI Drafter harness hardening (MFI-1.1, 1.3, 1.4, 2.4(c), 3.1, 6.4)."""

from __future__ import annotations

import io
import pandas as pd
import pytest

from app.services.mfi_drafter import analytical_schemas, data_loader, source_policy
from app.services.mfi_drafter.input_validation import MFIInputError
from mfi_tests.core.fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes


def test_dead_get_risk_level_removed() -> None:
    assert not hasattr(analytical_schemas, "get_risk_level")


def test_30_day_context_lookback_window() -> None:
    assert source_policy.LOOKBACK_DAYS == 30
    start, end = source_policy.retrieval_window("2026-01-15", "2026-01-31")
    assert start == "2025-12-16"
    assert end == "2026-01-31"
    start2, end2 = source_policy.retrieval_window("2026-01-01", "2026-01-31")
    assert start2 == "2025-12-02"
    assert end2 == "2026-01-31"


def test_casefold_adm0code_does_not_false_reject_mixed_assessments() -> None:
    raw = build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=2))
    df = pd.read_csv(io.BytesIO(raw))
    # Populate mixed-case Adm0Code across rows for the same country
    mid = len(df) // 2
    df["Adm0Code"] = "SSD"
    df.loc[:mid, "Adm0Code"] = "ssd"

    buf = io.BytesIO()
    df.to_csv(buf, index=False)
    loaded = data_loader.load_mfi_from_csv(buf.getvalue())
    assert len(loaded["markets_data"]) == 2


def test_low_trader_sample_size_warns_without_excluding_market() -> None:
    raw = build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=2))
    df = pd.read_csv(io.BytesIO(raw))
    first_market = df["MarketName"].iloc[0]
    df.loc[df["MarketName"] == first_market, "TradersSampleSize"] = 5

    buf = io.BytesIO()
    df.to_csv(buf, index=False)
    loaded = data_loader.load_mfi_from_csv(buf.getvalue())

    # Market is NOT excluded; DataBridges parity preserved; warning emitted in findings & warnings
    assert len(loaded["markets_data"]) == 2
    low_findings = [
        f for f in loaded["input_findings"] if f["code"] == "low_trader_sample_size"
    ]
    assert len(low_findings) == 1
    assert low_findings[0]["severity"] == "warning"
    assert "7-trader" in low_findings[0]["message"]
    assert any("7-trader" in w for w in loaded["warnings"])

    # Validated market trader count is propagated to MFIMetric.traders_sample_size
    m_rec = next(m for m in loaded["markets_data"] if m["market_name"] == first_market)
    assert m_rec["traders_surveyed"] == 5
    first_dim_metrics = next(iter(m_rec["subsections"].values()))
    assert all(
        metric["traders_sample_size"] == 5
        for metric in first_dim_metrics
        if metric["source_rows"]
    )


def test_inconsistent_traders_sets_metric_traders_sample_size_none() -> None:
    raw = build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1))
    df = pd.read_csv(io.BytesIO(raw))
    df.loc[df.index[0], "TradersSampleSize"] = 10
    df.loc[df.index[1:], "TradersSampleSize"] = 14

    buf = io.BytesIO()
    df.to_csv(buf, index=False)
    loaded = data_loader.load_mfi_from_csv(buf.getvalue())
    m_rec = loaded["markets_data"][0]
    assert m_rec["traders_surveyed"] is None
    for dim_metrics in m_rec["subsections"].values():
        for metric in dim_metrics:
            assert metric["traders_sample_size"] is None


def test_mfin_nutrition_signature_produces_clear_instrument_error() -> None:
    df = pd.DataFrame(
        [
            {
                "Adm0Name": "South Sudan",
                "Adm0Code": "SSD",
                "Adm1Name": "Central Equatoria",
                "Adm2Name": "Juba",
                "MarketName": "Konyokonyo",
                "MarketID": "101",
                "SurveyID": "S1",
                "LevelID": 1,
                "DimensionName": "Nutrition Availability",
                "VariableName": "MFI-N_Score",
                "OutputValue": 6.4,
                "TradersSampleSize": 12,
                "StartDate": "2026-01-01",
                "EndDate": "2026-01-31",
            }
        ]
    )
    buf = io.BytesIO()
    df.to_csv(buf, index=False)
    with pytest.raises(MFIInputError) as exc_info:
        data_loader.load_mfi_from_csv(buf.getvalue())
    assert "MFI-N" in str(exc_info.value)
    assert any(f["code"] == "unsupported_mfin_instrument" for f in exc_info.value.findings)


def test_explicit_not_applicable_suppresses_false_evidence_missing_warning() -> None:
    raw = build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1))
    df = pd.read_csv(io.BytesIO(raw))
    df["MetricApplicability"] = ""
    # Pick a level-2 driver row and mark it explicitly not_applicable with blank OutputValue
    driver_mask = df["LevelID"] == 3
    assert driver_mask.any()
    target_idx = df[driver_mask].index[0]
    target_var = df.loc[target_idx, "VariableName"]
    df["OutputValue"] = df["OutputValue"].astype(object)
    df.loc[target_idx, "OutputValue"] = ""
    df.loc[target_idx, "MetricApplicability"] = "not_applicable"

    buf = io.BytesIO()
    df.to_csv(buf, index=False)
    loaded = data_loader.load_mfi_from_csv(buf.getvalue())

    assert not any(
        w.get("code") == "evidence_missing" and target_var in str(w.get("message") or "")
        for w in loaded["methodology_warnings"]
    )
    assert not any(
        f.get("code") == "evidence_empty" and target_var in (f.get("fields") or [])
        for f in loaded["input_findings"]
    )
