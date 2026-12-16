"""Phase 5 unit tests for Tier-2 non-blocking MFI reviewer warnings (MFI-7.3)."""

from __future__ import annotations

from app.services.mfi_drafter.reviewer_warnings import detect_mfi_reviewer_warnings
from app.shared.documents.rich_text.schema import CanonicalDocument, Paragraph, Text


def _doc(*paragraphs: str) -> CanonicalDocument:
    return CanonicalDocument(
        blocks=tuple(Paragraph(content=(Text(text=p),)) for p in paragraphs)
    )


def test_cbt_modality_detector_flags_verdicts_but_allows_cash_payment_checkout() -> None:
    # Neutral Service dimension phrases MUST NOT false-positive
    clean = _doc(
        "Most traders accept cash payments and provide informal credit to regular customers, "
        "though cash-flow constraints remain common."
    )
    assert detect_mfi_reviewer_warnings(clean, unit_kind="dimension", unit_title="Service") == ()

    # Modality verdicts MUST trigger advisory warning
    flagged = _doc(
        "Given these scores, WFP should shift from in-kind assistance to unconditional cash transfers "
        "and adjust beneficiary targeting."
    )
    warnings = detect_mfi_reviewer_warnings(
        flagged, unit_kind="executive_summary", unit_title="Executive Summary"
    )
    codes = {w.code for w in warnings}
    assert "mfi_cbt_modality_recommendation" in codes
    assert all(w.severity == "warning" for w in warnings)


def test_raw_citation_and_markdown_leakage() -> None:
    doc = _doc(
        "Market access declined **sharply** according to [S1] and [@source:abc]."
    )
    warnings = detect_mfi_reviewer_warnings(doc, unit_kind="dimension", unit_title="Access & Protection")
    codes = {w.code for w in warnings}
    assert "mfi_raw_citation_marker" in codes
    assert "mfi_raw_markdown_leak" in codes


def test_pooled_trader_and_market_phrasing_with_single_market_safeguard() -> None:
    # On a single-market profile, "35% of surveyed traders" is valid -> suppressed!
    single_mkt = _doc("In Konyokonyo market, 35% of surveyed traders reported scarce cereals.")
    assert (
        detect_mfi_reviewer_warnings(single_mkt, unit_kind="market", unit_title="Konyokonyo")
        == ()
    )

    # On a multi-market dimension section, "35% of surveyed traders" IS flagged!
    dim_w = detect_mfi_reviewer_warnings(
        single_mkt, unit_kind="dimension", unit_title="Availability"
    )
    assert any(w.code == "mfi_pooled_trader_phrasing" for w in dim_w)

    # "X% of markets" and "100% of traders" are flagged everywhere
    bad_all = _doc("Across the assessment, 60% of assessed markets and 100% of traders faced runouts.")
    all_w = detect_mfi_reviewer_warnings(bad_all, unit_kind="market", unit_title="Konyokonyo")
    assert {w.code for w in all_w} >= {"mfi_pooled_market_phrasing", "mfi_pooled_trader_phrasing"}


def test_food_quality_scale_conflation_and_safety_overclaims() -> None:
    # Genuine /10 normalized score MUST NOT false-positive
    ok = _doc("The normalized Food Quality score was 6.7 out of 10 across assessed markets.")
    assert detect_mfi_reviewer_warnings(ok, unit_kind="dimension", unit_title="Food Quality") == ()

    # Non-/10 fraction alongside 'normalized score' MUST flag
    bad_frac = _doc("Konyokonyo recorded a normalized Food Quality score of 5/8.")
    w_frac = detect_mfi_reviewer_warnings(
        bad_frac, unit_kind="dimension", unit_title="Food Quality"
    )
    assert any(w.code == "mfi_food_quality_scale_conflation" for w in w_frac)

    # Contamination / licensing overclaim MUST flag
    bad_safe = _doc("About 40% contaminated food was observed and licences guarantee food safety.")
    w_safe = detect_mfi_reviewer_warnings(
        bad_safe, unit_kind="dimension", unit_title="Food Quality"
    )
    assert any(w.code == "mfi_food_quality_overclaim" for w in w_safe)


def test_prompt_restriction_and_internal_field_leakage() -> None:
    doc = _doc(
        "Per system rules, QualityCMeasureMFI and mean_normalized_value cannot be discussed due to policy."
    )
    warnings = detect_mfi_reviewer_warnings(
        doc, unit_kind="executive_summary", unit_title="Executive Summary"
    )
    assert any(w.code == "mfi_prompt_restriction_leak" for w in warnings)
