"""Phase 5 unit tests for Tier-2 non-blocking multilingual Market Bulletin reviewer warnings (MB-7.3)."""

from __future__ import annotations

from app.services.market_monitor.reviewer_warnings import (
    detect_market_bulletin_reviewer_warnings,
)
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    ListBlock,
    ListItem,
    Paragraph,
    Text,
)


def _doc(*paragraphs: str) -> CanonicalDocument:
    return CanonicalDocument(
        blocks=tuple(Paragraph(content=(Text(text=p),)) for p in paragraphs)
    )


def _profile_stub(
    *,
    secondary_included: bool = True,
    primary_name: str = "National MEB",
    secondary_name: str = "Darfur Food Basket",
    secondary_scope: str = "selected_regions",
    basket_hyper: bool = False,
    basket_defl: bool = False,
    severe_depr: bool = False,
    livestock_links: list | None = None,
) -> dict:
    return {
        "terminology_authorizations": {
            "basket_hyperinflation_allowed": basket_hyper,
            "basket_deflation_allowed": basket_defl,
            "alps_terminology_allowed": False,
            "severe_inflation_commodities": [],
            "high_inflation_commodities": [],
            "severe_depreciation_allowed": severe_depr,
        },
        "basket_context": {
            "primary": {
                "basket_name": primary_name,
                "scope_type": "national",
            },
            "secondary_included": secondary_included,
            "secondary": (
                {
                    "basket_name": secondary_name,
                    "scope_type": secondary_scope,
                }
                if secondary_included
                else None
            ),
        },
        "modules": {
            "exchange_rate": {
                "basket_relevance": {"named_basket_mentions_allowed": False},
                "currency_terminology": {
                    "severe_depreciation": severe_depr,
                    "yoy_classification": "severe_depreciation" if severe_depr else "stable",
                },
            },
            "fuel_energy": {
                "basket_relevance": {"named_basket_mentions_allowed": False},
            },
            "livestock_animal_products": {
                "basket_relevance": {
                    "named_basket_mentions_allowed": bool(livestock_links),
                    "basket_links": livestock_links or [],
                },
            },
            "labour_market": {
                "basket_relevance": {"secondary_purchasing_power_allowed": False},
            },
        },
    }


def test_unauthorized_terminology_multilingual_en_fr_es() -> None:
    prof = _profile_stub()
    doc = _doc(
        "The market experienced hyperinflation and deflation alongside severe depreciation "
        "and reached ALPS Crisis status.",
        "Une hiperinflación et une dépréciation sévère ont déclenché la phase d'alerte ALPS.",
    )
    codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            doc, unit_kind="market_overview", profile=prof
        )
    }
    assert {
        "mb_unauthorized_hyperinflation",
        "mb_unauthorized_deflation",
        "mb_unauthorized_severe_depreciation",
        "mb_unauthorized_alps_terminology",
    }.issubset(codes)

    # When basket hyperinflation & severe depreciation ARE authorized, those flags clear!
    auth_prof = _profile_stub(basket_hyper=True, basket_defl=True, severe_depr=True)
    ok_doc = _doc("Basket hyperinflation coincided with severe depreciation.")
    ok_codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            ok_doc, unit_kind="market_overview", profile=auth_prof
        )
    }
    assert "mb_unauthorized_hyperinflation" not in ok_codes
    assert "mb_unauthorized_severe_depreciation" not in ok_codes


def test_dual_basket_anti_comparison_and_scope_leaks() -> None:
    prof = _profile_stub(secondary_included=True)
    doc = _doc(
        "The food basket rose in March.",
        "Darfur Food Basket was cheaper than National MEB at the national level.",
    )
    codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            doc, unit_kind="market_overview", profile=prof
        )
    }
    assert {
        "mb_ambiguous_dual_basket_reference",
        "mb_basket_absolute_cost_comparison",
        "mb_regional_basket_called_national",
    }.issubset(codes)

    # Single-basket run mentioning secondary basket flags leak
    single_prof = _profile_stub(secondary_included=False)
    sec_leak = _doc("Le panier secondaire a également augmenté.")
    sec_codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            sec_leak, unit_kind="market_overview", profile=single_prof
        )
    }
    assert "mb_unincluded_secondary_basket_mention" in sec_codes


def test_indirect_fx_sign_and_double_negative_slips() -> None:
    prof = _profile_stub()
    doc = _doc(
        "The SDG appreciated (-4.2%) while prices decreased by -5.1%.",
        "La monnaie s'est dépréciée (↓3,0 %) en glissement mensuel.",
    )
    codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            doc, unit_kind="exchange_rate", profile=prof
        )
    }
    assert "mb_indirect_fx_sign_slip" in codes
    assert "mb_double_negative_percentage" in codes


def test_module_basket_relevance_and_livestock_tot_leaks() -> None:
    prof = _profile_stub(secondary_included=True, livestock_links=[])
    fx_codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            _doc("Higher FX rates pushed up the National MEB directly."),
            unit_kind="exchange_rate",
            profile=prof,
        )
    }
    assert "mb_module_basket_relevance_leak" in fx_codes

    lab_codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            _doc("Wages covered less of Darfur Food Basket this month."),
            unit_kind="labour_market",
            profile=prof,
        )
    }
    assert "mb_labour_secondary_basket_leak" in lab_codes

    live_codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            _doc(
                "Livestock-to-cereal terms of trade improved for National MEB households."
            ),
            unit_kind="livestock_animal_products",
            profile=prof,
        )
    }
    assert "mb_uncomputed_livestock_tot" in live_codes
    assert "mb_livestock_unlinked_basket_mention" in live_codes


def test_cbt_advocacy_raw_markup_internal_ids_and_mb012_empty_parent() -> None:
    prof = _profile_stub()
    bad_doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(
                        text=(
                            "WFP should scale up cash transfers amid an urgent need for humanitarian "
                            "interventions [S1] [INSERT GRAPH: fuel_prices] **urgent** "
                            "for fuel_energy configured by the Country Office."
                        )
                    ),
                )
            ),
            ListBlock(
                ordered=False,
                items=(
                    ListItem(
                        content=(),
                        children=(
                            ListBlock(
                                ordered=False,
                                items=(ListItem(content=(Text(text="Nested bullet."),)),),
                            ),
                        ),
                    ),
                ),
            ),
        )
    )
    codes = {
        w.code
        for w in detect_market_bulletin_reviewer_warnings(
            bad_doc, unit_kind="highlights", profile=prof
        )
    }
    assert {
        "mb_cbt_or_advocacy_leak",
        "mb_insert_graph_placeholder",
        "mb_raw_citation_marker",
        "mb_raw_markdown_leak",
        "mb_empty_parent_list_item",
        "mb_internal_identifier_leak",
    }.issubset(codes)
