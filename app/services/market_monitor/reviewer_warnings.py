"""Tier-2 non-blocking multilingual (en/fr/es) deterministic reviewer warnings for Market Bulletin.

Strictly advisory:
- Never blocks human `confirm_unit`.
- Never mutates analyst or model prose.
- Never enters LLM prompt payloads or `analytical_constraints_sha256`.
"""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any

from app.services.market_monitor.analytical_schemas import MarketBulletinAnalysisProfile
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.documents.rich_text.warnings import (
    ReviewerWarning,
    bounded_excerpt,
    deduplicate_warnings,
    find_empty_parent_list_items,
    find_insert_graph_tokens,
    find_raw_citation_markers,
    find_raw_markdown_delimiters,
    iter_sentences,
)

# 1. Terminology authorization patterns (en/fr/es)
_HYPERINFLATION_RE = re.compile(
    r"\b(?:hyper[- ]?inflation\w*|hiperinflaci[óo]n\w*)\b",
    re.IGNORECASE,
)
_SEVERE_INFLATION_RE = re.compile(
    r"\b(?:severe\s+inflation|inflation\s+s[ée]v[èe]re|inflaci[óo]n\s+severa)\b",
    re.IGNORECASE,
)
_HIGH_INFLATION_RE = re.compile(
    r"\b(?:high\s+inflation|forte\s+inflation|inflation\s+[ée]lev[ée]e|alta\s+inflaci[óo]n|inflaci[óo]n\s+alta)\b",
    re.IGNORECASE,
)
_DEFLATION_RE = re.compile(
    r"\b(?:deflation\w*|d[ée]flation\w*|deflaci[óo]n\w*)\b",
    re.IGNORECASE,
)
_SEVERE_DEPRECIATION_RE = re.compile(
    r"\b(?:(?:severe|rapid)\s+depreciation|d[ée]pr[ée]ciation\s+(?:s[ée]v[èe]re|rapide)|depreciaci[óo]n\s+(?:severa|r[áa]pida))\b",
    re.IGNORECASE,
)
_ALPS_RE = re.compile(
    r"\b(?:ALPS(?:\s+(?:Normal|Stress|Alert|Crisis))?|phase\s+d['’]alerte\s+ALPS|alerta\s+ALPS)\b",
    re.IGNORECASE,
)

# 2. Dual-basket anti-comparison & scope patterns (en/fr/es)
_AMBIGUOUS_SINGLE_BASKET_RE = re.compile(
    r"\b(?:the\s+food\s+basket|le\s+panier\s+alimentaire|la\s+canasta\s+alimentaria)\b",
    re.IGNORECASE,
)
_BASKET_COST_COMPARISON_RE = re.compile(
    r"\b("
    r"cheaper|more\s+expensive|less\s+expensive|"
    r"moins\s+cher\w*|plus\s+cher\w*|"
    r"m[áa]s\s+barat\w*|m[áa]s\s+car\w*|"
    r"cost\s+difference|[ée]cart\s+de\s+co[ûu]t|diferencia\s+de\s+costo|"
    r"ratio\s+between\s+baskets"
    r")\b",
    re.IGNORECASE,
)
_SECONDARY_MENTION_RE = re.compile(
    r"\b(?:secondary\s+basket|second\s+basket|panier\s+secondaire|deuxi[èe]me\s+panier|canasta\s+secundaria|segunda\s+canasta)\b",
    re.IGNORECASE,
)
_NATIONAL_SCOPE_RE = re.compile(
    r"\b(?:national|country[- ]wide|nationwide|au\s+niveau\s+national|a\s+nivel\s+nacional)\b",
    re.IGNORECASE,
)

# 3. Indirect-FX sign, arrow & double-negative patterns (en/fr/es)
_APPRECIATION_NEG_RE = re.compile(
    r"\b(?:appreciat\w*|appr[ée]ci\w*|apreci\w*)\b[^.]{0,24}(?:\(\s*(?:-|↓)|\b(?:by|de|en)\s+-\d)",
    re.IGNORECASE,
)
_DEPRECIATION_DOWN_ARROW_RE = re.compile(
    r"\b(?:depreciat\w*|d[ée]pr[ée]ci\w*|depreci\w*)\b[^.]{0,24}\(\s*↓",
    re.IGNORECASE,
)
_DOUBLE_NEGATIVE_RE = re.compile(
    r"\b(?:decreased|declined|fell|dropped|diminu[ée]\w*|baiss[ée]\w*|recul[ée]\w*|disminuy[óo]|baj[óo]|cay[óo])\s+"
    r"(?:by\s+|de\s+|en\s+)?(?:-|↓)\s*\d",
    re.IGNORECASE,
)

# 4. Module basket_relevance & Livestock ToT leaks
_GENERIC_BASKET_MENTION_RE = re.compile(
    r"\b(?:MEB|food\s+basket|panier\s+alimentaire|canasta\s+alimentaria)\b",
    re.IGNORECASE,
)
_LIVESTOCK_TOT_RE = re.compile(
    r"\b(?:livestock[- ]to[- ]cereal\w*|b[ée]tail\s*[/\-]\s*c[ée]r[ée]ales|ganado\s*[/\-]\s*cereales)\b",
    re.IGNORECASE,
)

# 5. CBT / Modality & Humanitarian Advocacy leaks (en/fr/es)
_MB_CBT_ADVOCACY_RE = re.compile(
    r"\b("
    r"cash[- ]based\s+transfer\w*|cbt|cash\s+transfer\w*|cash\s+assistance|"
    r"food\s+voucher\w*|value\s+voucher\w*|e[- ]voucher\w*|\bvouchers\b|"
    r"in[- ]kind\s+(?:food|assistance|transfer\w*|distribution\w*)|"
    r"transfer\s+modalit\w*|assistance\s+modalit\w*|transfer\s+value\w*|beneficiary\s+targeting|"
    r"transferts?\s+mon[ée]taires?|bons?\s+alimentaires?|assistance\s+en\s+nature|"
    r"transferencias?\s+monetarias?|bonos\s+alimentarios|asistencia\s+en\s+especie|"
    r"urgent\s+need\s+for\s+(?:humanitarian\s+)?interventions?|"
    r"substantial\s+increase\s+in\s+humanitarian\s+assistance|"
    r"besoin\s+urgent\s+d['’]interventions?|"
    r"necesidad\s+urgente\s+de\s+intervenciones?"
    r")\b",
    re.IGNORECASE,
)

# 6. Internal IDs / UI boilerplate leakage
_INTERNAL_ID_RE = re.compile(
    r"(?:"
    r"commodity_id=|"
    r"\bfuel_energy\b|"
    r"\bexchange_rate\b|"
    r"\blivestock_animal_products\b|"
    r"\blabour_market\b|"
    r"\bcurrency_code\b|"
    r"\bbasket_relevance\b|"
    r"configured\s+by\s+the\s+Country\s+Office|"
    r"MARKET_MONITOR_|"
    r"trend_analysis\.key_market_drivers"
    r")",
    re.IGNORECASE,
)


def _as_dict(profile: MarketBulletinAnalysisProfile | Mapping[str, Any] | None) -> dict[str, Any]:
    if profile is None:
        return {}
    if isinstance(profile, MarketBulletinAnalysisProfile):
        return profile.model_dump(mode="json")
    return dict(profile)


def _phrase_pattern(phrase: str) -> re.Pattern[str]:
    return re.compile(r"(?<!\w)" + re.escape(phrase.strip()) + r"(?!\w)", re.IGNORECASE)


def detect_market_bulletin_reviewer_warnings(
    document: CanonicalDocument | None,
    *,
    unit_kind: str,
    profile: MarketBulletinAnalysisProfile | Mapping[str, Any] | None,
) -> tuple[ReviewerWarning, ...]:
    """Compute non-blocking multilingual Tier-2 reviewer warnings for one Market Bulletin unit."""
    if document is None:
        return ()

    data = _as_dict(profile)
    auth = data.get("terminology_authorizations") or {}
    basket_ctx = data.get("basket_context") or {}
    primary = basket_ctx.get("primary") or {}
    secondary_included = bool(basket_ctx.get("secondary_included"))
    secondary = basket_ctx.get("secondary") if secondary_included else None
    modules = data.get("modules") or {}

    primary_name = str(primary.get("basket_name") or "").strip()
    secondary_name = str((secondary or {}).get("basket_name") or "").strip()

    warnings: list[ReviewerWarning] = []
    sentences = tuple(iter_sentences(document))

    # 1. Unauthorized inflation / depreciation / deflation / ALPS terminology (MB-3.1, MB-3.2)
    basket_hyper_allowed = bool(auth.get("basket_hyperinflation_allowed", False))
    basket_defl_allowed = bool(auth.get("basket_deflation_allowed", False))
    alps_allowed = bool(auth.get("alps_terminology_allowed", False))
    severe_inf_allowed = bool(auth.get("severe_inflation_commodities")) or basket_hyper_allowed
    high_inf_allowed = bool(auth.get("high_inflation_commodities")) or severe_inf_allowed
    fx_mod = modules.get("exchange_rate") if isinstance(modules, Mapping) else None
    fx_terms = (fx_mod.get("currency_terminology") or {}) if isinstance(fx_mod, Mapping) else {}
    severe_depr_allowed = bool(
        auth.get("severe_depreciation_allowed")
        or fx_terms.get("severe_depreciation")
        or fx_terms.get("yoy_classification") == "severe_depreciation"
    )

    for sentence in sentences:
        if not basket_hyper_allowed:
            m = _HYPERINFLATION_RE.search(sentence)
            if m:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unauthorized_hyperinflation",
                        category="terminology_authorization",
                        rule_id="MB-3.1",
                        message=(
                            "Unauthorized 'hyperinflation' wording: reserve hyperinflation strictly "
                            "for basket-level cost surges >= +50% MoM (never single-commodity spikes)."
                        ),
                        excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                    )
                )
        if not severe_inf_allowed:
            m = _SEVERE_INFLATION_RE.search(sentence)
            if m:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unauthorized_severe_inflation",
                        category="terminology_authorization",
                        rule_id="MB-3.1",
                        message=(
                            "Unauthorized 'severe inflation' label: no monitored series meets "
                            "the >= +50% YoY threshold."
                        ),
                        excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                    )
                )
        if not high_inf_allowed:
            m = _HIGH_INFLATION_RE.search(sentence)
            if m:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unauthorized_high_inflation",
                        category="terminology_authorization",
                        rule_id="MB-3.1",
                        message=(
                            "Unauthorized 'high inflation' label: no monitored series meets "
                            "the >= +20% YoY threshold."
                        ),
                        excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                    )
                )
        if not basket_defl_allowed:
            m = _DEFLATION_RE.search(sentence)
            if m:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unauthorized_deflation",
                        category="terminology_authorization",
                        rule_id="MB-3.1",
                        message=(
                            "Unauthorized 'deflation' wording: reserve deflation strictly for "
                            "broad basket-level declines across both MoM and YoY."
                        ),
                        excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                    )
                )
        if not severe_depr_allowed:
            m = _SEVERE_DEPRECIATION_RE.search(sentence)
            if m:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unauthorized_severe_depreciation",
                        category="terminology_authorization",
                        rule_id="MB-3.2",
                        message=(
                            "Unauthorized 'severe/rapid depreciation' label: FX YoY depreciation "
                            "does not meet the >= 30% YoY threshold."
                        ),
                        excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                    )
                )
        if not alps_allowed:
            m = _ALPS_RE.search(sentence)
            if m:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unauthorized_alps_terminology",
                        category="terminology_authorization",
                        rule_id="MB-3.1",
                        message=(
                            "ALPS alert-phase labels are not computed by this pipeline and "
                            "must not be cited unless explicitly verified from an external ALPS output."
                        ),
                        excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                    )
                )

    # 2. Dual-basket anti-comparison & scope leaks (MB-2.3)
    if secondary_included:
        p_pat = _phrase_pattern(primary_name) if primary_name else None
        s_pat = _phrase_pattern(secondary_name) if secondary_name else None
        for sentence in sentences:
            m_amb = _AMBIGUOUS_SINGLE_BASKET_RE.search(sentence)
            if m_amb:
                has_named = bool(
                    (p_pat and p_pat.search(sentence)) or (s_pat and s_pat.search(sentence))
                )
                if not has_named:
                    warnings.append(
                        ReviewerWarning(
                            code="mb_ambiguous_dual_basket_reference",
                            category="basket_scope",
                            rule_id="MB-2.3",
                            message=(
                                "Dual-basket report uses ambiguous singular 'the food basket'. "
                                "Always identify the exact configured basket name."
                            ),
                            excerpt=bounded_excerpt(sentence, m_amb.start(), m_amb.end()),
                        )
                    )
            m_cmp = _BASKET_COST_COMPARISON_RE.search(sentence)
            if m_cmp and (
                (p_pat and s_pat and p_pat.search(sentence) and s_pat.search(sentence))
                or re.search(r"\b(?:baskets|paniers|canastas)\b", sentence, re.IGNORECASE)
            ):
                warnings.append(
                    ReviewerWarning(
                        code="mb_basket_absolute_cost_comparison",
                        category="basket_scope",
                        rule_id="MB-2.3",
                        message=(
                            "Potential direct absolute-cost comparison across distinct baskets. "
                            "Never compare absolute monetary levels or compute ratios between baskets."
                        ),
                        excerpt=bounded_excerpt(sentence, m_cmp.start(), m_cmp.end()),
                    )
                )
    else:
        for sentence in sentences:
            m_sec = _SECONDARY_MENTION_RE.search(sentence)
            if m_sec:
                warnings.append(
                    ReviewerWarning(
                        code="mb_unincluded_secondary_basket_mention",
                        category="basket_scope",
                        rule_id="MB-2.3",
                        message=(
                            "Detected mention of a secondary basket, but no secondary basket "
                            "is included in this bulletin's locked scope."
                        ),
                        excerpt=bounded_excerpt(sentence, m_sec.start(), m_sec.end()),
                    )
                )

    for b_prof in (primary, secondary):
        if not isinstance(b_prof, Mapping):
            continue
        if b_prof.get("scope_type") == "selected_regions":
            b_name = str(b_prof.get("basket_name") or "").strip()
            if not b_name:
                continue
            b_pat = _phrase_pattern(b_name)
            for sentence in sentences:
                m_b = b_pat.search(sentence)
                m_nat = _NATIONAL_SCOPE_RE.search(sentence)
                if m_b and m_nat:
                    warnings.append(
                        ReviewerWarning(
                            code="mb_regional_basket_called_national",
                            category="basket_scope",
                            rule_id="MB-2.3",
                            message=(
                                f"Basket '{b_name}' has selected-regions scope but appears with "
                                "'national' wording. Keep regional basket scope explicitly bounded."
                            ),
                            excerpt=bounded_excerpt(sentence, m_nat.start(), m_nat.end()),
                        )
                    )

    # 3. Indirect-FX sign, arrow & double-negative slips (MB-3.3)
    for sentence in sentences:
        m_app = _APPRECIATION_NEG_RE.search(sentence)
        if m_app:
            warnings.append(
                ReviewerWarning(
                    code="mb_indirect_fx_sign_slip",
                    category="fx_and_polarity",
                    rule_id="MB-3.3",
                    message=(
                        "Check indirect-FX sign/arrow: local currency appreciation corresponds "
                        "to a lower LCU/USD rate—avoid pairing 'appreciated' with a negative sign or ↓."
                    ),
                    excerpt=bounded_excerpt(sentence, m_app.start(), m_app.end()),
                )
            )
        m_dep = _DEPRECIATION_DOWN_ARROW_RE.search(sentence)
        if m_dep:
            warnings.append(
                ReviewerWarning(
                    code="mb_indirect_fx_sign_slip",
                    category="fx_and_polarity",
                    rule_id="MB-3.3",
                    message=(
                        "Check indirect-FX arrow: local currency depreciation corresponds to a "
                        "higher LCU/USD rate—avoid pairing 'depreciated' with ↓."
                    ),
                    excerpt=bounded_excerpt(sentence, m_dep.start(), m_dep.end()),
                )
            )
        m_dn = _DOUBLE_NEGATIVE_RE.search(sentence)
        if m_dn:
            warnings.append(
                ReviewerWarning(
                    code="mb_double_negative_percentage",
                    category="fx_and_polarity",
                    rule_id="MB-3.3",
                    message=(
                        "Possible double-negative wording (e.g., 'decreased by -5%'). "
                        "Use either 'decreased by 5%' or 'changed by -5%'."
                    ),
                    excerpt=bounded_excerpt(sentence, m_dn.start(), m_dn.end()),
                )
            )

    # 4. Module basket_relevance & Livestock ToT leaks (MB-4.2..MB-4.5)
    if unit_kind in {"exchange_rate", "fuel_energy"}:
        mod_obj = modules.get(unit_kind) if isinstance(modules, Mapping) else None
        rel = (mod_obj.get("basket_relevance") or {}) if isinstance(mod_obj, Mapping) else {}
        if not bool(rel.get("named_basket_mentions_allowed", False)):
            extra_names = [n for n in (primary_name, secondary_name) if n]
            for sentence in sentences:
                m_gen = _GENERIC_BASKET_MENTION_RE.search(sentence)
                if m_gen:
                    warnings.append(
                        ReviewerWarning(
                            code="mb_module_basket_relevance_leak",
                            category="module_boundary",
                            rule_id="MB-4.2" if unit_kind == "exchange_rate" else "MB-4.3",
                            message=(
                                "Named food-basket or MEB mention inside an optional module where "
                                "direct basket mentions are disallowed by basket_relevance."
                            ),
                            excerpt=bounded_excerpt(sentence, m_gen.start(), m_gen.end()),
                        )
                    )
                    break
                for b_name in extra_names:
                    m_bn = _phrase_pattern(b_name).search(sentence)
                    if m_bn:
                        warnings.append(
                            ReviewerWarning(
                                code="mb_module_basket_relevance_leak",
                                category="module_boundary",
                                rule_id="MB-4.2" if unit_kind == "exchange_rate" else "MB-4.3",
                                message=(
                                    f"Basket '{b_name}' mentioned in {unit_kind} despite "
                                    "named_basket_mentions_allowed=False."
                                ),
                                excerpt=bounded_excerpt(sentence, m_bn.start(), m_bn.end()),
                            )
                        )
                        break

    if unit_kind == "labour_market":
        for sentence in sentences:
            m_sec = _SECONDARY_MENTION_RE.search(sentence)
            if m_sec:
                warnings.append(
                    ReviewerWarning(
                        code="mb_labour_secondary_basket_leak",
                        category="module_boundary",
                        rule_id="MB-4.5",
                        message=(
                            "Labour Market purchasing-power analysis applies only to the primary "
                            "staple/basket; remove secondary-basket references."
                        ),
                        excerpt=bounded_excerpt(sentence, m_sec.start(), m_sec.end()),
                    )
                )
            elif (
                secondary_name
                and secondary_name.casefold() != primary_name.casefold()
                and (m_sn := _phrase_pattern(secondary_name).search(sentence))
            ):
                warnings.append(
                    ReviewerWarning(
                        code="mb_labour_secondary_basket_leak",
                        category="module_boundary",
                        rule_id="MB-4.5",
                        message=(
                            f"Secondary basket '{secondary_name}' mentioned in Labour Market "
                            "(secondary purchasing power is disallowed)."
                        ),
                        excerpt=bounded_excerpt(sentence, m_sn.start(), m_sn.end()),
                    )
                )

    if unit_kind == "livestock_animal_products":
        mod_obj = modules.get("livestock_animal_products") if isinstance(modules, Mapping) else None
        rel = (mod_obj.get("basket_relevance") or {}) if isinstance(mod_obj, Mapping) else {}
        linked_roles = {
            str(link.get("basket_role") or "").strip().lower()
            for link in (rel.get("basket_links") or ())
            if isinstance(link, Mapping)
        }
        linked_names = {
            str(link.get("basket_name") or "").strip().casefold()
            for link in (rel.get("basket_links") or ())
            if isinstance(link, Mapping)
        }
        for sentence in sentences:
            m_tot = _LIVESTOCK_TOT_RE.search(sentence)
            if m_tot:
                warnings.append(
                    ReviewerWarning(
                        code="mb_uncomputed_livestock_tot",
                        category="module_boundary",
                        rule_id="MB-4.4",
                        message=(
                            "Detected 'livestock-to-cereal terms of trade' wording. "
                            "This ratio is not computed by the pipeline—remove unverified ToT claims."
                        ),
                        excerpt=bounded_excerpt(sentence, m_tot.start(), m_tot.end()),
                    )
                )
            for role, b_name in (("primary", primary_name), ("secondary", secondary_name)):
                if (
                    b_name
                    and role not in linked_roles
                    and b_name.casefold() not in linked_names
                    and (m_unlinked := _phrase_pattern(b_name).search(sentence))
                ):
                    warnings.append(
                        ReviewerWarning(
                            code="mb_livestock_unlinked_basket_mention",
                            category="module_boundary",
                            rule_id="MB-4.4",
                            message=(
                                f"Basket '{b_name}' is not linked to any monitored livestock or "
                                "animal-product component in basket_relevance."
                            ),
                            excerpt=bounded_excerpt(sentence, m_unlinked.start(), m_unlinked.end()),
                        )
                    )

    # 5. CBT / Modality & Humanitarian Advocacy leaks (MB-5.1)
    for sentence in sentences:
        m_cbt = _MB_CBT_ADVOCACY_RE.search(sentence)
        if m_cbt:
            warnings.append(
                ReviewerWarning(
                    code="mb_cbt_or_advocacy_leak",
                    category="programmatic_scope",
                    rule_id="MB-5.1",
                    message=(
                        "Detected CBT/modality recommendation or generic advocacy appeal. "
                        "Market Bulletins are strictly diagnostic price reports."
                    ),
                    excerpt=bounded_excerpt(sentence, m_cbt.start(), m_cbt.end()),
                )
            )
            break

    # 6. Raw internal IDs, placeholders, Markdown & empty parent ListItem (MB-6.3, MB-7.2, MB-012)
    graph_tokens = find_insert_graph_tokens(document)
    if graph_tokens:
        warnings.append(
            ReviewerWarning(
                code="mb_insert_graph_placeholder",
                category="markup_and_internal_ids",
                rule_id="MB-7.2",
                message=(
                    "Detected literal [INSERT GRAPH: ...] placeholder; remove it before "
                    "confirming (charts are placed automatically)."
                ),
                excerpt=graph_tokens[0],
            )
        )
    raw_markers = find_raw_citation_markers(document)
    if raw_markers:
        warnings.append(
            ReviewerWarning(
                code="mb_raw_citation_marker",
                category="markup_and_internal_ids",
                rule_id="MB-7.2",
                message=(
                    "Detected literal [S#] or [@source:...] marker; replace with structured "
                    "citations from the Evidence panel before confirming."
                ),
                excerpt=raw_markers[0],
            )
        )
    raw_md = find_raw_markdown_delimiters(document)
    if raw_md:
        warnings.append(
            ReviewerWarning(
                code="mb_raw_markdown_leak",
                category="markup_and_internal_ids",
                rule_id="MB-6.3",
                message=(
                    "Detected raw Markdown syntax in prose. Format emphasis or lists via the "
                    "editor toolbar instead of literal **, ##, or backticks."
                ),
                excerpt=raw_md[0],
            )
        )
    empty_parents = find_empty_parent_list_items(document)
    if empty_parents:
        warnings.append(
            ReviewerWarning(
                code="mb_empty_parent_list_item",
                category="markup_and_internal_ids",
                rule_id="MB-6.3",
                message=(
                    "Detected an empty bullet item wrapping nested sub-bullets. "
                    "Add a short lead-in label or promote the nested bullets one level."
                ),
                excerpt=f"{empty_parents} empty parent list item(s)",
            )
        )
    for sentence in sentences:
        m_id = _INTERNAL_ID_RE.search(sentence)
        if m_id:
            warnings.append(
                ReviewerWarning(
                    code="mb_internal_identifier_leak",
                    category="markup_and_internal_ids",
                    rule_id="MB-6.3",
                    message=(
                        "Detected internal pipeline identifier or UI boilerplate in prose. "
                        "Replace with natural localized wording."
                    ),
                    excerpt=bounded_excerpt(sentence, m_id.start(), m_id.end()),
                )
            )
            break

    return deduplicate_warnings(warnings)
