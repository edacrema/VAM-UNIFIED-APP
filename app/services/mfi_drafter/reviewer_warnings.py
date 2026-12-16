"""Tier-2 non-blocking deterministic semantic reviewer warnings for MFI Drafter 2.0.

Strictly advisory:
- Never blocks human `confirm_unit`.
- Never mutates analyst or model prose.
- Never enters LLM prompt payloads or `analytical_constraints_sha256`.
"""

from __future__ import annotations

import re

from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.documents.rich_text.warnings import (
    ReviewerWarning,
    bounded_excerpt,
    deduplicate_warnings,
    find_raw_citation_markers,
    find_raw_markdown_delimiters,
    iter_sentences,
)

_CBT_MODALITY_RE = re.compile(
    r"\b("
    r"cash[- ]based\s+transfer\w*|"
    r"cbt|"
    r"unconditional\s+cash|"
    r"multipurpose\s+cash|"
    r"cash\s+assistance|"
    r"cash\s+transfer\w*|"
    r"cash[- ]first|"
    r"in[- ]kind\s+(?:food|assistance|transfer\w*|distribution\w*)|"
    r"food\s+voucher\w*|"
    r"value\s+voucher\w*|"
    r"commodity\s+voucher\w*|"
    r"e[- ]voucher\w*|"
    r"hybrid\s+modalit\w*|"
    r"transfer\s+modalit\w*|"
    r"assistance\s+modalit\w*|"
    r"transfer\s+value\w*|"
    r"beneficiary\s+targeting|"
    r"meb\s+adjustment\w*"
    r")\b",
    re.IGNORECASE,
)

_POOLED_TRADERS_RE = re.compile(
    r"\b(\d+(?:\.\d+)?)\s*(?:%|per\s*cent|percent)\s+of\s+"
    r"(?:all\s+|surveyed\s+|interviewed\s+)?"
    r"(traders|respondents|responses)\b",
    re.IGNORECASE,
)

_POOLED_MARKETS_RE = re.compile(
    r"\b(\d+(?:\.\d+)?)\s*(?:%|per\s*cent|percent)\s+of\s+"
    r"(?:all\s+|surveyed\s+|assessed\s+)?"
    r"(?:assessed\s+)?markets\b",
    re.IGNORECASE,
)

_ALL_TRADERS_RE = re.compile(
    r"\b(?:100(?:\.0+)?\s*%\s+of\s+(?:all\s+|surveyed\s+)?traders|all\s+(?:surveyed\s+)?traders)\b",
    re.IGNORECASE,
)

_QUALITY_FRACTION_RE = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:out\s+of|/)\s*(?P<denom>[1-9]|1[0-2])(?:\.0+)?\b",
    re.IGNORECASE,
)

_QUALITY_SCORE_CONTEXT_RE = re.compile(
    r"\b(?:score|normali[sz]ed|quality)\b",
    re.IGNORECASE,
)

_QUALITY_SAFETY_OVERCLAIM_RE = re.compile(
    r"\b(?:\d+(?:\.\d+)?\s*%\s+(?:contaminated|unsafe\s+food)|"
    r"licen[cs]e\w*\s+(?:proves?|guarantees?|ensures?)\s+(?:food\s+)?safety)\b",
    re.IGNORECASE,
)

_PROMPT_LEAK_RE = re.compile(
    r"\b("
    r"per\s+(?:system|policy|prompt|model)\s+rules?|"
    r"as\s+an\s+ai|"
    r"cannot\s+be\s+discussed\s+due\s+to|"
    r"system\s+prompt|"
    r"analytical_constraints_sha256|"
    r"permitted_subject_phrase|"
    r"untrusted_article_text|"
    r"unfavorable_rate|"
    r"mean_normalized_value|"
    r"QualityCMeasureMFI|"
    r"QualityMaximum|"
    r"MFIScoreMFI"
    r")\b",
    re.IGNORECASE,
)


def detect_mfi_reviewer_warnings(
    document: CanonicalDocument | None,
    *,
    unit_kind: str,
    unit_title: str = "",
) -> tuple[ReviewerWarning, ...]:
    """Compute non-blocking Tier-2 reviewer advisory warnings for one MFI review unit."""
    if document is None:
        return ()

    warnings: list[ReviewerWarning] = []
    sentences = tuple(iter_sentences(document))

    # 1. CBT / Modality verdict & programmatic recommendations (MFI-4.1, MFI-4.2)
    for sentence in sentences:
        m = _CBT_MODALITY_RE.search(sentence)
        if m:
            warnings.append(
                ReviewerWarning(
                    code="mfi_cbt_modality_recommendation",
                    category="programmatic_scope",
                    rule_id="MFI-4.1",
                    message=(
                        "Detected CBT/modality or programmatic transfer language. "
                        "MFI reports are diagnostic-only and must not issue transfer modality, "
                        "transfer value, targeting, or MEB adjustment verdicts."
                    ),
                    excerpt=bounded_excerpt(sentence, m.start(), m.end()),
                )
            )
            break

    # 2. Literal [S#] / [@source:...] or raw Markdown leakage (MFI-5.4)
    raw_markers = find_raw_citation_markers(document)
    if raw_markers:
        warnings.append(
            ReviewerWarning(
                code="mfi_raw_citation_marker",
                category="markup_and_citations",
                rule_id="MFI-5.4",
                message=(
                    "Detected literal citation syntax in prose. Replace raw [S#] or [@source:...] "
                    "text with structured citations from the Evidence panel."
                ),
                excerpt=raw_markers[0],
            )
        )
    raw_markdown = find_raw_markdown_delimiters(document)
    if raw_markdown:
        warnings.append(
            ReviewerWarning(
                code="mfi_raw_markdown_leak",
                category="markup_and_citations",
                rule_id="MFI-5.4",
                message=(
                    "Detected raw Markdown delimiters in rich text. Format emphasis or lists "
                    "using the editor controls instead of literal **, ##, or backticks."
                ),
                excerpt=raw_markdown[0],
            )
        )

    # 3. Pooled respondent / market percentage phrasing (MFI-2.2)
    for sentence in sentences:
        m_mkt = _POOLED_MARKETS_RE.search(sentence)
        if m_mkt:
            warnings.append(
                ReviewerWarning(
                    code="mfi_pooled_market_phrasing",
                    category="statistical_phrasing",
                    rule_id="MFI-2.2",
                    message=(
                        "Detected 'X% of markets' phrasing. Market-level proportions represent "
                        "averages of within-market trader shares across assessed markets—not "
                        "shares of markets."
                    ),
                    excerpt=bounded_excerpt(sentence, m_mkt.start(), m_mkt.end()),
                )
            )
            break

    for sentence in sentences:
        m_all = _ALL_TRADERS_RE.search(sentence)
        if m_all:
            warnings.append(
                ReviewerWarning(
                    code="mfi_pooled_trader_phrasing",
                    category="statistical_phrasing",
                    rule_id="MFI-2.2",
                    message=(
                        "Detected '100% of traders' / 'all traders' phrasing. Avoid inferring "
                        "universal trader agreement from market-level aggregates or binary 0/1 indicators."
                    ),
                    excerpt=bounded_excerpt(sentence, m_all.start(), m_all.end()),
                )
            )
            break
        if unit_kind != "market":
            m_tr = _POOLED_TRADERS_RE.search(sentence)
            if m_tr:
                warnings.append(
                    ReviewerWarning(
                        code="mfi_pooled_trader_phrasing",
                        category="statistical_phrasing",
                        rule_id="MFI-2.2",
                        message=(
                            "Detected pooled 'X% of traders' wording on a multi-market section. "
                            "Phrase as an average of surveyed traders per assessed market "
                            "(e.g., 'across assessed markets, an average of X% of surveyed traders per market')."
                        ),
                        excerpt=bounded_excerpt(sentence, m_tr.start(), m_tr.end()),
                    )
                )
                break

    # 4. Food Quality /10-vs-count conflation & food-safety overclaims (MFI-2.4(a))
    check_quality = (
        unit_kind in {"market", "executive_summary"}
        or (unit_kind == "dimension" and "quality" in unit_title.lower())
    )
    if check_quality:
        for sentence in sentences:
            m_safe = _QUALITY_SAFETY_OVERCLAIM_RE.search(sentence)
            if m_safe:
                warnings.append(
                    ReviewerWarning(
                        code="mfi_food_quality_overclaim",
                        category="dimension_semantics",
                        rule_id="MFI-2.4",
                        message=(
                            "Detected Food Quality contamination/licensing overclaim. "
                            "MFI Food Quality measures observable market hygiene/infrastructure "
                            "conditions, not laboratory food contamination or guaranteed safety."
                        ),
                        excerpt=bounded_excerpt(sentence, m_safe.start(), m_safe.end()),
                    )
                )
                break
            if _QUALITY_SCORE_CONTEXT_RE.search(sentence):
                for m_frac in _QUALITY_FRACTION_RE.finditer(sentence):
                    if int(m_frac.group("denom")) != 10:
                        warnings.append(
                            ReviewerWarning(
                                code="mfi_food_quality_scale_conflation",
                                category="dimension_semantics",
                                rule_id="MFI-2.4",
                                message=(
                                    "Detected a non-/10 fraction alongside Food Quality score terms. "
                                    "Verify you are not conflating the raw satisfied-conditions count "
                                    "out of QualityMaximum with the normalized 0–10 Food Quality score."
                                ),
                                excerpt=bounded_excerpt(sentence, m_frac.start(), m_frac.end()),
                            )
                        )
                        break

    # 5. Prompt-restriction & internal-identifier leakage (MFI-4.5)
    for sentence in sentences:
        m_leak = _PROMPT_LEAK_RE.search(sentence)
        if m_leak:
            warnings.append(
                ReviewerWarning(
                    code="mfi_prompt_restriction_leak",
                    category="internal_leakage",
                    rule_id="MFI-4.5",
                    message=(
                        "Detected internal field name or meta-policy phrasing. "
                        "Remove system/prompt references and internal schema identifiers from reader prose."
                    ),
                    excerpt=bounded_excerpt(sentence, m_leak.start(), m_leak.end()),
                )
            )
            break

    return deduplicate_warnings(warnings)
