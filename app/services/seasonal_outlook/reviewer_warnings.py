"""Tier-2 non-blocking deterministic semantic reviewer warnings for Seasonal Outlook Drafter 2.0.

Strictly advisory (SO-7.3):
- Never blocks human `confirm_unit` or `assemble`.
- Never mutates analyst or model prose.
- Never enters LLM prompt payloads or `TextRevision` content hashes.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any
from uuid import UUID

from app.services.seasonal_outlook import schemas as s
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Heading,
    Inline,
    ListBlock,
    Paragraph,
    Text,
)
from app.shared.documents.rich_text.warnings import (
    ReviewerWarning,
    bounded_excerpt,
    deduplicate_warnings,
    find_raw_citation_markers,
    find_raw_markdown_delimiters,
    iter_block_plain_texts,
)

_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+(?=[A-ZÀ-ÖØ-Þ0-9«\"(\[])")

# 1. Mixed-map observed phrasing (SO-4.2)
_MIXED_OBSERVED_RE = re.compile(
    r"\b(observed|recorded|received|verified\s+historical)\b",
    re.IGNORECASE,
)
_MIXED_QUALIFIED_CONTEXT_RE = re.compile(
    r"(?:observed[- ]plus[- ]forecast|observations?\s*(?:\+|plus|and)\s*forecasts?|"
    r"obs\s*\+\s*forecast|mixed\s+observed|combines?\s+observed\s+and\s+forecast)",
    re.IGNORECASE,
)

# 2. Probabilistic determinism / raw physical amount slips (SO-4.1)
_PROB_DETERMINISM_RE = re.compile(
    r"\b("
    r"will\s+(?:bring|cause|deliver|produce|experience|result\s+in)|"
    r"expected\s+normal\s+totals?|"
    r"guaranteed\s+recovery|"
    r"50\s*%\s+chance\s+of\s+near[- ]normal"
    r")\b",
    re.IGNORECASE,
)
_RAW_PHYSICAL_AMOUNT_RE = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:mm|millimetres?|millimeters?|°\s*c|degrees?\s+celsius)\b",
    re.IGNORECASE,
)

# 3. Unsupplied external macro-drivers & food-security impacts (SO-5.1 / SO-5.2 / SO-5.3)
_EXTERNAL_CONCEPT_GROUPS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("ENSO / El Niño / La Niña", re.compile(r"\b(?:enso|el\s+ni[nñ]o|la\s+ni[nñ]a|roni)\b", re.IGNORECASE)),
    ("IOD / Indian Ocean Dipole", re.compile(r"\b(?:iod|indian\s+ocean\s+dipole)\b", re.IGNORECASE)),
    ("Regional Climate Outlook Forum", re.compile(r"\b(?:rcof|ghacof|sarcof|presass|presagg|cariCOF|medcof)\b", re.IGNORECASE)),
    ("Hydrology / G-REALM / GloFAS", re.compile(r"\b(?:g-realm|glofas|reservoir\s+levels?|snowpack)\b", re.IGNORECASE)),
    ("Tropical cyclone", re.compile(r"\b(?:tropical\s+cyclones?|hurricanes?|typhoons?)\b", re.IGNORECASE)),
    ("IPC / OCHA / FEWS NET / GEOGLAM", re.compile(r"\b(?:ipc(?:\s+phase)?|ocha|fews\s*net|geoglam)\b", re.IGNORECASE)),
    (
        "Unverified crop/food-security impacts",
        re.compile(
            r"\b(?:harvest\s+loss(?:es)?|crop\s+failure|million\s+(?:people\s+)?affected|"
            r"food\s+insecur\w*|famine|displaced\s+populations?)\b",
            re.IGNORECASE,
        ),
    ),
)
_ABSENCE_CAVEAT_RE = re.compile(
    r"\b(?:no|without|absent|missing|not\s+supplied|not\s+provided|unavailable|lack\s+of)\b",
    re.IGNORECASE,
)

# 4. CBT / modality / operational assistance recommendations (SO-5.4)
_CBT_OPERATIONAL_RE = re.compile(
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
    r"food\s+ration\w*|"
    r"beneficiary\s+(?:caseload|targeting)|"
    r"preposition(?:ing)?|"
    r"funding\s+appeal\w*|"
    r"humanitarian\s+response\s+plan|"
    r"scale\s+up\s+assistance|"
    r"recommend(?:s|ed|ing)?\s+(?:cash|vouchers?|in[- ]kind|distributions?)"
    r")\b",
    re.IGNORECASE,
)

# 5. Out-of-scope geography & excluded cycles (SO-4.3)
_EXCLUSION_PHRASE_RE = re.compile(
    r"\b(?:exclud(?:es?|ing|ed)|outside\s+(?:the\s+)?scope|not\s+covered|not\s+included|beyond\s+scope)\b",
    re.IGNORECASE,
)

# 6. Raw internal alias or schema-token leaks (SO-6.1 / SO-7.3)
_INTERNAL_TOKEN_RE = re.compile(
    r"\b(?:e\d{3}|f\d{2}|r\d{3}|report\s*=\s*null|inability_reason|season_ids|product_kind|evidence_ids|source_id)\b",
    re.IGNORECASE,
)


def _inline_text(inlines: tuple[Inline, ...]) -> str:
    return "".join(item.text for item in inlines if isinstance(item, Text)).strip()


def _inline_citations(inlines: tuple[Inline, ...]) -> set[UUID]:
    return {item.source_id for item in inlines if isinstance(item, Citation)}


def _list_plain_text(block: ListBlock) -> str:
    parts: list[str] = []
    for item in block.items:
        txt = _inline_text(item.content)
        if txt:
            parts.append(txt)
        for child in item.children:
            nested = _list_plain_text(child)
            if nested:
                parts.append(nested)
    return " ".join(parts)


def _list_citations(block: ListBlock) -> set[UUID]:
    found: set[UUID] = set()
    for item in block.items:
        found.update(_inline_citations(item.content))
        for child in item.children:
            found.update(_list_citations(child))
    return found


def _factual_blocks(document: CanonicalDocument) -> list[tuple[str, set[UUID]]]:
    """Return `(plain_text, cited_source_ids)` for all factual blocks before `### Limitations`."""
    blocks: list[tuple[str, set[UUID]]] = []
    for block in document.blocks:
        if isinstance(block, Heading) and block.level == 3:
            if _inline_text(block.content).lower().startswith("limitation"):
                break
        if isinstance(block, (Heading, Paragraph)):
            txt = _inline_text(block.content)
            if txt:
                blocks.append((txt, _inline_citations(block.content)))
        elif isinstance(block, ListBlock):
            txt = _list_plain_text(block)
            if txt:
                blocks.append((txt, _list_citations(block)))
    return blocks


def _split_sentences(text: str) -> list[str]:
    return [piece.strip() for piece in _SENTENCE_SPLIT_RE.split(text.strip()) if piece.strip()]


def _is_probabilistic_detail(detail: s.SignalCitationDetail) -> bool:
    metric_lower = (detail.metric or "").lower()
    return any(
        token in metric_lower
        for token in ("prob", "median", "tercile", "exceedance", "likelihood")
    )


def detect_seasonal_reviewer_warnings(
    document: CanonicalDocument | None,
    *,
    manifest: s.EvidenceManifest,
    region_id: str,
    calendar: Sequence[dict[str, Any]],
    session_notes: str = "",
    figure_notes: Sequence[str] = (),
) -> tuple[ReviewerWarning, ...]:
    """Compute non-blocking Tier-2 reviewer advisory warnings for a Seasonal Outlook unit."""
    if document is None:
        return ()

    warnings: list[ReviewerWarning] = []
    detail_by_uuid = {d.source_id: d for d in manifest.signal_details}
    factual_blocks = _factual_blocks(document)
    factual_sentences = [
        sent for block_text, _ in factual_blocks for sent in _split_sentences(block_text)
    ]

    # Normalized provenance corpus (SO-5.3 notes awareness + extracted evidence)
    provenance_parts: list[str] = []
    if session_notes.strip():
        provenance_parts.append(session_notes)
    provenance_parts.extend(note for note in figure_notes if note and note.strip())
    for detail in manifest.signal_details:
        provenance_parts.extend(
            part
            for part in (
                detail.geography,
                detail.signal,
                detail.period_as_read,
                *detail.limitations,
            )
            if part
        )
    provenance_corpus = "\n".join(provenance_parts)

    # 1. Mixed-map observed phrasing (SO-4.2)
    for block_text, cited_ids in factual_blocks:
        cited_details = [detail_by_uuid[uid] for uid in cited_ids if uid in detail_by_uuid]
        has_mixed = any(d.product_kind == "mixed" for d in cited_details)
        has_observed = any(d.product_kind == "observed" for d in cited_details)
        if not (has_mixed and not has_observed):
            continue
        if _MIXED_QUALIFIED_CONTEXT_RE.search(block_text):
            continue
        match = _MIXED_OBSERVED_RE.search(block_text)
        if match:
            warnings.append(
                ReviewerWarning(
                    code="so_mixed_map_observed_wording",
                    category="product_status",
                    rule_id="SO-4.2",
                    message=(
                        "Block cites mixed (observed-plus-forecast) map(s) without an observed map "
                        "but uses purely retrospective wording ('observed'/'recorded'/'received'). "
                        "Frame the interval explicitly as combined observed-plus-forecast."
                    ),
                    excerpt=bounded_excerpt(block_text, match.start(), match.end()),
                )
            )
            break

    # 2. Probabilistic determinism or raw physical amounts (SO-4.1)
    for block_text, cited_ids in factual_blocks:
        cited_details = [detail_by_uuid[uid] for uid in cited_ids if uid in detail_by_uuid]
        if not cited_details or not all(_is_probabilistic_detail(d) for d in cited_details):
            continue
        m_det = _PROB_DETERMINISM_RE.search(block_text)
        if m_det:
            warnings.append(
                ReviewerWarning(
                    code="so_probabilistic_determinism_or_amount",
                    category="probabilistic_wording",
                    rule_id="SO-4.1",
                    message=(
                        "Detected deterministic or near-normal certainty wording on a block backed "
                        "only by exceedance-probability forecasts. Use calibrated qualitative "
                        "probability wording ('favours', 'higher likelihood', 'no clear signal')."
                    ),
                    excerpt=bounded_excerpt(block_text, m_det.start(), m_det.end()),
                )
            )
            break
        m_amt = _RAW_PHYSICAL_AMOUNT_RE.search(block_text)
        if m_amt:
            token_norm = " ".join(m_amt.group(0).lower().split())
            backed = any(
                token_norm in " ".join(f"{d.magnitude_as_read or ''} {d.units or ''}".lower().split())
                for d in cited_details
            )
            if not backed:
                warnings.append(
                    ReviewerWarning(
                        code="so_probabilistic_determinism_or_amount",
                        category="probabilistic_wording",
                        rule_id="SO-4.1",
                        message=(
                            "Detected physical rainfall/temperature amounts (mm or °C) on a block "
                            "backed solely by exceedance-probability maps. Never convert probability "
                            "classes into physical rainfall or temperature amounts."
                        ),
                        excerpt=bounded_excerpt(block_text, m_amt.start(), m_amt.end()),
                    )
                )
                break

    # 3. Unsupplied external macro-drivers & food-security impacts (SO-5.1 / SO-5.2 / SO-5.3)
    for sentence in factual_sentences:
        if _ABSENCE_CAVEAT_RE.search(sentence):
            # Check carefully per concept below if not simply stating absence
            pass
        for concept_label, pattern in _EXTERNAL_CONCEPT_GROUPS:
            match = pattern.search(sentence)
            if not match:
                continue
            if pattern.search(provenance_corpus):
                continue
            # Suppress explicit absence caveats immediately preceding the matched term
            window_before = sentence[max(0, match.start() - 40) : match.start()]
            if _ABSENCE_CAVEAT_RE.search(window_before):
                continue
            warnings.append(
                ReviewerWarning(
                    code="so_unsupplied_external_context",
                    category="external_context",
                    rule_id="SO-5.2",
                    message=(
                        f"Detected external driver/impact reference ({concept_label}) that does not "
                        "appear in frozen map evidence or analyst-supplied notes. Verify provenance "
                        "or add the verified context to analyst notes with clear attribution."
                    ),
                    excerpt=bounded_excerpt(sentence, match.start(), match.end()),
                )
            )
            break

    # 4. CBT / modality & operational recommendations (SO-5.4)
    for sentence in factual_sentences:
        m_cbt = _CBT_OPERATIONAL_RE.search(sentence)
        if m_cbt:
            warnings.append(
                ReviewerWarning(
                    code="so_cbt_or_operational_recommendation",
                    category="diagnostic_scope",
                    rule_id="SO-5.4",
                    message=(
                        "Detected CBT/modality or operational assistance recommendation language. "
                        "Seasonal Outlooks are strictly diagnostic agrometeorological reports and "
                        "must not recommend transfers, modalities, rations, targeting, or appeals."
                    ),
                    excerpt=bounded_excerpt(sentence, m_cbt.start(), m_cbt.end()),
                )
            )
            break

    # 5. Out-of-scope geography & excluded cycles (SO-4.3 — live calendar driven)
    modes_by_season = {
        str(entry.get("season_id")): str(entry.get("mode"))
        for entry in calendar
        if entry.get("season_id")
    }
    scope_checks: list[tuple[str, re.Pattern[str], bool]] = []
    if region_id == "eastern_africa_yemen":
        scope_checks.append(
            (
                "AFY excludes Horn of Africa, Short Rains, Kenya, and Somalia",
                re.compile(r"\b(?:horn\s+of\s+africa|short\s+rains|kenya|somalia)\b", re.IGNORECASE),
                False,
            )
        )
    elif region_id == "eastern_africa":
        scope_checks.append(
            (
                "AFE excludes Horn of Africa, Short Rains, Kenya, Somalia, and Yemen",
                re.compile(
                    r"\b(?:horn\s+of\s+africa|short\s+rains|kenya|somalia|yemen)\b",
                    re.IGNORECASE,
                ),
                False,
            )
        )
    elif region_id == "latin_america_caribbean":
        if modes_by_season.get("south_america_southern") == "excluded":
            scope_checks.append(
                (
                    "Southern South America cycle is excluded for this cutoff month",
                    re.compile(
                        r"\b(?:southern\s+south\s+america|argentina|uruguay|paraguay|chile|bolivia)\b",
                        re.IGNORECASE,
                    ),
                    False,
                )
            )
        scope_checks.append(
            (
                "Uncolored LAC neighbor not present in extracted evidence",
                re.compile(r"\b(?:mexico|brazil|peru)\b", re.IGNORECASE),
                True,
            )
        )
    elif region_id == "horn_of_africa":
        if modes_by_season.get("long_rains_belg") == "excluded":
            scope_checks.append(
                (
                    "Long Rains / Belg cycle is excluded for this cutoff month",
                    re.compile(r"\b(?:long\s+rains|belg)\b", re.IGNORECASE),
                    False,
                )
            )
        if modes_by_season.get("short_rains") == "excluded":
            scope_checks.append(
                (
                    "Short Rains cycle is excluded for this cutoff month",
                    re.compile(r"\bshort\s+rains\b", re.IGNORECASE),
                    False,
                )
            )
    elif region_id == "mena":
        scope_checks.append(
            (
                "Unmasked neighbor outside BCN colored footprint",
                re.compile(r"\b(?:morocco|israel|iran)\b", re.IGNORECASE),
                True,
            )
        )
    elif region_id == "south_southeast_asia":
        scope_checks.append(
            (
                "Out-of-scope DPRK inset outside ASE editorial scope",
                re.compile(
                    r"\b(?:dprk|north\s+korea|democratic\s+people'?s\s+republic\s+of\s+korea)\b",
                    re.IGNORECASE,
                ),
                True,
            )
        )

    for sentence in factual_sentences:
        if _EXCLUSION_PHRASE_RE.search(sentence):
            continue
        emitted_scope = False
        for desc, pattern, allow_if_in_provenance in scope_checks:
            m_geo = pattern.search(sentence)
            if not m_geo:
                continue
            if allow_if_in_provenance and pattern.search(provenance_corpus):
                continue
            warnings.append(
                ReviewerWarning(
                    code="so_out_of_scope_geography_leak",
                    category="geographic_scope",
                    rule_id="SO-4.3",
                    message=(
                        f"Possible out-of-scope geography or excluded cycle reference ({desc}). "
                        "Confirm this mention belongs in scope or move any scope clarification to Limitations."
                    ),
                    excerpt=bounded_excerpt(sentence, m_geo.start(), m_geo.end()),
                )
            )
            emitted_scope = True
            break
        if emitted_scope:
            break

    # 6. Raw internal aliases, literal citation markers, or unrendered Markdown (SO-6.1 / SO-7.3)
    raw_markers = find_raw_citation_markers(document)
    if raw_markers:
        warnings.append(
            ReviewerWarning(
                code="so_raw_alias_or_markup_leak",
                category="markup_and_citations",
                rule_id="SO-6.1",
                message=(
                    "Detected literal citation syntax in prose. Replace raw [S#] or [@source:...] "
                    "text with structured citations from the Map signals panel."
                ),
                excerpt=raw_markers[0],
            )
        )
    raw_markdown = find_raw_markdown_delimiters(document)
    if raw_markdown:
        warnings.append(
            ReviewerWarning(
                code="so_raw_alias_or_markup_leak",
                category="markup_and_citations",
                rule_id="SO-6.1",
                message=(
                    "Detected raw Markdown delimiters inside rich text. Format headings, lists, or "
                    "emphasis via editor controls rather than literal **, ##, or backticks."
                ),
                excerpt=raw_markdown[0],
            )
        )
    for block_text in iter_block_plain_texts(document):
        m_tok = _INTERNAL_TOKEN_RE.search(block_text)
        if m_tok:
            warnings.append(
                ReviewerWarning(
                    code="so_raw_alias_or_markup_leak",
                    category="markup_and_citations",
                    rule_id="SO-6.1",
                    message=(
                        "Detected internal alias or schema token in reader prose (e.g. e001, f01, "
                        "season_ids). Remove internal identifiers from reader-facing text."
                    ),
                    excerpt=bounded_excerpt(block_text, m_tok.start(), m_tok.end()),
                )
            )
            break

    # Option 6A info advisory: warn when a cited signal has product_kind == "unknown"
    all_factual_cites = {uid for _, cites in factual_blocks for uid in cites}
    unknown_cited = [
        detail_by_uuid[uid]
        for uid in all_factual_cites
        if uid in detail_by_uuid and detail_by_uuid[uid].product_kind == "unknown"
    ]
    if unknown_cited:
        labels = ", ".join(sorted({d.label for d in unknown_cited}))
        warnings.append(
            ReviewerWarning(
                code="so_unknown_product_kind_cited",
                category="product_status",
                rule_id="SO-6.3",
                severity="info",
                message=(
                    f"Cited map signal(s) ({labels}) have product_kind='unknown'. "
                    "Verify whether the underlying map is observed, forecast, or mixed before confirming."
                ),
                excerpt=labels[:120],
            )
        )

    return deduplicate_warnings(warnings)
