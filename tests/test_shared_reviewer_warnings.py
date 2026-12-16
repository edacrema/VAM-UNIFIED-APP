"""Unit tests for shared Tier-2 reviewer warning schema and pure AST scanners (Phase 0)."""

from __future__ import annotations

from uuid import UUID

from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    ListBlock,
    ListItem,
    Paragraph,
    Text,
)
from app.shared.documents.rich_text.warnings import (
    ReviewerWarning,
    deduplicate_warnings,
    find_empty_parent_list_items,
    find_insert_graph_tokens,
    find_raw_citation_markers,
    find_raw_markdown_delimiters,
    iter_block_plain_texts,
    iter_sentences,
    iter_text_leaves,
)

_SRC_1 = UUID("10000000-0000-4000-8000-000000000001")


def test_structured_citation_atoms_are_not_flagged_as_raw_markers() -> None:
    doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(text="Prices rose by 12.5% in May "),
                    Citation(source_id=_SRC_1),
                    Text(text="."),
                )
            ),
        )
    )
    assert find_raw_citation_markers(doc) == ()
    assert find_insert_graph_tokens(doc) == ()
    assert find_raw_markdown_delimiters(doc) == ()
    assert list(iter_text_leaves(doc)) == ["Prices rose by 12.5% in May ", "."]


def test_detects_raw_citation_markers_and_insert_graph_placeholders() -> None:
    doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(text="Prices increased [S1] and [@source:10000000] "),
                    Text(text="[INSERT GRAPH: food_basket_trend_primary]"),
                )
            ),
        )
    )
    raw_cites = find_raw_citation_markers(doc)
    assert len(raw_cites) >= 1
    assert any("[S1]" in item for item in raw_cites)
    assert any("@source:" in item for item in raw_cites)

    graph_tokens = find_insert_graph_tokens(doc)
    assert len(graph_tokens) == 1
    assert "INSERT GRAPH" in graph_tokens[0]


def test_detects_raw_markdown_without_false_positives_on_normal_prose() -> None:
    clean_doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(
                        text=(
                            "Scores ranged from 4.5 to 6.2/10 (-1.4% MoM) across 12-15 markets, "
                            "while fuel rose 2.5%."
                        )
                    ),
                )
            ),
        )
    )
    assert find_raw_markdown_delimiters(clean_doc) == ()

    md_doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(text="## Overview\n**Key finding**: see [report](https://example.org)"),
                )
            ),
        )
    )
    found = find_raw_markdown_delimiters(md_doc)
    assert len(found) >= 3


def test_detects_empty_parent_list_item_mb012() -> None:
    nested_good = CanonicalDocument(
        blocks=(
            ListBlock(
                ordered=False,
                items=(
                    ListItem(
                        content=(Text(text="Parent finding"),),
                        children=(
                            ListBlock(
                                ordered=False,
                                items=(ListItem(content=(Text(text="Sub-point"),)),),
                            ),
                        ),
                    ),
                ),
            ),
        )
    )
    assert find_empty_parent_list_items(nested_good) == 0

    nested_empty_parent = CanonicalDocument(
        blocks=(
            ListBlock(
                ordered=False,
                items=(
                    ListItem(
                        content=(),
                        children=(
                            ListBlock(
                                ordered=False,
                                items=(
                                    ListItem(content=(Text(text="Child 1"),)),
                                    ListItem(content=(Text(text="Child 2"),)),
                                ),
                            ),
                        ),
                    ),
                ),
            ),
        )
    )
    assert find_empty_parent_list_items(nested_empty_parent) == 1


def test_iter_block_plain_texts_merges_split_marks_and_sentences_keep_decimals() -> None:
    doc = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(text="Consider "),
                    Text(text="cash", marks=("bold",)),
                    Text(text=" transfer modality. Score was 6.25/10 across 4 markets."),
                )
            ),
        )
    )
    blocks = list(iter_block_plain_texts(doc))
    assert blocks == ["Consider cash transfer modality. Score was 6.25/10 across 4 markets."]
    sentences = list(iter_sentences(doc))
    assert sentences == [
        "Consider cash transfer modality.",
        "Score was 6.25/10 across 4 markets.",
    ]


def test_reviewer_warning_schema_and_deduplication() -> None:
    w1 = ReviewerWarning(
        code="mfi_modality_verdict",
        category="modality",
        rule_id="MFI-4.1",
        message="Avoid CBT modality verdict.",
        excerpt="cash transfer modality",
    )
    w2 = ReviewerWarning(
        code="mfi_modality_verdict",
        category="modality",
        rule_id="MFI-4.1",
        message="Avoid CBT modality verdict.",
        excerpt="cash transfer modality",
    )
    w3 = ReviewerWarning(
        code="mfi_prompt_leak",
        category="formatting",
        rule_id="MFI-4.5",
        severity="info",
        message="Remove internal rule phrasing.",
    )
    assert deduplicate_warnings([w1, w2, w3]) == (w1, w3)
