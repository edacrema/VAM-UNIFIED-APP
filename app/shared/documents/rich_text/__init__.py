"""Canonical rich text, projections, reviewer warnings and DOCX primitives."""

from app.shared.documents.rich_text.warnings import (
    INSERT_GRAPH_RE,
    RAW_CITATION_MARKER_RE,
    ReviewerWarning,
    bounded_excerpt,
    deduplicate_warnings,
    find_empty_parent_list_items,
    find_insert_graph_tokens,
    find_raw_citation_markers,
    find_raw_markdown_delimiters,
    iter_block_plain_texts,
    iter_sentences,
    iter_text_leaves,
)

__all__ = [
    "INSERT_GRAPH_RE",
    "RAW_CITATION_MARKER_RE",
    "ReviewerWarning",
    "bounded_excerpt",
    "deduplicate_warnings",
    "find_empty_parent_list_items",
    "find_insert_graph_tokens",
    "find_raw_citation_markers",
    "find_raw_markdown_delimiters",
    "iter_block_plain_texts",
    "iter_sentences",
    "iter_text_leaves",
]
