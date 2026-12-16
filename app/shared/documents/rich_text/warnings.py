"""Shared Tier-2 reviewer warning schema and pure CanonicalDocument AST scanners.

Pure, zero-I/O, service-agnostic module used by HITL drafters for:
- Non-blocking deterministic reviewer warnings (MFI-7.3, MB-7.3)
- Structural placeholder & AST leaf scanning (MB-7.2)
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from typing import Annotated, Literal

from pydantic import Field

from app.shared.documents.rich_text.codec import report_blocks
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    ListBlock,
    ListItem,
    Text,
)
from app.shared.types import Record

_WarningCode = Annotated[str, Field(min_length=1, max_length=120)]
_WarningCategory = Annotated[str, Field(min_length=1, max_length=80)]
_WarningRuleId = Annotated[str, Field(min_length=1, max_length=40)]
_WarningMessage = Annotated[str, Field(min_length=1, max_length=2000)]


class ReviewerWarning(Record):
    """Non-blocking deterministic advisory warning surfaced beside a HITL review unit."""

    code: _WarningCode
    category: _WarningCategory
    rule_id: _WarningRuleId
    severity: Literal["warning", "info"] = "warning"
    message: _WarningMessage
    excerpt: str | None = Field(default=None, max_length=160)


INSERT_GRAPH_RE = re.compile(r"\[\s*INSERT\s+GRAPH\b[^\]]*\]?", re.IGNORECASE)
RAW_CITATION_MARKER_RE = re.compile(
    r"\[S[1-9][0-9]*\]|\[\s*@source:[^\]]*\]?",
    re.IGNORECASE,
)

# Unrendered Markdown delimiters inside Text leaves (avoiding false positives on normal punctuation).
_RAW_MARKDOWN_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\*\*[^\s*][^*\n]{0,120}?\*\*"),  # **bold**
    re.compile(r"__[^\s_][^_\n]{0,120}?__"),  # __bold__
    re.compile(r"(?:^|\n)\s*#{1,6}\s+\S"),  # ## Heading inside text run
    re.compile(r"```"),  # fenced code block
    re.compile(r"(?:^|\n)\s*\|(?:\s*:?-{3,}:?\s*\|)+"),  # Markdown table separator
    re.compile(r"\[[^\]\n]{1,120}\]\(\s*https?://[^)\s]+\s*\)"),  # [label](https://...)
    re.compile(r"(?:^|\n)\s*[-*]\s+\*\*[^*\n]+\*\*"),  # raw bullet + bold inside paragraph
)

_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+(?=[A-ZÀ-ÖØ-Þ0-9«\"(\[])")


def bounded_excerpt(
    text: str,
    start: int,
    end: int,
    *,
    radius: int = 35,
    max_len: int = 120,
) -> str:
    """Return a clean single-line excerpt around [start, end) bounded to max_len chars."""
    lo = max(0, start - radius)
    hi = min(len(text), end + radius)
    snippet = " ".join(text[lo:hi].split())
    if lo > 0:
        snippet = "..." + snippet
    if hi < len(text):
        snippet = snippet + "..."
    if len(snippet) > max_len:
        snippet = snippet[: max_len - 3].rstrip() + "..."
    return snippet


def iter_text_leaves(document: CanonicalDocument) -> Iterator[str]:
    """Yield every Text.text leaf in document order, skipping structured Citation atoms."""
    for block in report_blocks(document):
        for part in block.content:
            if isinstance(part, Text):
                yield part.text


def iter_block_plain_texts(document: CanonicalDocument) -> Iterator[str]:
    """Yield concatenated Text runs per block (replacing Citation atoms with a space)."""
    for block in report_blocks(document):
        parts: list[str] = []
        for item in block.content:
            if isinstance(item, Text):
                parts.append(item.text)
            else:
                parts.append(" ")
        combined = "".join(parts)
        if combined.strip():
            yield combined


def iter_sentences(document: CanonicalDocument) -> Iterator[str]:
    """Yield sentence-like segments across all blocks without breaking on decimal numbers."""
    for block_text in iter_block_plain_texts(document):
        for piece in _SENTENCE_SPLIT_RE.split(block_text.strip()):
            cleaned = piece.strip()
            if cleaned:
                yield cleaned


def find_insert_graph_tokens(document: CanonicalDocument) -> tuple[str, ...]:
    """Return matched raw [INSERT GRAPH: ...] placeholder tokens inside Text leaves."""
    matches: list[str] = []
    seen_tokens: set[str] = set()
    for block_text in iter_block_plain_texts(document):
        for match in INSERT_GRAPH_RE.finditer(block_text):
            token = " ".join(match.group(0).split())
            if not token or token in seen_tokens:
                continue
            seen_tokens.add(token)
            matches.append(token[:120])
    return tuple(matches)


def find_raw_citation_markers(document: CanonicalDocument) -> tuple[str, ...]:
    """Return literal [S#] or [@source:...] tokens appearing inside Text leaves."""
    matches: list[str] = []
    seen_tokens: set[str] = set()
    for block_text in iter_block_plain_texts(document):
        for match in RAW_CITATION_MARKER_RE.finditer(block_text):
            token = " ".join(match.group(0).split())
            if not token or token in seen_tokens:
                continue
            seen_tokens.add(token)
            matches.append(token[:120])
    return tuple(matches)


def find_raw_markdown_delimiters(document: CanonicalDocument) -> tuple[str, ...]:
    """Return excerpts of unrendered Markdown syntax found inside Text leaves."""
    matches: list[str] = []
    seen_tokens: set[str] = set()
    for block_text in iter_block_plain_texts(document):
        for pattern in _RAW_MARKDOWN_PATTERNS:
            for match in pattern.finditer(block_text):
                token = " ".join(match.group(0).split())
                if not token or token in seen_tokens:
                    continue
                seen_tokens.add(token)
                matches.append(token[:120])
    return tuple(matches)


def _item_has_visible_text(item: ListItem) -> bool:
    return any(isinstance(part, Text) and part.text.strip() for part in item.content)


def _count_empty_parent_items(block: ListBlock) -> int:
    count = 0
    for item in block.items:
        if item.children and not _item_has_visible_text(item):
            count += 1
        for child in item.children:
            count += _count_empty_parent_items(child)
    return count


def find_empty_parent_list_items(document: CanonicalDocument) -> int:
    """Count ListItem nodes whose own text is empty while wrapping nested child lists."""
    return sum(
        _count_empty_parent_items(block)
        for block in document.blocks
        if isinstance(block, ListBlock)
    )


def deduplicate_warnings(
    warnings: Sequence[ReviewerWarning],
) -> tuple[ReviewerWarning, ...]:
    """Preserve order while removing duplicate (code, excerpt/message) warning entries."""
    seen: set[tuple[str, str]] = set()
    result: list[ReviewerWarning] = []
    for warning in warnings:
        key = (warning.code, warning.excerpt or warning.message)
        if key in seen:
            continue
        seen.add(key)
        result.append(warning)
    return tuple(result)
