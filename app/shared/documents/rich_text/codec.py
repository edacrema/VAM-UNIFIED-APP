"""Lossless supported rich text → normalized JSON, prompt projections and report blocks."""

import hashlib
import json
import re
from typing import Literal
from uuid import UUID

from pydantic import Field

from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Heading,
    Inline,
    ListBlock,
    SourceCitation,
    Text,
)
from app.shared.types import Record


class RichReportBlock(Record):
    kind: Literal["paragraph", "heading", "list_item"]
    content: tuple[Inline, ...]
    heading_level: Literal[2, 3] | None = None
    list_id: int | None = None
    ordered: bool = False
    list_start: int = 1
    list_depth: int = Field(default=0, ge=0, le=2)
    item_number: int | None = None


def normalize(document: CanonicalDocument) -> CanonicalDocument:
    """Merge equivalent adjacent text runs. Never trim/rewrite user wording or Unicode."""

    def runs(content):
        result = []
        for part in content:
            if isinstance(part, Text):
                part = part.model_copy(update={"marks": tuple(sorted(part.marks))})
                if (
                    result
                    and isinstance(result[-1], Text)
                    and (result[-1].marks, result[-1].href) == (part.marks, part.href)
                ):
                    result[-1] = result[-1].model_copy(update={"text": result[-1].text + part.text})
                    continue
            result.append(part)
        return tuple(result)

    def block(value):
        if isinstance(value, ListBlock):
            return value.model_copy(
                update={
                    "items": tuple(
                        i.model_copy(
                            update={
                                "content": runs(i.content),
                                "children": tuple(block(c) for c in i.children),
                            }
                        )
                        for i in value.items
                    )
                }
            )
        return value.model_copy(update={"content": runs(value.content)})

    return CanonicalDocument(blocks=tuple(block(b) for b in document.blocks))


def canonical_json(document: CanonicalDocument) -> str:
    return json.dumps(
        normalize(document).model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def content_hash(document: CanonicalDocument) -> str:
    return hashlib.sha256(canonical_json(document).encode("utf-8")).hexdigest()


def report_blocks(document: CanonicalDocument) -> tuple[RichReportBlock, ...]:
    output = []
    list_counter = 0

    def emit(block, depth=0):
        nonlocal list_counter
        if isinstance(block, ListBlock):
            list_counter += 1
            identity = list_counter
            for index, item in enumerate(block.items, block.start):
                output.append(
                    RichReportBlock(
                        kind="list_item",
                        content=item.content,
                        list_id=identity,
                        ordered=block.ordered,
                        list_start=block.start,
                        list_depth=depth,
                        item_number=index,
                    )
                )
                for child in item.children:
                    emit(child, depth + 1)
        else:
            output.append(
                RichReportBlock(
                    kind="heading" if isinstance(block, Heading) else "paragraph",
                    content=block.content,
                    heading_level=block.level if isinstance(block, Heading) else None,
                )
            )

    for block in normalize(document).blocks:
        emit(block)
    return tuple(output)


def source_ids(document: CanonicalDocument) -> frozenset[UUID]:
    return frozenset(
        part.source_id
        for block in report_blocks(document)
        for part in block.content
        if isinstance(part, Citation)
    )


def validate_citations(document: CanonicalDocument, sources: tuple[SourceCitation, ...]) -> None:
    ids = [s.source_id for s in sources]
    labels = [s.label for s in sources]
    if len(ids) != len(set(ids)) or len(labels) != len(set(labels)):
        raise ValueError("Source IDs and citation labels must be unique")
    if source_ids(document) - set(ids):
        raise ValueError("Document contains a citation outside the frozen evidence version")


def _escape(text: str) -> str:
    return re.sub(r"([\\`*_[\]{}<>#|!])", r"\\\1", text)


def projections(document: CanonicalDocument) -> tuple[str, str]:
    plain, markdown = [], []
    for block in report_blocks(document):
        p, md = "", ""
        for item in block.content:
            if isinstance(item, Citation):
                marker = f"[@source:{item.source_id}]"
                p += marker
                md += marker
            else:
                p += item.text
                text = _escape(item.text)
                if "bold" in item.marks:
                    text = f"**{text}**"
                if "italic" in item.marks:
                    text = f"*{text}*"
                if item.href:
                    # Angle-bracket destination preserves parentheses in valid URLs.
                    text = f"[{text}](<{item.href}>)"
                md += text
        if block.kind == "heading":
            md = "#" * block.heading_level + " " + md
        if block.kind == "list_item":
            prefix = "  " * block.list_depth + (f"{block.item_number}. " if block.ordered else "- ")
            p, md = prefix + p, prefix + md
        plain.append(p)
        markdown.append(md)
    return "\n\n".join(plain), "\n\n".join(markdown)


def has_prose(document: CanonicalDocument) -> bool:
    return any(
        isinstance(i, Text) and i.text.strip() for b in report_blocks(document) for i in b.content
    )
