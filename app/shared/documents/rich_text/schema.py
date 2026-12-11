"""Canonical rich text v1: data only, never arbitrary HTML."""

from datetime import date
from typing import Annotated, Literal
from urllib.parse import urlsplit
from uuid import UUID

from pydantic import AfterValidator, Field, field_validator, model_validator

from app.shared.types import Record


def safe_url(value: str) -> str:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or any(ord(c) < 32 or c.isspace() for c in value)
    ):
        raise ValueError("Links must be absolute HTTP(S) URLs without credentials or whitespace")
    return value


SafeUrl = Annotated[str, AfterValidator(safe_url)]


class Text(Record):
    type: Literal["text"] = "text"
    text: str = Field(min_length=1, max_length=100_000)
    marks: tuple[Literal["bold", "italic"], ...] = ()
    href: SafeUrl | None = None

    @field_validator("text")
    @classmethod
    def xml_text(cls, value):
        if any(
            (ord(c) < 32 and c not in "\n\r\t")
            or 0xD800 <= ord(c) <= 0xDFFF
            or ord(c) in {0xFFFE, 0xFFFF}
            for c in value
        ):
            raise ValueError("Text contains unsupported control characters")
        return value

    @model_validator(mode="after")
    def unique_marks(self):
        if len(set(self.marks)) != len(self.marks):
            raise ValueError("Repeated text marks are not canonical")
        return self


class Citation(Record):
    type: Literal["citation"] = "citation"
    source_id: UUID


Inline = Annotated[Text | Citation, Field(discriminator="type")]


class Paragraph(Record):
    type: Literal["paragraph"] = "paragraph"
    content: tuple[Inline, ...] = ()


class Heading(Record):
    type: Literal["heading"] = "heading"
    level: Literal[2, 3]
    content: tuple[Inline, ...] = Field(min_length=1)


class ListItem(Record):
    content: tuple[Inline, ...] = ()
    children: tuple["ListBlock", ...] = ()


class ListBlock(Record):
    type: Literal["list"] = "list"
    ordered: bool
    start: int = Field(default=1, ge=1, le=9999, strict=True)
    items: tuple[ListItem, ...] = Field(min_length=1, max_length=1000)


Block = Annotated[Paragraph | Heading | ListBlock, Field(discriminator="type")]


class CanonicalDocument(Record):
    blocks: tuple[Block, ...] = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def limits(self):
        def inspect(block, depth):
            if depth > 3:
                raise ValueError("Lists support at most three levels")
            if isinstance(block, ListBlock):
                return sum(
                    len(i.content) + sum(inspect(c, depth + 1) for c in i.children)
                    for i in block.items
                )
            return len(block.content)

        if sum(inspect(b, 1) for b in self.blocks) > 5000:
            raise ValueError("Document exceeds 5000 inline nodes")
        if len(self.model_dump_json()) > 1_000_000:
            raise ValueError("Document exceeds the 1 MB proof contract")
        return self


class SourceCitation(Record):
    source_id: UUID
    label: str = Field(pattern=r"^S[1-9][0-9]*$")
    provider: Literal["reliefweb", "seerist", "seasonal_map"] = "reliefweb"
    title: str = Field(min_length=1, max_length=1000)
    source: str = Field(default="ReliefWeb", min_length=1, max_length=1000)
    published_date: date | None = None
    url: SafeUrl | None = None
