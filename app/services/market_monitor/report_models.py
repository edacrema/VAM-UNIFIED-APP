"""Versioned, data-only Market Bulletin report content shared by preview and DOCX."""

from __future__ import annotations

from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field

from app.shared.documents.rich_text.codec import RichReportBlock
from app.shared.documents.rich_text.schema import SourceCitation as _RichSourceCitation
from app.shared.types import ArtifactRef, Record

ReportLanguage = Literal["en", "fr", "es"]


class SourceCitation(_RichSourceCitation):
    provider: Literal["reliefweb", "seerist"] = "reliefweb"


class ReportTitle(Record):
    kind: Literal["title"] = "title"
    text: str
    level: Literal[1, 2, 3] = 1
    page_break: bool = False
    unit_id: UUID | None = None


class ReportText(Record):
    kind: Literal["rich_text"] = "rich_text"
    unit_id: UUID
    block: RichReportBlock


class ReportNote(Record):
    kind: Literal["note"] = "note"
    text: str
    role: Literal["metadata", "methodology", "limitation", "paragraph"] = "paragraph"


class ReportFigure(Record):
    kind: Literal["figure"] = "figure"
    figure_id: str
    image: ArtifactRef
    caption: str
    alt_text: str
    section_ids: tuple[str, ...] = ()


class ReportColumn(Record):
    key: str
    label: str
    width_hint: float = Field(default=1, gt=0)
    alignment: Literal["left", "right", "center"] = "left"


class ReportTable(Record):
    kind: Literal["table"] = "table"
    title: str
    columns: tuple[ReportColumn, ...] = Field(min_length=1, max_length=8)
    rows: tuple[tuple[str, ...], ...]


class ReportReference(Record):
    kind: Literal["reference"] = "reference"
    source: SourceCitation


ReportContent = Annotated[
    ReportTitle | ReportText | ReportNote | ReportFigure | ReportTable | ReportReference,
    Field(discriminator="kind"),
]


class ReportDocument(Record):
    block_version: Literal["mb-report-blocks-v1"] = "mb-report-blocks-v1"
    template_version: Literal["mb-report-template-v1"] = "mb-report-template-v1"
    renderer_version: Literal["mb-docx-v1"] = "mb-docx-v1"
    snapshot_id: UUID
    language: ReportLanguage
    title: str
    blocks: tuple[ReportContent, ...]
