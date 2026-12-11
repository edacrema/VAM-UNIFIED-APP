"""Versioned, data-only Seasonal Outlook report content shared by preview and DOCX exports."""

from __future__ import annotations

from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field

from app.shared.documents.rich_text.codec import RichReportBlock
from app.shared.documents.rich_text.schema import SourceCitation
from app.shared.types import ArtifactRef, Record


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


class ReportReference(Record):
    kind: Literal["reference"] = "reference"
    source: SourceCitation


ReportContent = Annotated[
    ReportTitle | ReportText | ReportNote | ReportFigure | ReportReference,
    Field(discriminator="kind"),
]


class ReportDocument(Record):
    block_version: Literal["so-report-blocks-v1"] = "so-report-blocks-v1"
    template_version: Literal["so-report-template-v1"] = "so-report-template-v1"
    renderer_version: Literal["so-docx-v1"] = "so-docx-v1"
    snapshot_id: UUID
    title: str
    region_label: str
    report_month: str
    blocks: tuple[ReportContent, ...]
