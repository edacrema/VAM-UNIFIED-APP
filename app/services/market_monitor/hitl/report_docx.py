"""Production DOCX renderer for the Market Bulletin report-block contract."""

from __future__ import annotations

from io import BytesIO

from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

from app.services.market_monitor.hitl.report_models import ReportDocument
from app.shared.context.articles.models import format_reference_line
from app.shared.documents.rich_text.docx import _link, _numbering
from app.shared.documents.rich_text.schema import Citation
from app.shared.persistence.ports import ArtifactStore


def render_report_docx(
    report: ReportDocument,
    artifacts: ArtifactStore,
    export_identity: str | None = None,
) -> bytes:
    """Render an immutable `ReportDocument` into verified OOXML `.docx` bytes."""
    word = Document()
    section = word.sections[0]
    section.page_width, section.page_height = Inches(8.5), Inches(11)
    section.left_margin = section.right_margin = Inches(0.65)
    section.top_margin = section.bottom_margin = Inches(0.65)
    usable = section.page_width - section.left_margin - section.right_margin

    for name in ("Normal", "Title", "Heading 1", "Heading 2", "Heading 3"):
        style = word.styles[name]
        style.font.name = "Calibri"
        style.font.color.rgb = RGBColor(0, 0, 0)
    normal = word.styles["Normal"]
    normal.font.size = Pt(11)
    normal.paragraph_format.space_after = Pt(6)
    normal.paragraph_format.widow_control = True
    word.styles["Title"].font.color.rgb = RGBColor(0, 0, 0)
    for style in word.styles:
        for border in style.element.xpath("./w:pPr/w:pBdr"):
            border.getparent().remove(border)
    for name in ("Heading 1", "Heading 2", "Heading 3"):
        word.styles[name].paragraph_format.keep_with_next = True

    word.add_paragraph(report.title, "Title")
    sources = {
        v.source.source_id: v.source
        for v in report.blocks
        if v.kind == "reference"
    }
    numbers: dict[int, int] = {}
    reference_index = 0
    previous_title_text: str | None = None

    for item in report.blocks:
        if item.kind == "title":
            paragraph = word.add_heading(item.text, item.level)
            paragraph.paragraph_format.page_break_before = item.page_break
            previous_title_text = item.text
        elif item.kind == "note":
            paragraph = word.add_paragraph(item.text)
            if item.role in {"methodology", "limitation"}:
                for run in paragraph.runs:
                    run.font.size = Pt(9)
            previous_title_text = None
        elif item.kind == "rich_text":
            block = item.block
            paragraph = word.add_paragraph(
                style=f"Heading {block.heading_level}"
                if block.kind == "heading"
                else "Normal"
            )
            if block.kind == "list_item" and block.list_id is not None:
                if block.list_id not in numbers:
                    numbers[block.list_id] = _numbering(
                        word,
                        block.list_id,
                        block.ordered,
                        block.list_start,
                        block.list_depth,
                    )
                num = OxmlElement("w:numPr")
                for tag, value in (
                    ("w:ilvl", 0),
                    ("w:numId", numbers[block.list_id]),
                ):
                    element = OxmlElement(tag)
                    element.set(qn("w:val"), str(value))
                    num.append(element)
                paragraph._p.get_or_add_pPr().append(num)
            for inline in block.content:
                if isinstance(inline, Citation):
                    source = sources[inline.source_id]
                    _link(
                        paragraph,
                        f"[{source.label}]",
                        anchor=f"source_{source.source_id.hex}",
                    )
                elif inline.href:
                    _link(
                        paragraph,
                        inline.text,
                        href=str(inline.href),
                        marks=inline.marks,
                    )
                else:
                    run = paragraph.add_run(inline.text)
                    run.bold = "bold" in inline.marks
                    run.italic = "italic" in inline.marks
            previous_title_text = None
        elif item.kind == "figure":
            paragraph = word.add_paragraph()
            paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
            shape = paragraph.add_run().add_picture(
                BytesIO(artifacts.read_verified(item.image)), width=usable
            )
            if shape.height > Inches(7.8):
                ratio = Inches(7.8) / shape.height
                shape.width = int(shape.width * ratio)
                shape.height = int(shape.height * ratio)
            shape._inline.docPr.set("descr", item.alt_text)
            paragraph.paragraph_format.keep_with_next = True
            caption = word.add_paragraph(item.caption)
            caption.paragraph_format.keep_together = True
            for run in caption.runs:
                run.font.size = Pt(9)
            previous_title_text = None
        elif item.kind == "table":
            table_title = item.title.strip()
            if table_title and table_title != (previous_title_text or "").strip():
                title_para = word.add_paragraph(table_title)
                title_para.paragraph_format.keep_with_next = True
                for run in title_para.runs:
                    run.bold = True
            table = word.add_table(rows=1, cols=len(item.columns))
            table.style = "Light Shading Accent 1"
            table.alignment = WD_TABLE_ALIGNMENT.CENTER
            table.autofit = False
            borders = OxmlElement("w:tblBorders")
            for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
                border = OxmlElement(f"w:{edge}")
                for key, value in (
                    ("val", "single"),
                    ("sz", "4"),
                    ("color", "D9D9D9"),
                ):
                    border.set(qn(f"w:{key}"), value)
                borders.append(border)
            table._tbl.tblPr.append(borders)
            weights = sum(c.width_hint for c in item.columns)
            widths = [int(usable * c.width_hint / weights) for c in item.columns]
            for column, width in zip(table.columns, widths, strict=True):
                column.width = width
            header = table.rows[0]
            header._tr.get_or_add_trPr().append(OxmlElement("w:tblHeader"))
            for cell, column in zip(header.cells, item.columns, strict=True):
                cell.text = column.label
            for row in item.rows:
                cells = table.add_row().cells
                for cell, text in zip(cells, row, strict=True):
                    cell.text = text
            for row_index, row in enumerate(table.rows):
                row._tr.get_or_add_trPr().append(OxmlElement("w:cantSplit"))
                for cell, column, width in zip(
                    row.cells, item.columns, widths, strict=True
                ):
                    cell.width = width
                    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
                    for paragraph in cell.paragraphs:
                        paragraph.paragraph_format.space_after = Pt(3)
                        paragraph.paragraph_format.keep_with_next = row_index == 0
                        paragraph.alignment = {
                            "left": WD_ALIGN_PARAGRAPH.LEFT,
                            "right": WD_ALIGN_PARAGRAPH.RIGHT,
                            "center": WD_ALIGN_PARAGRAPH.CENTER,
                        }[column.alignment]
                        for run in paragraph.runs:
                            run.font.size = Pt(8)
            previous_title_text = None
        elif item.kind == "reference":
            reference_index += 1
            source = item.source
            paragraph = word.add_paragraph()
            paragraph.paragraph_format.keep_together = True
            start = OxmlElement("w:bookmarkStart")
            start.set(qn("w:id"), str(reference_index))
            start.set(qn("w:name"), f"source_{source.source_id.hex}")
            paragraph._p.append(start)
            paragraph.add_run(
                format_reference_line(
                    source.label,
                    source.title,
                    source.source,
                    source.provider,
                    source.published_date,
                )
            )
            end = OxmlElement("w:bookmarkEnd")
            end.set(qn("w:id"), str(reference_index))
            paragraph._p.append(end)
            if source.url:
                paragraph.add_run("\n")
                _link(paragraph, str(source.url), href=str(source.url))
            previous_title_text = None

    word.core_properties.author = "Market Bulletin Drafter"
    word.core_properties.title = report.title
    word.core_properties.identifier = str(report.snapshot_id)
    if export_identity:
        word.core_properties.keywords = f"export:{export_identity}"
    word.core_properties.version = report.renderer_version
    stream = BytesIO()
    word.save(stream)
    return stream.getvalue()
