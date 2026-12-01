"""DOCX proof renderer; no report assembly, storage or model calls."""

from io import BytesIO

from docx import Document
from docx.opc.constants import RELATIONSHIP_TYPE
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor
from docx.text.run import Run

from app.shared.context.articles.models import format_reference_line
from app.shared.documents.rich_text.codec import report_blocks, validate_citations
from app.shared.documents.rich_text.schema import CanonicalDocument, Citation, SourceCitation, Text


def _link(paragraph, text: str, *, href: str | None = None, anchor: str | None = None, marks=()):
    link = OxmlElement("w:hyperlink")
    if href:
        link.set(
            qn("r:id"),
            paragraph.part.relate_to(href, RELATIONSHIP_TYPE.HYPERLINK, is_external=True),
        )
    if anchor:
        link.set(qn("w:anchor"), anchor)
    run = OxmlElement("w:r")
    properties = OxmlElement("w:rPr")
    for mark, tag in (("bold", "w:b"), ("italic", "w:i")):
        if mark in marks:
            properties.append(OxmlElement(tag))
    color = OxmlElement("w:color")
    color.set(qn("w:val"), "006B70")
    properties.append(color)
    run.append(properties)
    Run(run, paragraph).text = text
    link.append(run)
    paragraph._p.append(link)


def _numbering(document, list_id, ordered, start, depth):
    root = document.part.numbering_part.element
    abstract_id, num_id = 1000 + list_id, 1000 + list_id
    abstract = OxmlElement("w:abstractNum")
    abstract.set(qn("w:abstractNumId"), str(abstract_id))
    # Word merges anonymous list definitions; give every list a stable distinct nsid.
    for tag, value in (("w:nsid", f"{abstract_id:08X}"), ("w:multiLevelType", "singleLevel")):
        element = OxmlElement(tag)
        element.set(qn("w:val"), value)
        abstract.append(element)
    level = OxmlElement("w:lvl")
    level.set(qn("w:ilvl"), "0")
    for tag, value in (
        ("w:start", str(start)),
        ("w:numFmt", "decimal" if ordered else "bullet"),
        ("w:lvlText", "%1." if ordered else "•"),
    ):
        element = OxmlElement(tag)
        element.set(qn("w:val"), value)
        level.append(element)
    ppr = OxmlElement("w:pPr")
    indent = OxmlElement("w:ind")
    indent.set(qn("w:left"), str(360 + 360 * depth))
    indent.set(qn("w:hanging"), "240")
    ppr.append(indent)
    level.append(ppr)
    abstract.append(level)
    # OOXML requires abstract definitions before concrete w:num instances.
    existing_numbers = root.findall(qn("w:num"))
    root.insert(root.index(existing_numbers[0]) if existing_numbers else len(root), abstract)
    num = OxmlElement("w:num")
    num.set(qn("w:numId"), str(num_id))
    ref = OxmlElement("w:abstractNumId")
    ref.set(qn("w:val"), str(abstract_id))
    num.append(ref)
    root.append(num)
    return num_id


def render_docx(document: CanonicalDocument, sources: tuple[SourceCitation, ...]) -> bytes:
    validate_citations(document, sources)
    word = Document()
    section = word.sections[0]
    section.top_margin = section.bottom_margin = Inches(0.7)
    normal = word.styles["Normal"]
    normal.font.name, normal.font.size = "Calibri", Pt(11)
    normal.paragraph_format.space_after = Pt(7)
    title_style = word.styles["Title"]
    title_style.font.name = "Calibri"
    title_style.font.size = Pt(25)
    title_style.font.color.rgb = RGBColor(0, 0, 0)
    for style in word.styles:
        for border in style.element.xpath("./w:pPr/w:pBdr"):
            border.getparent().remove(border)
    for name in ("Heading 1", "Heading 2", "Heading 3"):
        word.styles[name].font.color.rgb = RGBColor.from_string("19333D")
    word.add_paragraph("MFI rich text conversion proof", "Title")
    word.add_paragraph(
        "This document demonstrates the supported editor content and its source references."
    )
    by_id = {s.source_id: s for s in sources}
    numbering = {}
    for block in report_blocks(document):
        paragraph = word.add_paragraph(
            style=f"Heading {block.heading_level}" if block.kind == "heading" else "Normal"
        )
        if block.kind == "list_item":
            if block.list_id not in numbering:
                numbering[block.list_id] = _numbering(
                    word, block.list_id, block.ordered, block.list_start, block.list_depth
                )
            properties = paragraph._p.get_or_add_pPr()
            numpr = OxmlElement("w:numPr")
            for tag, value in (("w:ilvl", 0), ("w:numId", numbering[block.list_id])):
                element = OxmlElement(tag)
                element.set(qn("w:val"), str(value))
                numpr.append(element)
            properties.append(numpr)
        for inline in block.content:
            if isinstance(inline, Citation):
                source = by_id[inline.source_id]
                _link(paragraph, f"[{source.label}]", anchor=f"source_{source.source_id.hex}")
            elif isinstance(inline, Text) and inline.href:
                _link(paragraph, inline.text, href=inline.href, marks=inline.marks)
            else:
                run = paragraph.add_run(inline.text)
                run.bold, run.italic = "bold" in inline.marks, "italic" in inline.marks
    if sources:
        word.add_heading("Sources", level=1)
    for index, source in enumerate(sources, 1):
        paragraph = word.add_paragraph()
        bookmark = OxmlElement("w:bookmarkStart")
        bookmark.set(qn("w:id"), str(index))
        bookmark.set(qn("w:name"), f"source_{source.source_id.hex}")
        paragraph._p.append(bookmark)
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
        end.set(qn("w:id"), str(index))
        paragraph._p.append(end)
        if source.url:
            paragraph.add_run("\n")
            _link(paragraph, source.url, href=source.url)
    word.core_properties.author = "MFI Drafter"
    stream = BytesIO()
    word.save(stream)
    return stream.getvalue()
