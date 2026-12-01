from io import BytesIO
from zipfile import ZipFile

import pytest
from docx import Document
from pydantic import ValidationError

from app.services.mfi_drafter.editor_proof import round_trip
from app.services.mfi_drafter.schemas import ProofRequest, TextRevision
from app.shared.documents.rich_text.codec import (
    canonical_json,
    content_hash,
    projections,
    report_blocks,
)
from app.shared.documents.rich_text.docx import render_docx
from app.shared.documents.rich_text.schema import CanonicalDocument


def test_serialization_reload_projections_and_docx_preserve_supported_content(proof_request):
    result = round_trip(proof_request)
    reloaded = CanonicalDocument.model_validate_json(canonical_json(result.document))
    assert result.content_sha256 == content_hash(reloaded)
    assert "Café markets in São José — République Ω" in result.plain_text
    assert "**Preserve exact wording**" in result.markdown
    assert "3. " in result.markdown and "4. " in result.markdown
    assert "  - Retain nested boundaries" in result.markdown
    for source in proof_request.sources:
        assert f"[@source:{source.source_id}]" in result.markdown
    word_bytes = render_docx(reloaded, proof_request.sources)
    word = Document(BytesIO(word_bytes))
    text = "\n".join(p.text for p in word.paragraphs)
    assert "Café markets in São José — République Ω" in text
    assert "<script> tag is text" in text
    assert "[S1]" in text and "[S2]" in text
    assert "[S1] Synthetic source one with café and São José — WFP (2026)" in text
    assert (
        "[S2] Synthetic source two with a longer title for reference wrapping — Seerist / Control Risks (2026-01-18)"
        in text
    )
    assert "Source ID:" not in text
    assert all(str(s.source_id) not in text for s in proof_request.sources)
    assert any(p.style.name == "Heading 2" for p in word.paragraphs)
    assert any(
        r.bold and r.text == "Preserve exact wording" for p in word.paragraphs for r in p.runs
    )
    assert any(
        r.italic and r.text == "qualify interpretation" for p in word.paragraphs for r in p.runs
    )
    with ZipFile(BytesIO(word_bytes)) as archive:
        xml = archive.read("word/document.xml").decode()
        numbering = archive.read("word/numbering.xml").decode()
        rels = archive.read("word/_rels/document.xml.rels").decode()
    for source in proof_request.sources:
        assert f'w:anchor="source_{source.source_id.hex}"' in xml
        assert f'w:name="source_{source.source_id.hex}"' in xml
        assert source.url in rels
    assert 'w:start w:val="3"' in numbering
    assert 'w:numFmt w:val="bullet"' in numbering
    assert 'w:numFmt w:val="decimal"' in numbering
    assert "https://example.org/source-note" in rels
    from lxml import etree

    ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
    numbering_xml = etree.fromstring(numbering.encode())
    abstract_ids = numbering_xml.xpath("//w:abstractNum/w:nsid/@w:val", namespaces=ns)
    assert len(abstract_ids) == len(set(abstract_ids)), "Word must not merge distinct lists"
    child_tags = [etree.QName(child).localname for child in numbering_xml]
    assert max(i for i, tag in enumerate(child_tags) if tag == "abstractNum") < min(
        i for i, tag in enumerate(child_tags) if tag == "num"
    )
    assert len([b for b in report_blocks(reloaded) if b.kind == "list_item"]) == 5


def test_hash_ignores_equivalent_run_segmentation_and_mark_order():
    first = CanonicalDocument.model_validate(
        {
            "blocks": [
                {
                    "type": "paragraph",
                    "content": [
                        {"type": "text", "text": "Café ", "marks": ["bold", "italic"]},
                        {"type": "text", "text": "Ω", "marks": ["italic", "bold"]},
                    ],
                }
            ]
        }
    )
    second = CanonicalDocument.model_validate(
        {
            "blocks": [
                {
                    "type": "paragraph",
                    "content": [{"type": "text", "text": "Café Ω", "marks": ["italic", "bold"]}],
                }
            ]
        }
    )
    assert content_hash(first) == content_hash(second)
    changed = CanonicalDocument.model_validate(
        {
            "blocks": [
                {
                    "type": "paragraph",
                    "content": [{"type": "text", "text": "Café Ω!", "marks": ["italic", "bold"]}],
                }
            ]
        }
    )
    assert content_hash(changed) != content_hash(first)


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p["document"]["blocks"].append(
            {"type": "html", "html": "<script>alert(1)</script>"}
        ),
        lambda p: p["document"]["blocks"][0].update(level=1),
        lambda p: p["document"]["blocks"][1]["content"][0].update(href="javascript:alert(1)"),
        lambda p: p["document"]["blocks"][1]["content"][0].update(marks=["underline"]),
        lambda p: p["document"]["blocks"][1]["content"].append(
            {"type": "citation", "source_id": "90000000-0000-4000-8000-000000000001"}
        ),
        lambda p: p["document"].update(schema_version="2"),
        lambda p: p["sources"][1].update(label="S1"),
    ],
)
def test_unsupported_content_fails_instead_of_being_dropped(proof_request, change):
    payload = proof_request.model_dump(mode="json")
    change(payload)
    with pytest.raises(ValidationError):
        ProofRequest.model_validate(payload)


def test_revision_cannot_claim_a_different_projection(proof_request):
    from conftest import NOW, identity

    plain, markdown = projections(proof_request.document)
    payload = dict(
        revision_id=identity(99),
        unit_id=identity(2),
        parent_revision_id=None,
        origin="human_edit",
        document=proof_request.document,
        plain_text=plain,
        markdown=markdown,
        content_sha256=content_hash(proof_request.document),
        created_at=NOW,
    )
    TextRevision(**payload)
    with pytest.raises(ValidationError, match="projections"):
        TextRevision(**{**payload, "plain_text": "Invented replacement"})
