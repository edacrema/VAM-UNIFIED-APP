"""Cloud-neutral Seasonal Outlook deliverables: `report.docx`, `report-with-maps.docx`, and `artifacts.zip`."""

from __future__ import annotations

import io
import zipfile
from typing import Any
from uuid import UUID

from docx import Document
from docx.shared import Inches, Pt, RGBColor
from PIL import Image, ImageOps

from app.services.seasonal_outlook import prompts
from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    encode_json_bytes,
    read_json_artifact,
)
from app.services.seasonal_outlook.preparation_service import scan_session_records
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.science.profiles import profiles
from app.shared.documents.rich_text.codec import report_blocks, source_ids
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Inline,
    SourceCitation,
    Text,
)
from app.shared.persistence.ports import ArtifactScope
from app.shared.types import ArtifactRef

DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
ZIP_MIME = "application/zip"

EXPORT_FILENAMES: dict[s.ExportFormat, tuple[str, str]] = {
    "docx": ("report.docx", DOCX_MIME),
    "docx_with_maps": ("report-with-maps.docx", DOCX_MIME),
    "artifacts_zip": ("artifacts.zip", ZIP_MIME),
}


def _append_rich_inlines(
    paragraph_obj: Any,
    content: tuple[Inline, ...],
    label_by_uuid: dict[UUID, str],
    *,
    include_citations: bool = True,
) -> None:
    for part in content:
        if isinstance(part, Citation):
            if include_citations:
                label = label_by_uuid.get(part.source_id, "?")
                run = paragraph_obj.add_run(f"[{label}]")
                run.font.size = Pt(9.5)
                run.font.color.rgb = RGBColor(45, 85, 135)
        elif isinstance(part, Text):
            run = paragraph_obj.add_run(part.text)
            if "bold" in part.marks:
                run.bold = True
            if "italic" in part.marks:
                run.italic = True
            if part.href:
                run.underline = True


def _inline_plain_headline(content: tuple[Inline, ...]) -> str:
    return "".join(part.text for part in content if isinstance(part, Text)).strip()


def render_seasonal_docx(
    deps: SeasonalRuntime,
    *,
    canonical_document: CanonicalDocument,
    pack: dict[str, Any],
    manifest: s.EvidenceManifest,
    staged_maps: tuple[s.StagedMap, ...],
    include_maps: bool = False,
) -> bytes:
    """Render confirmed `CanonicalDocument` to Word DOCX, with optional bounded `Input maps` appendix."""
    doc = Document()
    normal = doc.styles["Normal"]
    normal.font.name = "Arial"
    normal.font.size = Pt(11)
    normal.paragraph_format.space_after = Pt(8)

    title_style = doc.styles["Title"]
    title_style.font.name = "Arial"
    title_style.font.size = Pt(24)
    title_style.font.color.rgb = RGBColor(0, 0, 0)
    for border in title_style.element.xpath("./w:pPr/w:pBdr"):
        border.getparent().remove(border)

    section = doc.sections[0]
    section.header.paragraphs[0].text = "VAM LLM · Seasonal Outlook"

    label_by_uuid: dict[UUID, str] = {c.source_id: c.label for c in manifest.citations}
    blocks = report_blocks(canonical_document)

    # First block is the validated H2 regional headline.
    first_headline = (
        _inline_plain_headline(blocks[0].content)
        if blocks and blocks[0].kind == "heading"
        else pack["region_label"]
    )
    doc.add_heading(first_headline, 0)
    meta_para = doc.add_paragraph(f"{pack['region_label']} · {pack['report_month']}")
    meta_para.runs[0].italic = True

    remaining_blocks = blocks[1:] if (blocks and blocks[0].kind == "heading") else blocks
    for blk in remaining_blocks:
        if blk.kind == "heading":
            level = 1 if blk.heading_level == 3 else 2
            heading_para = doc.add_heading("", level=level)
            _append_rich_inlines(heading_para, blk.content, label_by_uuid)
        elif blk.kind == "list_item":
            style_name = "List Number" if blk.ordered else "List Bullet"
            list_para = doc.add_paragraph(style=style_name)
            if blk.list_depth > 0:
                list_para.paragraph_format.left_indent = Inches(0.25 * blk.list_depth)
            _append_rich_inlines(list_para, blk.content, label_by_uuid)
        else:
            body_para = doc.add_paragraph()
            _append_rich_inlines(body_para, blk.content, label_by_uuid)

    # Synchronized Evidence references derived directly from citations present in the confirmed CanonicalDocument.
    cited_uuids = source_ids(canonical_document)
    detail_by_uuid = {d.source_id: d for d in manifest.signal_details}
    ordered_cited_sources: list[SourceCitation] = [
        c for c in manifest.citations if c.source_id in cited_uuids
    ]

    doc.add_heading("Evidence references", 1)
    if ordered_cited_sources:
        for src in ordered_cited_sources:
            detail = detail_by_uuid.get(src.source_id)
            if detail is not None:
                mag_note = f" ({detail.magnitude_as_read})" if detail.magnitude_as_read else ""
                ref_line = (
                    f"[{src.label}] {detail.evidence_id} · "
                    f"{detail.figure_id} ({detail.product_kind}, {detail.period_as_read}): "
                    f"{detail.geography} — {detail.signal}{mag_note}"
                )
            else:
                ref_line = f"[{src.label}] {src.title} ({src.source})"
            doc.add_paragraph(ref_line)
    else:
        doc.add_paragraph("No map signal citations linked in text.")

    if include_maps:
        doc.add_page_break()
        doc.add_heading("Input maps", 1)
        pack_figures = pack.get("figures", [])
        for index, staged in enumerate(staged_maps, 1):
            if index > 1:
                doc.add_page_break()
            fig_meta = (
                pack_figures[index - 1]
                if index - 1 < len(pack_figures)
                else {"metadata_note": staged.note or staged.product_label}
            )
            doc.add_heading(f"Figure {index} · {staged.filename}", 2)
            doc.add_paragraph(fig_meta["metadata_note"])
            raw_bytes = deps.artifacts.read_verified(staged.image)
            with Image.open(io.BytesIO(raw_bytes)) as img:
                transposed = ImageOps.exif_transpose(img)
                width, height = transposed.size
                if transposed.format == "WEBP" or img.format == "WEBP" or width > 1860 or height > 1800:
                    transposed.thumbnail((1860, 1800), Image.Resampling.LANCZOS)
                    width, height = transposed.size
                    converted = io.BytesIO()
                    rgba = transposed.convert("RGBA")
                    paper = Image.new("RGB", rgba.size, "white")
                    paper.paste(rgba, mask=rgba.getchannel("A"))
                    paper.save(converted, format="PNG")
                    raw_bytes = converted.getvalue()
            aspect_w = min(6.2, 6.0 * width / max(1, height))
            picture = doc.add_picture(io.BytesIO(raw_bytes), width=Inches(aspect_w))
            picture._inline.docPr.set("descr", fig_meta["metadata_note"])

    out = io.BytesIO()
    doc.save(out)
    return out.getvalue()


def build_artifacts_zip(
    deps: SeasonalRuntime,
    *,
    session: s.ReportSession,
    prep: s.AnalyticalPreparation,
    manifest: s.EvidenceManifest,
    assembled_doc: dict[str, Any],
    confirmed_revision: s.TextRevision,
    report_docx_bytes: bytes,
    report_with_maps_docx_bytes: bytes,
) -> bytes:
    """Build complete audit archive (`artifacts.zip`) preserving all receipts, original maps, and DOCX deliverables."""
    session_id = str(session.session_id)
    pack = read_json_artifact(deps.artifacts, manifest.pack_artifact)
    confirmed_bundle = read_json_artifact(deps.artifacts, manifest.confirmed_bundle_artifact)
    rule_bundle = profiles()

    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=session_id, include_new=False)
    ) as tx:
        operations = scan_session_records(tx, "operations", session_id)
        revisions = scan_session_records(tx, "revisions", session_id)
        confirmations = scan_session_records(tx, "confirmations", session_id)
        ev_confirmations = scan_session_records(tx, "evidence_confirmations", session_id)

        evidence_versions: list[s.EvidenceVersionRecord] = []
        for v_num in range(1, session.latest_evidence_version + 1):
            rec = tx.get("evidence_versions", f"{session_id}:v{v_num}")
            if rec is not None:
                evidence_versions.append(s.EvidenceVersionRecord.model_validate(rec))

        stage_outputs: dict[str, Any] = {}
        for receipt_key, archive_name in (
            (f"{session_id}:init:extraction", "evidence_v1"),
            (f"{session_id}:init:review", "review"),
            (f"{session_id}:report:draft", "initial_analysis"),
            (f"{session_id}:report:report_review", "draft_review"),
            (f"{session_id}:report:redraft", "report"),
        ):
            rec = tx.get("stage_receipts", receipt_key)
            if rec is not None:
                stage_outputs[archive_name] = read_json_artifact(
                    deps.artifacts, rec["artifact"]
                )
        ref_rec = tx.get("stage_receipts", f"{session_id}:init:refinement")
        if ref_rec is not None:
            ref_payload = read_json_artifact(deps.artifacts, ref_rec["artifact"])
            if "issue_resolutions" in ref_payload:
                stage_outputs["issue_resolutions"] = ref_payload["issue_resolutions"]

    operations.sort(key=lambda o: str(o.get("created_at", "")))
    revisions.sort(key=lambda r: int(r.get("revision_number", 0)))

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("input.json", encode_json_bytes(pack))
        archive.writestr(
            "provenance.json",
            encode_json_bytes(
                {
                    "session_id": session_id,
                    "region_id": session.region_id,
                    "region_label": session.region_label,
                    "report_date": session.report_date,
                    "confirmed_evidence_version": session.confirmed_evidence_version,
                    "confirmed_evidence_sha256": session.confirmed_evidence_sha256,
                    "evidence_confirmations": ev_confirmations,
                    "unit_confirmations": confirmations,
                    "evidence_versions": [
                        {
                            "version_number": v.version_number,
                            "version_id": v.version_id,
                            "stage": v.stage,
                            "bundle_sha256": v.bundle_sha256,
                            "created_at": v.created_at.isoformat(),
                        }
                        for v in evidence_versions
                    ],
                    "operations": [
                        {
                            "operation_id": op["operation_id"],
                            "kind": op["kind"],
                            "status": op["status"],
                            "attempt": op.get("attempt", 1),
                            "completed_stages": op.get("completed_stages", []),
                            "created_at": op.get("created_at"),
                            "ended_at": op.get("ended_at"),
                        }
                        for op in operations
                    ],
                }
            ),
        )
        vision_stage_rules = {
            stage_name: prompts.evidence_prompt(rule_bundle, stage_name)[1]
            for stage_name in ("extraction", "review", "refinement", "feedback")
        }
        report_stage_rules = {
            stage_name: prompts.effective_rules(rule_bundle, stage=stage_name)
            for stage_name in ("draft", "report_review", "redraft", "rewrite")
        }
        archive.writestr(
            "rules.json",
            encode_json_bytes(
                {
                    "prompt_version": prompts.PROMPT_VERSION,
                    "rewrite_prompt_version": prompts.REWRITE_PROMPT_VERSION,
                    "vision_stages": vision_stage_rules,
                    "report_stages": report_stage_rules,
                    "rules": rule_bundle["rules"],
                    "evidence_profile": rule_bundle["evidence_profile"],
                    "report_profile": rule_bundle["report_profile"],
                }
            ),
        )
        archive.writestr("evidence.json", encode_json_bytes(confirmed_bundle))
        archive.writestr("evidence_manifest.json", encode_json_bytes(manifest.model_dump(mode="json")))
        archive.writestr("assembled_report.json", encode_json_bytes(assembled_doc))
        archive.writestr(
            "confirmed_revision.json",
            encode_json_bytes(confirmed_revision.model_dump(mode="json")),
        )

        for name, value in stage_outputs.items():
            archive.writestr(f"{name}.json", encode_json_bytes(value))

        for ev_ver in evidence_versions:
            archive.writestr(
                f"evidence_versions/{ev_ver.version_id}.json",
                encode_json_bytes(ev_ver.model_dump(mode="json")),
            )
            if ev_ver.feedback_resolutions:
                archive.writestr(
                    f"evidence_versions/{ev_ver.version_id}_feedback_resolutions.json",
                    encode_json_bytes(
                        [item.model_dump(mode="json") for item in ev_ver.feedback_resolutions]
                    ),
                )

        for rev in revisions:
            rev_num = rev.get("revision_number", 0)
            archive.writestr(f"revisions/revision-{rev_num:02}.json", encode_json_bytes(rev))

        for conf in confirmations:
            archive.writestr(
                f"confirmations/{conf['confirmation_id']}.json",
                encode_json_bytes(conf),
            )

        for op in operations:
            folder = f"operations/{op['operation_id']}/"
            for idx, req_ref_dict in enumerate(op.get("request_artifacts", []), 1):
                req_ref = ArtifactRef.model_validate(req_ref_dict)
                archive.writestr(
                    f"{folder}request-{idx}.json",
                    deps.artifacts.read_verified(req_ref),
                )
            for idx, resp_ref_dict in enumerate(op.get("response_artifacts", []), 1):
                resp_ref = ArtifactRef.model_validate(resp_ref_dict)
                archive.writestr(
                    f"{folder}response-{idx}.json",
                    deps.artifacts.read_verified(resp_ref),
                )
            out_refs = op.get("output_artifacts", [])
            if out_refs:
                last_out = ArtifactRef.model_validate(out_refs[-1])
                archive.writestr(
                    f"{folder}output.json",
                    deps.artifacts.read_verified(last_out),
                )

        for staged in prep.staged_maps:
            ext = {
                "image/png": ".png",
                "image/jpeg": ".jpg",
                "image/webp": ".webp",
            }[staged.mime_type]
            raw_map = deps.artifacts.read_verified(staged.image)
            archive.writestr(f"maps/{staged.map_index:02}{ext}", raw_map)

        archive.writestr("report.docx", report_docx_bytes)
        archive.writestr("report-with-maps.docx", report_with_maps_docx_bytes)

    return buf.getvalue()
