"""Domain errors, optimistic concurrency guards, and Seasonal `Report` <-> `CanonicalDocument` projection & validation."""

from __future__ import annotations

from typing import Any, NoReturn
from uuid import UUID

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.identity import canonical_sha256
from app.shared.documents.rich_text.codec import has_prose, normalize, validate_citations
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Heading,
    Inline,
    ListBlock,
    ListItem,
    Paragraph,
    Text,
)


class ContractError(Exception):
    """Structured domain contract error carrying HTTP status and `ApiError` envelope."""

    def __init__(self, status: int, error: s.ApiError) -> None:
        super().__init__(error.message)
        self.status = status
        self.error = error
        self.code = error.code


def not_found(code: str, message: str) -> NoReturn:
    raise ContractError(404, s.ApiError(code=code, message=message))


def conflict(
    code: str,
    message: str,
    session: s.ReportSession | dict[str, Any] | None = None,
    unit: s.ReviewUnit | dict[str, Any] | None = None,
) -> NoReturn:
    sess_rev = None
    if isinstance(session, s.ReportSession):
        sess_rev = session.revision
    elif isinstance(session, dict) and isinstance(session.get("revision"), int):
        sess_rev = session["revision"]

    unit_rev = None
    if isinstance(unit, s.ReviewUnit):
        unit_rev = unit.revision
    elif isinstance(unit, dict) and isinstance(unit.get("revision"), int):
        unit_rev = unit["revision"]

    raise ContractError(
        409,
        s.ApiError(
            code=code,
            message=message,
            latest_session_revision=sess_rev,
            latest_unit_revision=unit_rev,
        ),
    )


def payload_too_large(code: str, message: str) -> NoReturn:
    raise ContractError(413, s.ApiError(code=code, message=message))


def unprocessable(
    code: str,
    message: str,
    *,
    field: str | None = None,
    issues: tuple[s.Issue, ...] = (),
) -> NoReturn:
    resolved_issues = issues or (
        (s.Issue(code=code, message=message, field=field),) if field else ()
    )
    raise ContractError(
        422,
        s.ApiError(code=code, message=message, issues=resolved_issues),
    )


def command_hash(action: str, payload: Any) -> str:
    return canonical_sha256({"action": action, "payload": payload})


def validate_expected(
    command: Any,
    session: s.ReportSession,
    unit: s.ReviewUnit | None = None,
) -> None:
    expected_sess = getattr(command, "expected_session_revision", None)
    if expected_sess is not None and expected_sess != session.revision:
        conflict(
            "stale_session_revision",
            "Session state has changed; refresh to view the latest revision.",
            session,
            unit,
        )
    expected_unit = getattr(command, "expected_unit_revision", None)
    if unit is not None and expected_unit is not None and expected_unit != unit.revision:
        conflict(
            "stale_unit_revision",
            "Section revision has changed; refresh to view the latest draft.",
            session,
            unit,
        )


def _inline_with_citations(
    text_str: str,
    evidence_ids: list[str] | tuple[str, ...],
    evidence_to_source_id: dict[str, UUID],
) -> tuple[Inline, ...]:
    cleaned = text_str.strip()
    parts: list[Inline] = [Text(text=cleaned)] if cleaned else []
    seen: set[UUID] = set()
    for eid in evidence_ids:
        src_id = evidence_to_source_id.get(eid)
        if src_id is None:
            raise ValueError(f"Unknown or unreadable signal citation: {eid}")
        if src_id in seen:
            continue
        seen.add(src_id)
        parts.append(Text(text=" "))
        parts.append(Citation(source_id=src_id))
    return tuple(parts)


def report_to_canonical_document(
    report: dict[str, Any],
    manifest: s.EvidenceManifest,
) -> CanonicalDocument:
    """Deterministically project `redraft`'s validated Seasonal `Report` into a `CanonicalDocument`."""
    eid_to_uuid = {detail.evidence_id: detail.source_id for detail in manifest.signal_details}
    blocks: list[Heading | Paragraph | ListBlock] = []

    headline_content = _inline_with_citations(
        report["headline"],
        report.get("headline_evidence_ids", []),
        eid_to_uuid,
    )
    blocks.append(Heading(level=2, content=headline_content))

    for paragraph in report.get("paragraphs", []):
        para_content = _inline_with_citations(
            paragraph["text"],
            paragraph.get("evidence_ids", []),
            eid_to_uuid,
        )
        blocks.append(Paragraph(content=para_content))

    limitations = [lim.strip() for lim in report.get("limitations", []) if lim and lim.strip()]
    if limitations:
        blocks.append(Heading(level=3, content=(Text(text="Limitations"),)))
        blocks.append(
            ListBlock(
                ordered=False,
                items=tuple(ListItem(content=(Text(text=lim),)) for lim in limitations),
            )
        )

    document = normalize(CanonicalDocument(blocks=tuple(blocks)))
    validate_seasonal_document(document, manifest, calendar=())
    return document


def _inline_text(inlines: tuple[Inline, ...]) -> str:
    return "".join(item.text for item in inlines if isinstance(item, Text)).strip()


def _inline_citations(inlines: tuple[Inline, ...]) -> set[UUID]:
    return {item.source_id for item in inlines if isinstance(item, Citation)}


def _list_citations(list_block: ListBlock) -> set[UUID]:
    found: set[UUID] = set()
    for item in list_block.items:
        found.update(_inline_citations(item.content))
        for child in item.children:
            found.update(_list_citations(child))
    return found


def validate_seasonal_document(
    document: CanonicalDocument,
    manifest: s.EvidenceManifest,
    *,
    calendar: list[dict[str, Any]] | tuple[dict[str, Any], ...] = (),
) -> None:
    """Enforce citation integrity, headline+body structure, headline grounding, and season-mode rules."""
    if not has_prose(document):
        raise ValueError("Report document must contain non-empty prose")

    validate_citations(document, manifest.citations)

    blocks = document.blocks
    if not blocks or not isinstance(blocks[0], Heading) or blocks[0].level != 2:
        raise ValueError("Seasonal report must begin with a level-2 Heading headline")
    if not _inline_text(blocks[0].content):
        raise ValueError("Seasonal report headline must contain non-empty text")

    headline_citations = _inline_citations(blocks[0].content)
    body_citations: set[UUID] = set()
    body_prose_blocks = 0
    in_limitations = False

    for block in blocks[1:]:
        if isinstance(block, Heading) and block.level == 3:
            heading_label = _inline_text(block.content).lower()
            if heading_label.startswith("limitation"):
                in_limitations = True
                continue
        if isinstance(block, Heading):
            text_val = _inline_text(block.content)
            if text_val and not in_limitations:
                body_prose_blocks += 1
            body_citations.update(_inline_citations(block.content))
        elif isinstance(block, Paragraph):
            text_val = _inline_text(block.content)
            if text_val and not in_limitations:
                body_prose_blocks += 1
            if not in_limitations:
                body_citations.update(_inline_citations(block.content))
        elif isinstance(block, ListBlock):
            has_item_text = any(_inline_text(i.content) for i in block.items)
            if has_item_text and not in_limitations:
                body_prose_blocks += 1
            if not in_limitations:
                body_citations.update(_list_citations(block))

    if body_prose_blocks == 0:
        raise ValueError("Seasonal report must include at least one non-empty body paragraph")

    if headline_citations and not (headline_citations <= body_citations):
        raise ValueError(
            "headline_sources_not_in_body: headline citations must also be cited in the report body"
        )

    # Check calendar mode compatibility across all cited signals when calendar is restricted.
    if calendar:
        eligible_modes = {
            str(entry.get("mode"))
            for entry in calendar
            if entry.get("mode") and entry.get("mode") != "excluded"
        }
        if not eligible_modes:
            raise ValueError("ineligible_season: all seasonal cycles are excluded")
        detail_by_uuid = {d.source_id: d for d in manifest.signal_details}
        all_cited = headline_citations | body_citations
        for src_id in all_cited:
            detail = detail_by_uuid.get(src_id)
            if detail is None:
                raise ValueError(f"unknown_evidence:{src_id}")
            if detail.readability == "unreadable":
                raise ValueError(f"unreadable_evidence:{detail.evidence_id}")
            if eligible_modes == {"past_only"} and detail.product_kind != "observed":
                raise ValueError(f"postseason_non_observed:{detail.evidence_id}")
            if eligible_modes == {"future_only"} and detail.product_kind not in (
                "forecast",
                "mixed",
            ):
                raise ValueError(f"preseason_non_future:{detail.evidence_id}")
