"""Domain errors, optimistic concurrency guards, and Seasonal `Report` <-> `CanonicalDocument` projection & validation."""

from __future__ import annotations

from collections.abc import Sequence
from difflib import SequenceMatcher
from typing import Any, NoReturn
from uuid import UUID

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.identity import canonical_sha256
from app.services.seasonal_outlook.science import report_contract as rc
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


def extract_paragraph_season_bindings(
    report: dict[str, Any],
) -> tuple[s.ParagraphSeasonBinding, ...]:
    bindings: list[s.ParagraphSeasonBinding] = []
    idx = 0
    for paragraph in report.get("paragraphs", []):
        if not str(paragraph.get("text", "")).strip():
            continue
        sids = tuple(str(sid) for sid in paragraph.get("season_ids", []) if str(sid).strip())
        if sids:
            bindings.append(s.ParagraphSeasonBinding(paragraph_index=idx, season_ids=sids))
        idx += 1
    return tuple(bindings)


def report_to_canonical_document(
    report: dict[str, Any],
    manifest: s.EvidenceManifest,
    *,
    calendar: Sequence[dict[str, Any]] = (),
    allow_uncited_body_paragraphs: bool = False,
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
    bindings = extract_paragraph_season_bindings(report)
    validate_seasonal_document(
        document,
        manifest,
        calendar=calendar,
        paragraph_season_ids=bindings,
        allow_uncited_body_paragraphs=allow_uncited_body_paragraphs,
    )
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


def factual_body_paragraphs(document: CanonicalDocument) -> list[Paragraph]:
    """Return non-empty factual `Paragraph` blocks appearing after the H2 headline and before `### Limitations`."""
    paragraphs: list[Paragraph] = []
    in_limitations = False
    for block in document.blocks[1:]:
        if isinstance(block, Heading) and block.level == 3:
            if _inline_text(block.content).lower().startswith("limitation"):
                in_limitations = True
                continue
        if in_limitations:
            continue
        if isinstance(block, Paragraph) and _inline_text(block.content):
            paragraphs.append(block)
    return paragraphs


def _norm_compare(text: str) -> str:
    return " ".join(text.lower().split())


def resolve_paragraph_season_ids(
    document: CanonicalDocument,
    *,
    explicit_bindings: Sequence[s.ParagraphSeasonBinding] | None = None,
    previous_document: CanonicalDocument | None = None,
    previous_bindings: Sequence[s.ParagraphSeasonBinding] = (),
) -> tuple[s.ParagraphSeasonBinding, ...]:
    """Resolve per-paragraph `season_ids` bindings across manual edits without altering shared `CanonicalDocument`."""
    if explicit_bindings is not None:
        return tuple(sorted(explicit_bindings, key=lambda b: b.paragraph_index))
    if not previous_bindings:
        return ()

    new_paras = factual_body_paragraphs(document)
    sorted_prev = tuple(sorted(previous_bindings, key=lambda b: b.paragraph_index))
    if len(new_paras) == len(sorted_prev) and {
        b.paragraph_index for b in sorted_prev
    } == set(range(len(new_paras))):
        return sorted_prev

    if previous_document is None:
        return ()

    old_paras = factual_body_paragraphs(previous_document)
    old_by_idx = {b.paragraph_index: b.season_ids for b in sorted_prev}
    old_texts = [_norm_compare(_inline_text(p.content)) for p in old_paras]
    used_old: set[int] = set()
    resolved: list[s.ParagraphSeasonBinding] = []

    for new_idx, para in enumerate(new_paras):
        new_norm = _norm_compare(_inline_text(para.content))
        best_idx: int | None = None
        best_score = 0.0
        for old_idx, old_norm in enumerate(old_texts):
            if old_idx in used_old or old_idx not in old_by_idx:
                continue
            if new_norm == old_norm:
                best_idx = old_idx
                best_score = 1.0
                break
            score = SequenceMatcher(None, new_norm, old_norm).ratio()
            if score > best_score:
                best_score = score
                best_idx = old_idx
        if best_idx is not None and best_score >= 0.55:
            used_old.add(best_idx)
            resolved.append(
                s.ParagraphSeasonBinding(
                    paragraph_index=new_idx,
                    season_ids=old_by_idx[best_idx],
                )
            )
    return tuple(resolved)


def validate_seasonal_document(
    document: CanonicalDocument,
    manifest: s.EvidenceManifest,
    *,
    calendar: Sequence[dict[str, Any]] = (),
    paragraph_season_ids: Sequence[s.ParagraphSeasonBinding] = (),
    allow_uncited_body_paragraphs: bool = False,
    legacy_compat: bool = False,
    require_complete_paragraph_bindings: bool = False,
) -> None:
    """Enforce citation integrity, headline+body structure, headline grounding, and per-paragraph season-mode rules."""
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
    factual_paragraphs: list[Paragraph] = []
    in_limitations = False

    for block in blocks[1:]:
        if isinstance(block, Heading) and block.level == 3:
            heading_label = _inline_text(block.content).lower()
            if heading_label.startswith("limitation"):
                in_limitations = True
                continue
        if isinstance(block, Heading):
            text_val = _inline_text(block.content)
            if not in_limitations:
                if text_val:
                    body_prose_blocks += 1
                body_citations.update(_inline_citations(block.content))
        elif isinstance(block, Paragraph):
            text_val = _inline_text(block.content)
            if not in_limitations:
                if text_val:
                    body_prose_blocks += 1
                    para_idx = len(factual_paragraphs)
                    factual_paragraphs.append(block)
                    para_cites = _inline_citations(block.content)
                    if not legacy_compat and not allow_uncited_body_paragraphs and not para_cites:
                        raise ValueError(
                            f"uncited_body_paragraph: body paragraph {para_idx} must cite at least one frozen map signal"
                        )
                body_citations.update(_inline_citations(block.content))
        elif isinstance(block, ListBlock):
            has_item_text = any(_inline_text(i.content) for i in block.items)
            if not in_limitations:
                if has_item_text:
                    body_prose_blocks += 1
                body_citations.update(_list_citations(block))

    if body_prose_blocks == 0:
        raise ValueError("Seasonal report must include at least one non-empty body paragraph")

    if not legacy_compat and not headline_citations:
        raise ValueError(
            "headline_missing_citations: headline must include at least one valid signal citation"
        )

    if headline_citations and not (headline_citations <= body_citations):
        raise ValueError(
            "headline_sources_not_in_body: headline citations must also be cited in the report body"
        )

    # Enforce calendar mode & per-paragraph season_ids compatibility across all cited signals.
    if calendar:
        modes = {
            str(entry["season_id"]): str(entry["mode"])
            for entry in calendar
            if entry.get("season_id") and entry.get("mode")
        }
        eligible_modes = {m for m in modes.values() if m != "excluded"}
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
            if not any(
                rc.is_product_compatible_with_mode(detail.product_kind, mode)
                for mode in eligible_modes
            ):
                if eligible_modes == {"past_only"}:
                    raise ValueError(f"postseason_non_observed:{detail.evidence_id}")
                if eligible_modes == {"future_only"}:
                    raise ValueError(f"preseason_non_future:{detail.evidence_id}")
                raise ValueError(f"incompatible_product_kind:{detail.evidence_id}")

        bindings_by_idx: dict[int, tuple[str, ...]] = {}
        for binding in paragraph_season_ids:
            if binding.paragraph_index in bindings_by_idx:
                raise ValueError(
                    f"duplicate_paragraph_season_binding:{binding.paragraph_index}"
                )
            if binding.paragraph_index >= len(factual_paragraphs):
                raise ValueError(
                    f"out_of_range_paragraph_season_binding:{binding.paragraph_index}"
                )
            for sid in binding.season_ids:
                mode = modes.get(sid)
                if mode is None or mode == "excluded":
                    raise ValueError(f"ineligible_season:{sid}")
            bindings_by_idx[binding.paragraph_index] = binding.season_ids

        if require_complete_paragraph_bindings and set(bindings_by_idx) != set(
            range(len(factual_paragraphs))
        ):
            raise ValueError(
                "incomplete_paragraph_season_bindings: every factual body paragraph must specify valid season_ids"
            )

        for idx, para in enumerate(factual_paragraphs):
            para_cites = _inline_citations(para.content)
            bound_sids = bindings_by_idx.get(idx)
            if bound_sids is not None:
                for src_id in para_cites:
                    detail = detail_by_uuid[src_id]
                    for sid in bound_sids:
                        err_code = rc.mode_incompatibility_code(
                            detail.product_kind, modes[sid]
                        )
                        if err_code is not None:
                            raise ValueError(f"{err_code}:{detail.evidence_id}")
            elif (
                "past_and_future" not in eligible_modes
                and eligible_modes == {"past_only", "future_only"}
                and para_cites
            ):
                para_kinds = {detail_by_uuid[src_id].product_kind for src_id in para_cites}
                if "observed" in para_kinds and (para_kinds & {"forecast", "mixed"}):
                    raise ValueError(
                        "mixed_mode_paragraph_conflict: a paragraph cannot combine observed and forecast/mixed signals when no past_and_future cycle is active"
                    )
