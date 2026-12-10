"""Pure deterministic multilingual Market Bulletin assembly from immutable report inputs."""

from __future__ import annotations

import re
from typing import Any
from uuid import UUID

from app.services.market_monitor.hitl.analytical_schemas import (
    BasketDefinitionsTable,
    MarketBulletinAnalysisProfile,
)
from app.services.market_monitor.hitl.preparation import read_json
from app.services.market_monitor.hitl.report_models import (
    ReportColumn,
    ReportContent,
    ReportDocument,
    ReportFigure,
    ReportNote,
    ReportReference,
    ReportTable,
    ReportText,
    ReportTitle,
)
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import (
    AcknowledgedFailure,
    PreparedFigure,
    ReportInputs,
    ReportUnitInput,
)
from app.services.market_monitor.i18n import format_month_label, t
from app.shared.documents.rich_text.codec import (
    content_hash,
    report_blocks,
    source_ids,
    validate_citations,
)
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.persistence.ports import StorageConflict

_BASKET_COLUMN_WIDTHS: dict[str, float] = {
    "basket": 1.2,
    "description": 1.4,
    "scope": 1.0,
    "composition": 1.6,
}

_PROVIDER_DISPLAY_NAMES: dict[str, str] = {
    "reliefweb": "ReliefWeb",
    "seerist": "Seerist",
}

_RAW_ACK_LIMITATION_RE = re.compile(
    r"^(?P<provider>[a-zA-Z0-9_-]+):\s*(?P<code>[^;]+);\s*continued by analyst decision$"
)


def _lookup_failed_outcome(
    deps: MarketBulletinRuntime,
    inputs: ReportInputs,
    ack: AcknowledgedFailure,
) -> tuple[str, str] | None:
    repo = getattr(deps, "repository", None)
    if repo is None:
        return None
    try:
        stored = repo.read("source_outcomes", f"{ack.outcome_id}:{ack.outcome_revision}")
        if isinstance(stored, dict) and stored.get("provider"):
            return (
                str(stored["provider"]),
                str(stored.get("diagnostic_code") or "unavailable"),
            )
        evidence_raw = repo.read("evidence", inputs.evidence_version_id)
        if isinstance(evidence_raw, dict):
            for outcome in evidence_raw.get("source_outcomes", ()):
                if (
                    isinstance(outcome, dict)
                    and str(outcome.get("outcome_id")) == str(ack.outcome_id)
                    and outcome.get("revision") == ack.outcome_revision
                ):
                    return (
                        str(outcome.get("provider") or "external_context"),
                        str(outcome.get("diagnostic_code") or "unavailable"),
                    )
    except Exception:  # noqa: BLE001
        return None
    return None


def assemble_report(
    deps: MarketBulletinRuntime,
    inputs: ReportInputs,
) -> ReportDocument:
    """Assemble a complete localized `ReportDocument` with zero LLM calls and zero DB writes."""
    if (
        inputs.preparation.profile is None
        or inputs.preparation.basket_definitions_table is None
        or inputs.preparation.figure_jobs is None
    ):
        raise StorageConflict("report_evidence_incomplete")

    lang = inputs.language
    display_period = (
        inputs.time_period
        if lang == "en"
        else format_month_label(inputs.time_period, lang)
    )
    resolved_title = (inputs.title or "").strip() or (
        f"{t(lang, 'report.title')} - {inputs.country} - {display_period}"
    )

    profile = MarketBulletinAnalysisProfile.model_validate(
        read_json(deps.artifacts, inputs.preparation.profile)
    )
    basket_table = BasketDefinitionsTable.model_validate(
        read_json(deps.artifacts, inputs.preparation.basket_definitions_table)
    )
    raw_jobs = read_json(deps.artifacts, inputs.preparation.figure_jobs)
    jobs_by_id: dict[str, dict[str, Any]] = {
        str(job["figure_id"]): dict(job)
        for job in raw_jobs
        if isinstance(job, dict) and job.get("figure_id")
    }

    ordered_units = sorted(inputs.units, key=lambda item: item.unit.document_position)
    if (
        len(ordered_units) < 4
        or [u.unit.document_position for u in ordered_units]
        != list(range(len(ordered_units)))
        or ordered_units[0].unit.kind != "highlights"
        or ordered_units[1].unit.kind != "market_overview"
        or ordered_units[2].unit.kind != "commodity_analysis"
        or ordered_units[3].unit.kind != "regional_highlights"
    ):
        raise StorageConflict("report_queue_incomplete")

    blocks: list[ReportContent] = []
    used_figures: set[str] = set()
    cited_ids: set[UUID] = set()
    list_offset = 0

    def emit_unit(value: ReportUnitInput) -> None:
        nonlocal list_offset
        document = CanonicalDocument.model_validate(
            read_json(deps.artifacts, value.canonical_document)
        )
        if content_hash(document) != value.confirmation.content_sha256:
            raise StorageConflict("report_canonical_hash_changed")
        validate_citations(document, inputs.citations)
        cited_ids.update(source_ids(document))

        first = document.blocks[0]
        leading_title = (
            first.type == "heading"
            and all(part.type == "text" for part in first.content)
            and "".join(part.text for part in first.content) == value.unit.title
        )
        if not leading_title:
            blocks.append(
                ReportTitle(text=value.unit.title, unit_id=value.unit.unit_id)
            )
        rich = report_blocks(document)
        max_local_list_id = max((b.list_id or 0 for b in rich), default=0)
        for block in rich:
            if block.list_id is not None:
                block = block.model_copy(
                    update={"list_id": block.list_id + list_offset}
                )
            blocks.append(ReportText(unit_id=value.unit.unit_id, block=block))
        list_offset += max_local_list_id

    def resolve_caption(figure: PreparedFigure, meta: dict[str, Any]) -> str:
        meta_caption = str(meta.get("caption") or "").strip()
        if meta_caption:
            return meta_caption
        job = jobs_by_id.get(figure.figure_id, {})
        job_caption = str(job.get("caption") or "").strip()
        if job_caption:
            return job_caption
        if figure.figure_id.startswith("food_basket_trend_"):
            role = (
                "secondary"
                if figure.figure_id.endswith("_secondary")
                else "primary"
            )
            row = next(
                (r for r in basket_table.rows if r.basket_role == role), None
            )
            if row is not None:
                return t(
                    lang,
                    "figure.basket_trend_role",
                    basket=row.basket_name,
                    scope=row.scope_label,
                )
            return t(lang, "figure.food_basket_trend")
        if figure.figure_id.startswith("regional_comparison_"):
            role = (
                "secondary"
                if figure.figure_id.endswith("_secondary")
                else "primary"
            )
            row = next(
                (r for r in basket_table.rows if r.basket_role == role), None
            )
            if row is not None:
                return t(
                    lang,
                    "figure.basket_regional_role",
                    basket=row.basket_name,
                    scope=row.scope_label,
                    period=format_month_label(inputs.time_period, lang),
                )
        meta_title = str(meta.get("title") or "").strip()
        if meta_title:
            return meta_title
        job_title = str(job.get("title") or "").strip()
        if job_title:
            return job_title
        return figure.figure_id.replace("_", " ")

    def emit_figure(figure: PreparedFigure) -> None:
        if figure.figure_id in used_figures:
            return
        if figure.status == "not_applicable":
            used_figures.add(figure.figure_id)
            return
        if (
            figure.status != "ready"
            or figure.image is None
            or figure.input_data is None
            or figure.metadata is None
        ):
            raise StorageConflict("report_figure_missing")
        deps.artifacts.read_verified(figure.image)
        deps.artifacts.read_verified(figure.input_data)
        meta_raw = read_json(deps.artifacts, figure.metadata)
        meta = dict(meta_raw) if isinstance(meta_raw, dict) else {}
        caption = resolve_caption(figure, meta)
        used_figures.add(figure.figure_id)
        blocks.append(
            ReportFigure(
                figure_id=figure.figure_id,
                image=figure.image,
                caption=caption,
                alt_text=caption,
                section_ids=figure.section_ids,
            )
        )

    figures = inputs.preparation.figures
    figures_by_id = {f.figure_id: f for f in figures}
    secondary_included = bool(profile.basket_context.secondary_included)

    def emit_section_figures(unit_item: ReportUnitInput) -> None:
        sec_id = unit_item.unit.section_id
        uid = unit_item.unit.unit_id
        unit_fig_ids = set(unit_item.unit.figure_ids)
        for fig in figures:
            if fig.figure_id in used_figures:
                continue
            if (
                not secondary_included
                and fig.figure_id.endswith("_secondary")
            ):
                used_figures.add(fig.figure_id)
                continue
            if (
                sec_id in fig.section_ids
                or uid in fig.unit_ids
                or fig.figure_id in unit_fig_ids
            ):
                emit_figure(fig)

    # 1. Highlights (document_position == 0)
    emit_unit(ordered_units[0])

    # 2. Food Basket Definitions & Trend Figures
    basket_heading = t(lang, "section.BASKET_DEFINITIONS")
    blocks.append(ReportTitle(text=basket_heading))
    columns = tuple(
        ReportColumn(
            key=col_key,
            label=basket_table.headers.get(col_key)
            or t(lang, f"basket.table.header.{col_key}"),
            width_hint=_BASKET_COLUMN_WIDTHS.get(col_key, 1.0),
            alignment="left",
        )
        for col_key in basket_table.columns
    )
    blocks.append(
        ReportTable(
            title=basket_heading,
            columns=columns,
            rows=basket_table.display_rows,
        )
    )
    if "food_basket_trend_primary" in figures_by_id:
        emit_figure(figures_by_id["food_basket_trend_primary"])
    if "food_basket_trend_secondary" in figures_by_id:
        if secondary_included:
            emit_figure(figures_by_id["food_basket_trend_secondary"])
        else:
            used_figures.add("food_basket_trend_secondary")

    # 3. Market Overview (document_position == 1)
    emit_unit(ordered_units[1])

    # 4. Commodity Analysis (document_position == 2) + commodity_trends_* figures
    emit_unit(ordered_units[2])
    emit_section_figures(ordered_units[2])

    # 5. Regional Highlights (document_position == 3) + regional_comparison_* figures
    emit_unit(ordered_units[3])
    emit_section_figures(ordered_units[3])

    # 6. Confirmed Optional Modules (document_position == 4..k+3) + mapped module figures
    for mod_unit in ordered_units[4:]:
        emit_unit(mod_unit)
        emit_section_figures(mod_unit)

    # 7. Methodology & Limitations
    blocks.append(ReportTitle(text=t(lang, "section.METHODOLOGY_AND_LIMITATIONS")))
    blocks.append(
        ReportNote(
            text=t(
                lang,
                "report.methodology_statement",
                currency=inputs.currency_code,
                period=display_period,
            ),
            role="methodology",
        )
    )

    raw_ack_pairs: list[tuple[str, str]] = []
    filtered_input_limitations: list[str] = []
    for text_item in inputs.limitations:
        cleaned = str(text_item or "").strip()
        if not cleaned:
            continue
        match = _RAW_ACK_LIMITATION_RE.match(cleaned)
        if match and inputs.acknowledged_failures:
            raw_ack_pairs.append(
                (match.group("provider").strip(), match.group("code").strip())
            )
            continue
        filtered_input_limitations.append(cleaned)

    ack_notes: list[str] = []
    for idx, ack in enumerate(inputs.acknowledged_failures):
        resolved_pair = _lookup_failed_outcome(deps, inputs, ack)
        if resolved_pair is None and idx < len(raw_ack_pairs):
            resolved_pair = raw_ack_pairs[idx]
        provider_key, diag_code = resolved_pair or ("external_context", "unavailable")
        provider_label = _PROVIDER_DISPLAY_NAMES.get(
            provider_key.lower(), provider_key
        )
        ack_notes.append(
            t(
                lang,
                "report.acknowledged_source_failure",
                provider=provider_label,
                diagnostic_code=diag_code,
            )
        )

    module_limitations = [
        str(mod.limitation).strip()
        for mod in profile.modules.values()
        if mod.requested
        and mod.status == "not_applicable"
        and str(mod.limitation or "").strip()
    ]
    figure_limitations = [
        str(fig.reason).strip()
        for fig in figures
        if fig.status == "not_applicable"
        and not (not secondary_included and fig.figure_id.endswith("_secondary"))
        and str(fig.reason or "").strip()
    ]
    all_limitations = [
        *filtered_input_limitations,
        *(str(lim.message).strip() for lim in profile.limitations if str(lim.message).strip()),
        *module_limitations,
        *figure_limitations,
        *ack_notes,
    ]
    for lim_text in dict.fromkeys(all_limitations):
        blocks.append(ReportNote(text=lim_text, role="limitation"))

    # 8. References (inline-cited sources only, preserving frozen S# labels)
    cited_citations = tuple(
        citation for citation in inputs.citations if citation.source_id in cited_ids
    )
    if cited_citations:
        blocks.append(ReportTitle(text=t(lang, "section.REFERENCES")))
        blocks.extend(ReportReference(source=citation) for citation in cited_citations)

    return ReportDocument(
        snapshot_id=inputs.snapshot_id,
        language=lang,
        title=resolved_title,
        blocks=tuple(blocks),
    )
