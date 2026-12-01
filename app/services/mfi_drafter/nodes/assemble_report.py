"""Pure deterministic assembly from accepted immutable inputs; no preparation calls."""

from app.services.mfi_drafter.preparation_service import read_json
from app.services.mfi_drafter.report_models import (
    ReportColumn,
    ReportDocument,
    ReportFigure,
    ReportNote,
    ReportReference,
    ReportTable,
    ReportText,
    ReportTitle,
)
from app.shared.documents.rich_text.codec import (
    content_hash,
    report_blocks,
    source_ids,
    validate_citations,
)
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.persistence.ports import StorageConflict

METHODOLOGY = (
    "Scores and tables follow databridge-current. Summaries are unweighted descriptions "
    "of assessed markets and are not population-representative country estimates."
)


def assemble_report(deps, inputs):
    profile = read_json(deps.artifacts, inputs.preparation.profile)
    annex = read_json(deps.artifacts, inputs.preparation.annex)
    blocks, used, cited_ids, list_offset = [], set(), set(), 0

    def unit(value):
        nonlocal list_offset
        document = CanonicalDocument.model_validate(
            read_json(deps.artifacts, value.canonical_document)
        )
        if content_hash(document) != value.confirmation.content_sha256:
            raise StorageConflict("report_canonical_hash_changed")
        validate_citations(document, inputs.citations)
        cited_ids.update(source_ids(document))
        first = document.blocks[0]
        # Preserve an analyst's exact leading heading (including its marks).
        # Outline metadata still owns the unit title; do not print it twice.
        leading_title = (
            first.type == "heading"
            and all(part.type == "text" for part in first.content)
            and "".join(part.text for part in first.content) == value.unit.title
        )
        if not leading_title:
            blocks.append(ReportTitle(text=value.unit.title, unit_id=value.unit.unit_id))
        rich = report_blocks(document)
        for block in rich:
            if block.list_id is not None:
                block = block.model_copy(update={"list_id": block.list_id + list_offset})
            blocks.append(ReportText(unit_id=value.unit.unit_id, block=block))
        list_offset += max((b.list_id or 0 for b in rich), default=0)

    def figure(value):
        if value.figure_id in used:
            return
        used.add(value.figure_id)
        if value.status == "not_applicable":
            blocks.append(
                ReportNote(
                    text=f"{value.figure_id.replace('_', ' ')}: {value.reason}", role="limitation"
                )
            )
            return
        if value.status != "ready" or not value.image:
            raise StorageConflict("report_figure_missing")
        deps.artifacts.read_verified(value.image)
        meta = read_json(deps.artifacts, value.metadata)
        caption = value.figure_id.replace("_", " ")
        if value.figure_id == "geographic_map":
            caption = (
                "Stored assessed-market MFI scores in the assessed area. Colours show scores on the 0–10 scale; "
                "numbered callouts identify selected markets in selection order and match the side legend."
            )
            if "located_market_count" in meta:
                caption += f" Coordinates available for {meta['located_market_count']}/{meta['total_market_count']} assessed markets."
            caption += " " + " ".join(
                v
                for v in meta.get("limitations", [])
                if not v.startswith("Coordinates available for")
            )
        blocks.append(
            ReportFigure(
                figure_id=value.figure_id,
                image=value.image,
                caption=caption,
                alt_text=caption,
                dimension_ids=value.dimension_ids,
                market_keys=value.market_keys,
            )
        )

    ordered = sorted(inputs.units, key=lambda v: v.unit.document_position)
    for value in ordered[:2]:
        unit(value)
    blocks.append(ReportTitle(text="Assessment overview"))
    blocks.append(
        ReportNote(
            text=f"Assessment period: {inputs.assessment_period.start} to {inputs.assessment_period.end}",
            role="metadata",
        )
    )
    blocks.append(ReportNote(text=METHODOLOGY, role="methodology"))
    # Same retained overview projection and precision as pinned report.py.
    blocks.append(
        ReportTable(
            title="Dimension scores across assessed markets",
            columns=(
                ReportColumn(key="dimension", label="Dimension", width_hint=3),
                ReportColumn(key="mean", label="Mean /10", alignment="right"),
                ReportColumn(key="markets", label="Markets", alignment="right"),
            ),
            rows=tuple(
                (
                    d["dimension"],
                    f"{d['statistics']['mean']:.2f}",
                    str(d["statistics"]["denominator"]),
                )
                for d in profile["dimensions"]
            ),
        )
    )
    figures = inputs.preparation.figures
    for identity in ("mfi_radar", "market_score_ranking", "geographic_map", "overview_table"):
        for value in figures:
            if value.figure_id == identity:
                figure(value)
    for value in ordered[2:]:
        unit(value)
        for chart in figures:
            if (
                value.unit.unit_id in chart.unit_ids
                or value.unit.dimension_id
                and value.unit.dimension_id in chart.dimension_ids
                or value.unit.market_key
                and value.unit.market_key in chart.market_keys
            ):
                figure(chart)
    remaining = [v for v in figures if v.figure_id not in used]
    if remaining:
        blocks.append(ReportTitle(text="Additional assessment figures"))
        for value in remaining:
            figure(value)
    for value in annex:
        kind = value["type"]
        if kind == "heading":
            blocks.append(ReportTitle(text=value["text"], level=max(1, value["level"] - 1)))
        elif kind == "table":
            meta = value["meta"]
            columns = tuple(ReportColumn.model_validate(c) for c in meta["column_specs"])
            blocks.append(
                ReportTable(
                    title=value["text"],
                    columns=columns,
                    rows=tuple(
                        tuple(str(row["values"][c.key]) for c in columns) for row in meta["rows"]
                    ),
                    coverage_requirement_ids=tuple(meta.get("coverage_requirement_ids", [])),
                )
            )
        elif kind in {"paragraph", "methodology_note", "limitation_box"}:
            blocks.append(
                ReportNote(
                    text=value["text"],
                    role="limitation" if kind == "limitation_box" else "paragraph",
                )
            )
        else:
            raise StorageConflict("unsupported_annex_block")
    blocks.append(ReportTitle(text="Methodology and limitations"))
    blocks.append(ReportNote(text=METHODOLOGY, role="methodology"))
    limitations = [*inputs.limitations, *(v["message"] for v in profile.get("limitations", []))]
    for text in dict.fromkeys(limitations):
        blocks.append(ReportNote(text=text, role="limitation"))
    cited_citations = tuple(v for v in inputs.citations if v.source_id in cited_ids)
    if cited_citations:
        blocks.append(ReportTitle(text="References"))
        blocks.extend(ReportReference(source=v) for v in cited_citations)
    return ReportDocument(snapshot_id=inputs.snapshot_id, title=inputs.title, blocks=tuple(blocks))
