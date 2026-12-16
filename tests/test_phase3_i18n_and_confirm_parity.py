"""Phase 3 tests for Market Bulletin multilingual diacritics, non-destructive normalization,
zero English leaks, and MB-7.2 human confirmation parity (+ MB-012 LLM list validation).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.services.market_monitor import contracts, drafting
from app.services.market_monitor.i18n import (
    GLOSSARY,
    LANGUAGE_NAMES,
    STRINGS,
    locale_instruction,
    localize_axis_label,
    normalize_generated_text,
    resolve_report_language,
    t,
)
from app.services.market_monitor.render_worker import _FIVE_YEAR_LABELS
from app.services.market_monitor.report_models import SourceCitation
from app.services.market_monitor.schemas import (
    AssessmentPeriod,
    ConfirmUnitCommand,
    EvidenceManifest,
    PreparationChecks,
    ReportSession,
    ReviewUnit,
    SessionStatus,
    SourceOutcome,
    SourceRecord,
    UnitStatus,
)
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    ListBlock,
    ListItem,
    Paragraph,
    Text,
)
from app.services.market_monitor.model_contracts import ModelRequest
from app.shared.llm.structured import ModelFailure
from app.shared.types import ArtifactRef


def test_authentic_diacritics_and_zero_banned_ascii_tokens() -> None:
    fr_blob = " ".join([*STRINGS["fr"].values(), *GLOSSARY["fr"].values()])
    es_blob = " ".join([*STRINGS["es"].values(), *GLOSSARY["es"].values()])

    for banned in (
        "Suivi des marches",
        "Betail",
        "Methodologie",
        "Regions selectionnees",
        "Panier / role",
        "Portee",
        "livestock-to-cereal",
        "betail/cereales",
        "prix administres",
        "fuel_energy",
        "exchange_rate",
        "livestock_animal_products",
        "labour_market",
        "currency_code",
    ):
        assert banned not in fr_blob, f"Unexpected ASCII/banned token in fr: {banned!r}"

    for banned in (
        "Analisis de productos",
        "Metodologia y limitaciones",
        "Descripcion",
        "Ambito",
        "Composicion",
        "Azucar",
        "ganado/cereales",
        "precios administrados",
        "fuel_energy",
        "exchange_rate",
        "livestock_animal_products",
        "labour_market",
    ):
        assert banned not in es_blob, f"Unexpected ASCII/banned token in es: {banned!r}"

    assert _FIVE_YEAR_LABELS["es"] == ("Promedio 5 años", "Rango 5 años")
    assert LANGUAGE_NAMES["fr"] == "français"
    assert LANGUAGE_NAMES["es"] == "español"
    assert "Utilisez le formatage français" in locale_instruction("fr")
    assert "Utilice el formato español" in locale_instruction("es")
    assert "wholesale" not in t("en", "report.methodology_statement").lower()


def test_expanded_iso3_default_languages_and_axis_localization() -> None:
    for country in ("Benin", "Morocco", "Tunisia", "Togo", "Algeria", "Gabon"):
        assert resolve_report_language(country, "auto")["language"] == "fr"
    for country in ("Argentina", "Chile", "Mexico", "Peru", "Costa Rica", "Dominican Republic"):
        assert resolve_report_language(country, "auto")["language"] == "es"

    assert localize_axis_label("SDG/Litre", "fr") == "SDG/litre"
    assert localize_axis_label("SDG/Litre", "es") == "SDG/litro"
    assert localize_axis_label("SDG/day", "fr") == "SDG/jour"
    assert localize_axis_label("SDG/day", "es") == "SDG/día"
    assert localize_axis_label("SDG/Head", "fr") == "SDG/tête"
    assert localize_axis_label("SDG/Head", "es") == "SDG/cabeza"
    assert localize_axis_label("SDG/Gallon", "es") == "SDG/galón"
    assert localize_axis_label("SDG/piece", "fr") == "SDG/pièce"
    assert localize_axis_label("SDG/piece", "es") == "SDG/unidad"


def test_normalize_generated_text_preserves_exact_precision_and_shields_basket_names() -> None:
    text = "The MEB 2.50 kg rose 0.25 USD (+0.05%) from 1,234.56 USD while integer 10 USD held."
    out_fr, warns_fr = normalize_generated_text(
        text,
        "fr",
        protected_phrases=("MEB 2.50 kg",),
    )
    assert warns_fr == []
    assert "MEB 2.50 kg" in out_fr
    assert "0,25 USD" in out_fr
    assert "+0,05 %" in out_fr
    assert "1 234,56 USD" in out_fr
    assert "10 USD" in out_fr
    assert "0,2 USD" not in out_fr
    assert "0,0 %" not in out_fr

    out_es, warns_es = normalize_generated_text(
        text,
        "es",
        protected_phrases=("MEB 2.50 kg",),
    )
    assert warns_es == []
    assert "MEB 2.50 kg" in out_es
    assert "0,25 USD" in out_es
    assert "+0,05 %" in out_es
    assert "1.234,56 USD" in out_es
    assert "10 USD" in out_es


def _fixture_confirm_objects():
    now = datetime.now(timezone.utc)
    sess_id = uuid4()
    ev_id = uuid4()
    unit_id = uuid4()
    src_id = uuid4()
    ref = ArtifactRef(
        artifact_id=uuid4(),
        sha256="a" * 64,
        mime_type="application/json",
        size=10,
    )
    citation = SourceCitation(
        source_id=src_id,
        label="S1",
        title="WFP Market Update",
        provider="reliefweb",
        published_date="2026-03-01",
    )
    unit = ReviewUnit(
        session_id=sess_id,
        unit_id=unit_id,
        revision=2,
        section_id="commodity_analysis",
        kind="commodity_analysis",
        title="Commodity Analysis",
        drafting_position=0,
        document_position=2,
        evidence_version_id=ev_id,
        status=UnitStatus.REVIEW,
        working_revision_id=uuid4(),
    )
    session = ReportSession(
        session_id=sess_id,
        revision=3,
        created_at=now,
        updated_at=now,
        validated_scope_id=uuid4(),
        scope_sha256="b" * 64,
        country="Sudan",
        iso3="SDN",
        time_period="2026-03",
        language="en",
        locale="en_US",
        currency_code="SDG",
        primary_basket_version_id="bv-1",
        secondary_basket_included=False,
        retrieval_period=AssessmentPeriod(start=now.date(), end=now.date()),
        scope_artifact=ref,
        dataset_artifact=ref,
        configuration_version="mb-config-v1",
        analytical_version="mb-analysis-v1",
        prompt_version="mb-prompt-v1",
        evidence_version_id=ev_id,
        ordered_unit_ids=(unit_id,),
        active_unit_id=unit_id,
        status=SessionStatus.REVIEW,
    )
    manifest = EvidenceManifest(
        evidence_version_id=ev_id,
        session_id=sess_id,
        created_at=now,
        validated_scope_id=session.validated_scope_id,
        scope_sha256="b" * 64,
        analytical_constraints_sha256="c" * 64,
        analytical_profile=ref,
        basket_definitions_table=ref,
        analytical_version="mb-analysis-v1",
        source_outcomes=(
            SourceOutcome(
                outcome_id=uuid4(),
                revision=1,
                provider="reliefweb",
                status="succeeded",
                attempt=1,
                completed_at=now,
                request_scope="Sudan 2026-03",
                sources=(
                    SourceRecord(
                        source_id=src_id,
                        provider="reliefweb",
                        provider_document_id="rw-1",
                        title="WFP Market Update",
                        source="WFP",
                        retrieved_at=now,
                        quality="full_text",
                        article=ref,
                    ),
                ),
            ),
            SourceOutcome(
                outcome_id=uuid4(),
                revision=1,
                provider="seerist",
                status="no_results",
                attempt=1,
                completed_at=now,
                request_scope="Sudan 2026-03",
            ),
        ),
        preparation=PreparationChecks(
            analysis_complete=True,
            basket_table_complete=True,
            numerical_tables_complete=True,
            sources_resolved=True,
            context_complete=True,
            applicable_figures_complete=True,
            artifacts_verified=True,
        ),
        citations=(citation,),
    )
    return session, unit, manifest, citation


def test_human_confirm_blocks_insert_graph_and_raw_markers_but_allows_citation_atom() -> None:
    session, unit, manifest, citation = _fixture_confirm_objects()

    def _cmd(doc: CanonicalDocument) -> ConfirmUnitCommand:
        return ConfirmUnitCommand(
            request_id=uuid4(),
            expected_session_revision=session.revision,
            expected_unit_revision=unit.revision,
            expected_evidence_version_id=manifest.evidence_version_id,
            dependencies=(),
            document=doc,
        )

    # 1. [INSERT GRAPH: ...] blocked with 422
    doc_graph = CanonicalDocument(
        blocks=(Paragraph(content=(Text(text="Prices rose [INSERT GRAPH: food_basket_trend_primary]."),)),)
    )
    with pytest.raises(contracts.ContractError) as exc_g:
        contracts.validate_confirmation(_cmd(doc_graph), session, unit, manifest, current_dependencies=())
    assert exc_g.value.status == 422
    assert exc_g.value.error.code == "invalid_confirmation_content"

    # 2. Literal [S1] blocked with 422
    doc_s1 = CanonicalDocument(
        blocks=(Paragraph(content=(Text(text="Prices rose sharply [S1]."),)),)
    )
    with pytest.raises(contracts.ContractError) as exc_s1:
        contracts.validate_confirmation(_cmd(doc_s1), session, unit, manifest, current_dependencies=())
    assert exc_s1.value.status == 422
    assert exc_s1.value.error.code == "invalid_confirmation_content"

    # 3. Literal [@source:...] blocked with 422
    doc_at = CanonicalDocument(
        blocks=(Paragraph(content=(Text(text="Prices rose [@source:abc-123]."),)),)
    )
    with pytest.raises(contracts.ContractError) as exc_at:
        contracts.validate_confirmation(_cmd(doc_at), session, unit, manifest, current_dependencies=())
    assert exc_at.value.status == 422

    # 4. Genuine Citation AST atom passes!
    doc_ok = CanonicalDocument(
        blocks=(
            Paragraph(
                content=(
                    Text(text="Prices rose in March "),
                    Citation(source_id=citation.source_id),
                    Text(text="."),
                )
            ),
        )
    )
    contracts.validate_confirmation(_cmd(doc_ok), session, unit, manifest, current_dependencies=())

    # 5. Decision 6: empty parent ListItem is NOT hard-blocked on human confirm,
    #    but IS rejected in LLM drafting.validate (triggering bounded repair)!
    nested_empty_parent = CanonicalDocument(
        blocks=(
            ListBlock(
                ordered=False,
                items=(
                    ListItem(
                        content=(),
                        children=(
                            ListBlock(
                                ordered=False,
                                items=(ListItem(content=(Text(text="Nested bullet item."),)),),
                            ),
                        ),
                    ),
                ),
            ),
        )
    )
    contracts.validate_confirmation(
        _cmd(nested_empty_parent), session, unit, manifest, current_dependencies=()
    )

    req = ModelRequest(
        profile="mb_draft",
        instructions="sys",
        input_text=json.dumps(
            {
                "unit": {"unit_id": str(unit.unit_id)},
                "analytical_constraints_sha256": manifest.analytical_constraints_sha256,
                "citations": [],
            }
        ),
        response_schema={},
        max_output_tokens=1000,
        timeout_seconds=30,
    )
    bad_llm_json = drafting.DraftOutput(
        unit_id=unit.unit_id,
        analytical_constraints_sha256=manifest.analytical_constraints_sha256,
        document=nested_empty_parent,
    ).model_dump_json()
    with pytest.raises(ModelFailure) as exc_llm:
        drafting.validate(bad_llm_json, req, manifest)
    assert exc_llm.value.code == "draft_validation_failed"
    assert exc_llm.value.retryable is True
