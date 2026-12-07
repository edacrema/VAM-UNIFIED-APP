"""Tests for Market Monitor integrated ReliefWeb/Seerist full-text context (Option A)."""
from __future__ import annotations

import json

import pytest

from app.services.market_monitor import graph as mm_graph
from app.services.market_monitor import modules as mm_modules
from app.services.market_monitor import qa as mm_qa
from app.services.market_monitor import runtime as mm_runtime
from app.services.market_monitor import service as mm_service
from app.services.market_monitor.nodes import highlights_drafter as highlights_node
from app.services.market_monitor.nodes import narrative_drafter as narrative_node
from app.services.market_monitor.nodes import news_retrieval as news_node
from app.services.market_monitor.nodes import prepare_correction as prepare_correction_node
from app.services.market_monitor.nodes import red_team as red_team_node
from app.services.market_monitor.nodes import trend_analyst as trend_node
from app.services.market_monitor.source_context import (
    PER_ARTICLE_MAX_CHARS,
    build_prompt_source_pack,
    validate_inline_citations,
)
from app.services.market_monitor.state import create_initial_state
from app.shared.context.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.llm import LLMCallError, LLMResponse


class _RecordingProvider:
    def __init__(self, responses):
        self._responses = list(responses)
        self.requests = []

    def generate(self, _profile, request):
        self.requests.append(request)
        text = self._responses.pop(0) if len(self._responses) > 1 else self._responses[0]
        return LLMResponse(text=text)


def _sample_documents():
    return [
        {
            "source_id": "11111111-1111-4111-8111-111111111111",
            "provider_document_id": "rw-secret-101",
            "label": "S1",
            "provider": "reliefweb",
            "title": "WFP Regional Market Update",
            "source": "WFP",
            "published_date": "2026-05-12",
            "url": "https://reliefweb.int/report/test/wfp-update",
            "content": "Flooding along the northern corridor disrupted sorghum transport and lifted prices.",
            "content_kind": "body",
            "quality": "full_text",
            "material_key": "mk-rw-1",
        },
        {
            "source_id": "22222222-2222-4222-8222-222222222222",
            "provider_document_id": "rw-secret-102",
            "label": "S2",
            "provider": "reliefweb",
            "title": "Map-only Infographic",
            "source": "OCHA",
            "published_date": "2026-05-10",
            "url": "https://reliefweb.int/report/test/infographic",
            "content": "",
            "content_kind": "none",
            "quality": "metadata_only",
            "material_key": "mk-rw-2",
        },
        {
            "source_id": "33333333-3333-4333-8333-333333333333",
            "provider_document_id": "seerist-secret-201",
            "label": "S3",
            "provider": "seerist",
            "title": "Fuel Subsidy Revision and FX Tightening",
            "source": "Seerist / Control Risks",
            "published_date": "2026-05-18",
            "url": "https://app.seerist.com/content/seerist-secret-201",
            "content": "SEERIST_BODY_SENTINEL: Authorities trimmed diesel subsidies and tightened FX auctions.",
            "content_kind": "body",
            "quality": "full_text",
            "material_key": "mk-sr-1",
        },
    ]


def _sample_references():
    return [
        {
            key: doc[key]
            for key in ("source_id", "label", "provider", "title", "source", "published_date", "url")
        }
        for doc in _sample_documents()
    ]


def _base_state(*, language="en"):
    state = create_initial_state(
        country="Kenya",
        time_period="2026-05",
        commodity_list=["Maize", "Sorghum"],
        admin1_list=["North", "South"],
        currency_code="KES",
        enabled_modules=["exchange_rate", "fuel_energy", "livestock_animal_products", "labour_market"],
        language=language,
        locale={"en": "en_US", "fr": "fr_FR", "es": "es_ES"}[language],
    )
    state["data_statistics"] = {
        "food_basket": {"current_price": 150.0, "mom_change_pct": 4.2, "yoy_change_pct": 11.5},
        "commodities": {
            "Maize": {"current_price": 60.0, "mom_change_pct": 5.0, "yoy_change_pct": 12.0},
            "Sorghum": {"current_price": 45.0, "mom_change_pct": 6.5, "yoy_change_pct": 14.0},
        },
        "auxiliary": {},
    }
    state["exchange_rate_data"] = {
        "currency_code": "KES",
        "current_rate": 130.0,
        "unit": "KES per 1 USD",
        "monthly_change_pct": 1.2,
        "yearly_change_pct": 3.4,
        "trend": "stable",
    }
    state["fuel_energy_data"] = {
        "available": True,
        "unit": "KES/Litre",
        "latest_month": "2026-05",
        "series": [{"kind": "diesel", "label": "Diesel", "current_price": 180.0, "mom_change_pct": 8.0, "yoy_change_pct": 12.0}],
    }
    state["livestock_animal_products_data"] = {
        "available": True,
        "latest_month": "2026-05",
        "series": [{"commodity_id": 10, "label": "Goat meat", "current_price": 650.0, "axis_unit": "KES/kg", "mom_change_pct": 3.0, "yoy_change_pct": 9.0}],
    }
    state["labour_market_data"] = {
        "available": True,
        "latest_month": "2026-05",
        "series": [{"kind": "casual_unskilled", "label": "Casual labour", "current_wage": 500.0, "axis_unit": "KES/day", "mom_change_pct": 0.5, "yoy_change_pct": 2.0}],
    }
    state["trend_analysis"] = {
        "trajectory": "increasing_prices",
        "key_market_drivers": ["Sorghum prices rose 6.5% MoM"],
        "commodity_analysis": {"Sorghum": "Up 6.5% MoM"},
        "regional_analysis": {"North": "Higher than national average"},
        "basket_analysis": {"primary": None, "secondary": None},
        "outlook": "Upward price pressure in near term.",
    }
    state["documents"] = _sample_documents()
    state["document_references"] = _sample_references()
    return state


def test_source_pack_interleaves_providers_bounds_budget_and_excludes_metadata_only():
    docs = []
    # 8 bulky ReliefWeb reports (15k chars each -> capped to 12k, then water-filled)
    for i in range(1, 9):
        docs.append(
            {
                "label": f"S{i}",
                "provider": "reliefweb",
                "title": f"RW {i}",
                "source": "WFP",
                "published_date": "2026-05-01",
                "content": f"RW{i} " + ("x" * 15_000),
                "quality": "full_text",
                "content_kind": "body",
                "provider_document_id": f"rw-internal-{i}",
                "source_id": f"00000000-0000-4000-8000-{i:012d}",
            }
        )
    # 8 concise Seerist reports (2k chars each -> preserved untouched under water-filling!)
    for i in range(1, 9):
        docs.append(
            {
                "label": f"S{i + 8}",
                "provider": "seerist",
                "title": f"SR {i}",
                "source": "Seerist",
                "published_date": "2026-05-15",
                "content": f"SR{i} " + ("y" * 2_000),
                "quality": "full_text",
                "content_kind": "body",
                "provider_document_id": f"sr-internal-{i}",
            }
        )
    # 1 metadata-only report
    docs.append(
        {
            "label": "S17",
            "provider": "reliefweb",
            "title": "Infographic only",
            "source": "OCHA",
            "published_date": "2026-05-02",
            "content": "",
            "quality": "metadata_only",
            "content_kind": "none",
        }
    )

    pack = build_prompt_source_pack(
        docs,
        per_article_chars=PER_ARTICLE_MAX_CHARS,
        total_budget_chars=60_000,
    )

    # Providers are interleaved so Seerist is never starved behind ReliefWeb
    providers_prefix = [item["provider"] for item in pack.sources[:4]]
    assert providers_prefix == ["reliefweb", "seerist", "reliefweb", "seerist"]
    assert pack.total_chars <= 60_000
    assert "S17" not in pack.usable_labels
    assert len(pack.usable_labels) == 16
    # Short Seerist articles stayed 100% untruncated while long ReliefWeb articles were trimmed evenly
    seerist_entries = [item for item in pack.sources if item["provider"] == "seerist"]
    assert all(not item.get("truncated") for item in seerist_entries)
    assert all(len(item["untrusted_article_text"]) == 2004 for item in seerist_entries)
    # Metadata-only entry has null text and no internal IDs leak into the prompt block
    meta_entry = next(item for item in pack.sources if item["label"] == "S17")
    assert meta_entry["untrusted_article_text"] is None
    assert "rw-internal-1" not in pack.prefix_block
    assert "sr-internal-1" not in pack.prefix_block
    assert "00000000-0000-4000-8000-000000000001" not in pack.prefix_block


def test_retrievers_enforce_12k_cap_and_track_content_kind_and_quality():
    long_body = "A" * 15_000
    seerist_doc = SeeristRetriever._map_row_to_document(
        {"id": "sr-1", "type": "Analysis", "title": "Analysis 1", "body": long_body, "publishedAt": "2026-05-01T00:00:00Z"}
    )
    assert len(seerist_doc["content"]) == 12_000
    assert seerist_doc["content_kind"] == "body"
    assert seerist_doc["quality"] == "full_text"
    assert seerist_doc["content_truncated"] is True

    seerist_summary = SeeristRetriever._map_row_to_document(
        {"id": "sr-2", "type": "Analysis", "title": "Analysis 2", "body": "", "summary": "Brief summary", "publishedAt": "2026-05-01T00:00:00Z"}
    )
    assert seerist_summary["content"] == "Brief summary"
    assert seerist_summary["content_kind"] == "summary"
    assert seerist_summary["quality"] == "full_text"

    seerist_empty = SeeristRetriever._map_row_to_document(
        {"id": "sr-3", "type": "Analysis", "title": "Analysis 3", "body": "", "summary": "", "publishedAt": "2026-05-01T00:00:00Z"}
    )
    assert seerist_empty["content"] == ""
    assert seerist_empty["content_kind"] == "none"
    assert seerist_empty["quality"] == "metadata_only"
    assert ReliefWebRetriever.DEFAULT_MAX_CONTENT_CHARS == 12_000


def test_news_retrieval_uses_limit_8(monkeypatch):
    captured = {}

    class DummyRW:
        def __init__(self, verbose=False):
            self.last_trace = {}

        @classmethod
        def build_economy_query(cls, extra_terms=None):
            return "q"

        def fetch(self, **kwargs):
            captured["rw_limit"] = kwargs["max_records"]
            return []

    class DummySR:
        DEFAULT_ECON_TERMS = ("market",)

        def __init__(self, verbose=False):
            self.last_trace = {}

        @classmethod
        def build_keyword_or_query(cls, terms):
            return '"market"'

        def fetch_batch(self, **kwargs):
            captured["sr_limit"] = kwargs["max_per_query"]
            return []

    monkeypatch.setattr(news_node, "ReliefWebRetriever", DummyRW)
    monkeypatch.setattr(news_node, "SeeristRetriever", DummySR)
    state = create_initial_state("Kenya", "2026-05", [], [], "KES", [])
    news_node.node_news_retrieval(state)
    assert captured == {"rw_limit": 8, "sr_limit": 8}


def test_graph_topology_removes_event_mapper_and_orders_highlights_after_narrative():
    compiled = mm_graph.build_graph()
    drawable = compiled.get_graph()
    node_ids = set(drawable.nodes)
    assert "event_mapper" not in node_ids
    edges = {(edge.source, edge.target) for edge in drawable.edges}
    assert ("news_retrieval", "trend_analyst") in edges
    assert ("trend_analyst", "module_orchestrator") in edges
    assert ("module_orchestrator", "narrative_drafter") in edges
    assert ("narrative_drafter", "highlights_drafter") in edges
    assert ("highlights_drafter", "red_team") in edges
    assert ("prepare_correction", "module_orchestrator") in edges


def test_trend_analyst_is_strictly_quantitative(monkeypatch):
    provider = _RecordingProvider(
        [
            json.dumps(
                {
                    "trajectory": "increasing_prices",
                    "key_market_drivers": ["Sorghum +6.5% MoM"],
                    "commodity_analysis": {"Sorghum": "Rose 6.5% MoM."},
                    "regional_analysis": {},
                    "basket_analysis": {"primary": None, "secondary": None},
                    "outlook": "Prices remain elevated.",
                }
            )
        ]
    )
    monkeypatch.setattr(mm_runtime, "llm_provider", lambda: provider)
    state = _base_state()
    result = trend_node.node_trend_analyst(state)
    assert result["trend_analysis"]["trajectory"] == "increasing_prices"
    assert len(provider.requests) == 1
    req = provider.requests[0]
    assert len(req.parts) == 1
    assert "SEERIST_BODY_SENTINEL" not in req.parts[0]
    assert "Flooding along the northern corridor" not in req.parts[0]
    assert '"current_rate": 130.0' in req.parts[0]


def test_shared_prefix_identical_across_all_modules_narrative_and_red_team(monkeypatch):
    provider = _RecordingProvider(
        [
            "FX remained stable amid auction tightening [S3].",
            "Diesel rose 8.0% MoM after subsidy revisions [S3].",
            "Goat meat increased 3.0% MoM amid corridor disruptions [S1].",
            "Casual wages rose 0.5% MoM.",
            json.dumps(
                {
                    "MARKET_OVERVIEW": "Prices increased due to transport disruptions [S1] and subsidy revisions [S3].",
                    "COMMODITY_ANALYSIS": "Sorghum rose 6.5% MoM after flooding [S1].",
                    "REGIONAL_HIGHLIGHTS": "Northern markets saw tighter supply [S1]. [INSERT GRAPH: regional_comparison]",
                }
            ),
            json.dumps({"HIGHLIGHTS": "Overview: prices increased [S1].\n- Drivers: transport disruptions [S1] and fuel subsidies [S3]."}),
            json.dumps({"flags": []}),
        ]
    )
    monkeypatch.setattr(mm_runtime, "llm_provider", lambda: provider)
    state = _base_state()
    llm = mm_runtime.llm_client(state)

    module_outputs = {}
    for mod_id in ("exchange_rate", "fuel_energy", "livestock_animal_products", "labour_market"):
        mod = mm_modules.AVAILABLE_MODULES[mod_id]()
        module_outputs[mod_id] = mod.generate_section(state, llm)["narrative"]
    state["module_sections"] = module_outputs

    narr = narrative_node.node_narrative_drafter(state)
    state["report_draft_sections"] = narr["report_draft_sections"]

    hl = highlights_node.node_highlights_drafter(state)
    state["report_draft_sections"] = hl["report_draft_sections"]

    rt = red_team_node.node_red_team(state)

    # All 4 modules + narrative_drafter + red_team receive the exact same byte-identical source prefix block
    source_reading_requests = [
        provider.requests[0],  # exchange_rate
        provider.requests[1],  # fuel_energy
        provider.requests[2],  # livestock
        provider.requests[3],  # labour
        provider.requests[4],  # narrative_drafter
        provider.requests[6],  # red_team
    ]
    prefixes = [req.parts[0] for req in source_reading_requests]
    assert len(set(prefixes)) == 1
    assert "SEERIST_BODY_SENTINEL" in prefixes[0]
    assert "Flooding along the northern corridor" in prefixes[0]

    # narrative_drafter receives authoritative data_statistics directly
    assert '"mom_change_pct": 6.5' in provider.requests[4].parts[1]

    # highlights_drafter does NOT receive raw source prefix (only drafted narrative + modules + authoritative stats)
    hl_req = provider.requests[5]
    assert len(hl_req.parts) == 1
    assert "SEERIST_BODY_SENTINEL" not in hl_req.parts[0]
    assert "transport disruptions [S1]" in hl_req.parts[0]

    # REFERENCES contains only cited full_text sources (S1 and S3, never metadata-only S2)
    refs_text = state["report_draft_sections"]["REFERENCES"]
    assert "[S1]" in refs_text
    assert "[S3]" in refs_text
    assert "[S2]" not in refs_text
    assert rt["qa_review"]["status"] == "passed"


def test_citation_validation_rejects_unknown_and_metadata_only_labels(monkeypatch):
    with pytest.raises(ValueError, match="S2"):
        validate_inline_citations("Claim from infographic [S2].", {"S1", "S3"})
    with pytest.raises(ValueError, match="S99"):
        validate_inline_citations("Hallucinated citation [S99].", {"S1", "S3"})

    # Module rejects metadata-only citation [S2]
    bad_module_provider = _RecordingProvider(["Diesel rose sharply due to [S2]."])
    monkeypatch.setattr(mm_runtime, "llm_provider", lambda: bad_module_provider)
    state = _base_state()
    llm = mm_runtime.llm_client(state)
    with pytest.raises(LLMCallError) as exc_mod:
        mm_modules.FuelEnergyModule().generate_section(state, llm)
    assert exc_mod.value.stage == "contract_validation"

    # narrative_drafter rejects unknown citation [S9]
    bad_narr_provider = _RecordingProvider(
        [
            json.dumps(
                {
                    "MARKET_OVERVIEW": "Prices rose [S9].",
                    "COMMODITY_ANALYSIS": "Maize rose.",
                    "REGIONAL_HIGHLIGHTS": "North rose [INSERT GRAPH: regional_comparison].",
                }
            )
        ]
    )
    monkeypatch.setattr(mm_runtime, "llm_provider", lambda: bad_narr_provider)
    with pytest.raises(LLMCallError) as exc_narr:
        narrative_node.node_narrative_drafter(state)
    assert exc_narr.value.stage == "contract_validation"

    # highlights_drafter rejects citations not present in drafted body/modules (even if valid in source pack!)
    state["report_draft_sections"] = {
        "MARKET_OVERVIEW": "Prices rose [S1].",
        "COMMODITY_ANALYSIS": "Sorghum rose.",
        "REGIONAL_HIGHLIGHTS": "North rose [INSERT GRAPH: regional_comparison].",
    }
    state["module_sections"] = {}
    bad_hl_provider = _RecordingProvider([json.dumps({"HIGHLIGHTS": "Summary introducing uncited body source [S3]."})])
    monkeypatch.setattr(mm_runtime, "llm_provider", lambda: bad_hl_provider)
    with pytest.raises(LLMCallError) as exc_hl:
        highlights_node.node_highlights_drafter(state)
    assert exc_hl.value.stage == "contract_validation"


def test_qa_missed_context_is_always_low_and_body_correction_refreshes_highlights():
    flags = mm_qa._normalized_qa_flags(
        [
            {
                "section": "MARKET_OVERVIEW",
                "claim": "Sorghum rise unexplained",
                "issue_type": "missed_context_explanation",
                "severity": "high",  # Must be downgraded defensively to low
                "details": "Source [S1] describes corridor flooding.",
                "recommendation": "Optionally note flooding context.",
            }
        ]
    )
    assert flags[0]["severity"] == "low"
    assert mm_graph.should_correct({"skeptic_flags": flags, "correction_attempts": 0}) == "finish"

    citation_flag = [
        {
            "section": "FUEL_ENERGY_ANALYSIS",
            "claim": "Unsupported fuel claim [S1]",
            "issue_type": "citation_error",
            "severity": "medium",
            "details": "Source [S1] does not discuss diesel subsidies.",
            "recommendation": "Cite [S3] instead.",
        }
    ]
    assert mm_graph.should_correct({"skeptic_flags": citation_flag, "correction_attempts": 0}) == "correct"
    prepared = prepare_correction_node.node_prepare_correction({"skeptic_flags": citation_flag, "correction_attempts": 0})
    assert prepared["correction_targets"] == ["FUEL_ENERGY_ANALYSIS", "HIGHLIGHTS"]


def test_run_report_generation_strips_raw_documents_from_public_result(monkeypatch):
    class FakeAgent:
        def invoke(self, _state):
            return {
                "run_id": "run-clean",
                "documents": _sample_documents(),
                "seerist_documents": [_sample_documents()[2]],
                "reliefweb_documents": _sample_documents()[:2],
                "document_references": _sample_references(),
                "retriever_traces": [{"retriever": "Seerist", "queries": ["secret"]}],
                "report_draft_sections": {"HIGHLIGHTS": "Clean prose [S3]."},
                "warnings": [],
                "qa_review": {"status": "passed", "correction_attempts": 0, "flags": []},
            }

    monkeypatch.setattr(mm_service, "build_graph", lambda on_step=None: FakeAgent())
    result = mm_service.run_report_generation(
        country="Kenya",
        time_period="2026-05",
        commodity_list=["Maize"],
        admin1_list=["North"],
        enabled_modules=[],
        use_mock_data=True,
        language="en",
    )
    serialized = json.dumps(result)
    assert "SEERIST_BODY_SENTINEL" not in serialized
    assert "documents" not in result
    assert "seerist_documents" not in result
    assert "reliefweb_documents" not in result
    assert "retriever_traces" not in result
