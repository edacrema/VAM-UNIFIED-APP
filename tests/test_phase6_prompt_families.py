"""Phase 6 tests: multi-family prompt registries, 4b-v2-gated evidence fixes, manifests, and eval dry-runs."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest

from app.services.market_monitor import prompt_policy as mb_prompt_policy
from app.services.mfi_drafter import evidence as mfi_evidence
from app.services.mfi_drafter import prompt_policy as mfi_prompt_policy
from app.shared.persistence.ports import StorageConflict
from scripts import evaluate_mb_prompt_semantics, evaluate_prompt_semantics

ROOT = Path(__file__).resolve().parents[1]


# --- MFI Prompt Policy & 4b-v2-Gated Evidence Projection ---


def test_mfi_prompt_policy_defaults_to_v2_without_env_toggle_and_retains_v1_compat():
    assert mfi_prompt_policy.VERSION == "mfi-prompt-4b-v2"
    assert not hasattr(mfi_prompt_policy, "PROMPT_VERSION_ENV_VAR")
    assert not hasattr(mfi_prompt_policy, "default_version")

    assert mfi_prompt_policy.family_for({"prompt_version": "mfi-prompt-4b-v1"}) == "mfi-prompt-4b-v1"
    assert mfi_prompt_policy.family_for({"prompt_version": "mfi-prompt-4b-v2"}) == "mfi-prompt-4b-v2"
    assert mfi_prompt_policy.family_for({"prompt_version": None}) is None
    with pytest.raises(StorageConflict, match="unsupported_prompt_version"):
        mfi_prompt_policy.family_for({"prompt_version": "mfi-prompt-4b-v99"})
    assert mfi_prompt_policy.uses_v2_evidence("mfi-prompt-4b-v1") is False
    assert mfi_prompt_policy.uses_v2_evidence("mfi-prompt-4b-v2") is True

    default_tmpl = mfi_prompt_policy.template(full=True, integrated=True)
    v1_tmpl = mfi_prompt_policy.template(full=True, integrated=True, version="mfi-prompt-4b-v1")
    v2_tmpl = mfi_prompt_policy.template(full=True, integrated=True, version="mfi-prompt-4b-v2")
    assert default_tmpl == v2_tmpl
    assert v1_tmpl.startswith("mfi-prompt-4b-v1/")
    assert v2_tmpl.startswith("mfi-prompt-4b-v2/")
    assert mfi_prompt_policy.identity(v1_tmpl)["prompt_version"] == "mfi-prompt-4b-v1"
    assert mfi_prompt_policy.identity(v2_tmpl)["prompt_version"] == "mfi-prompt-4b-v2"


def test_mfi_v2_prompt_clauses_cover_business_rules_without_unweighted_imposition():
    instr = " ".join(
        mfi_prompt_policy.instructions(
            "dimension", integrated=True, rewrite=False, version="mfi-prompt-4b-v2"
        ).split()
    )
    # Zero 'unweighted' imposition in narrative prose
    assert "Do NOT copy or repeat the technical label 'unweighted'" in instr
    # Table 3A key constructs
    assert "Node Density = geographic clustering of suppliers" in instr
    assert "NEVER define Service as supply elasticity" in instr
    assert "overlapping descriptive market condition shares" in instr
    # Programmatic prohibitions & anti-meta-disclaimer
    assert "select or contract individual traders" in instr
    assert "mandatory price-tag enforcement" in instr
    assert "NEVER write 'Per system rules, modality cannot be discussed'" in instr
    assert "NEVER emit raw Markdown delimiters" in instr


def test_mfi_v2_gated_evidence_fixes_keep_v1_byte_identical():
    # Minimal synthetic profile testing all 3 v2-gated fixes:
    # (1) permitted_subject_phrase join in metric_table
    # (2) quality.measure raw satisfied count exposed beside normalized score & quality.maximum
    # (3) descriptive drivers assortment.sku_class.* and infrastructure.condition.medium exposed locally
    metric_ledger = {
        "assessment.metric.availability.scarce.cereals.mean_raw": {
            "statistic": "mean_raw_value",
            "value": 0.35,
            "unit": "proportion",
            "permitted_subject_phrase": "the unweighted mean of market-level trader proportions",
        },
        "market.m1.metric.quality.measure.normalized": {
            "market_name": "Alpha Market",
            "dimension": "Food Quality",
            "source_metric_ids": ["quality.measure"],
            "statistic": "market_explanatory_normalized_value",
            "value": 6.25,
            "unit": "score",
            "permitted_subject_phrase": "the normalized score recorded for this market",
        },
        "market.m1.metric.quality.measure.raw": {
            "market_name": "Alpha Market",
            "dimension": "Food Quality",
            "source_metric_ids": ["quality.measure"],
            "statistic": "market_explanatory_raw_value",
            "value": 5.0,
            "unit": "count",
            "permitted_subject_phrase": "the value recorded for this market",
        },
        "market.m1.metric.quality.maximum.raw": {
            "market_name": "Alpha Market",
            "dimension": "Food Quality",
            "source_metric_ids": ["quality.maximum"],
            "statistic": "market_explanatory_raw_value",
            "value": 8.0,
            "unit": "count",
            "permitted_subject_phrase": "the value recorded for this market",
        },
        "market.m1.metric.infrastructure.condition.medium.raw": {
            "market_name": "Alpha Market",
            "dimension": "Infrastructure",
            "source_metric_ids": ["infrastructure.condition.medium"],
            "statistic": "market_explanatory_raw_value",
            "value": 1.0,
            "unit": "proportion",
            "permitted_subject_phrase": "the condition recorded for this market",
        },
    }
    row = {
        "metric_id": "availability.scarce.cereals",
        "display_name": "Cereals scarce",
        "role": "category_driver",
        "unit": "proportion",
        "orientation": "higher_is_worse",
        "evidence_scope": "trader_level_within_market",
        "mean_raw_value": 0.35,
        "mean_normalized_value": 6.5,
        "unfavorable_rate": 0.35,
        "ledger_metric_ids": ["assessment.metric.availability.scarce.cereals.mean_raw"],
    }

    # Fix 1: metric_table v1 keeps None; v2 populates permitted_subject_phrase
    tbl_v1 = mfi_evidence.metric_table([row])
    tbl_v2 = mfi_evidence.metric_table([row], metric_ledger=metric_ledger, v2=True)
    phrase_col = tbl_v1["columns"].index("permitted_subject_phrase")
    assert tbl_v1["rows"][0][phrase_col] is None
    assert (
        tbl_v2["rows"][0][phrase_col]
        == "the unweighted mean of market-level trader proportions"
    )

    # Fixes 2 & 3: build_market_prompt_projection
    profile = {
        "metric_ledger": metric_ledger,
        "dimensions": [],
    }
    market_profile = {
        "market_name": "Alpha Market",
        "market_key": "mk_alpha",
        "region": "North",
        "overall_mfi": 5.5,
        "score_rank": 1,
        "selection_order": 1,
        "ledger_metric_ids": [],
        "weak_dimensions": [
            {"dimension": "Food Quality", "score": 6.25, "rank": 1, "selection_order": 1, "ledger_metric_ids": []},
            {"dimension": "Infrastructure", "score": 5.0, "rank": 2, "selection_order": 2, "ledger_metric_ids": []},
        ],
    }
    proj_v1 = mfi_evidence.build_market_prompt_projection(profile, market_profile, v2=False)
    proj_v2 = mfi_evidence.build_market_prompt_projection(profile, market_profile, v2=True)

    assert proj_v1["projection_version"] == "mfi-market-prompt-v1"
    assert proj_v2["projection_version"] == "mfi-market-prompt-v2"

    # Food Quality raw count is absent in v1 and present in v2
    assert "market.m1.metric.quality.measure.raw" not in proj_v1["selected_ledger_metric_ids"]
    assert "market.m1.metric.quality.measure.raw" in proj_v2["selected_ledger_metric_ids"]
    assert "market.m1.metric.quality.measure.normalized" in proj_v2["selected_ledger_metric_ids"]
    assert "market.m1.metric.quality.maximum.raw" in proj_v2["selected_ledger_metric_ids"]

    # Infrastructure descriptive medium condition is absent in v1 and present in v2
    assert (
        "market.m1.metric.infrastructure.condition.medium.raw"
        not in proj_v1["selected_ledger_metric_ids"]
    )
    assert (
        "market.m1.metric.infrastructure.condition.medium.raw"
        in proj_v2["selected_ledger_metric_ids"]
    )


def test_mfi_corpus_v2_and_prompt_baseline_v2_integrity():
    c2 = evaluate_prompt_semantics.corpus(ROOT / "specs/prompt-evaluation/corpus-4b-v2.json")
    assert c2["corpus_version"] == "mfi-semantic-corpus-4b-v2"
    assert len(c2["cases"]) == 33
    assert {c["id"] for c in c2["cases"]}.issuperset({f"C{i:02d}" for i in range(1, 34)})

    b2 = json.loads((ROOT / "contracts/prompt-baseline-4b-v2.json").read_text(encoding="utf-8"))
    assert b2["prompt_version"] == "mfi-prompt-4b-v2"
    assert len(b2["requests"]) == 20
    for req in b2["requests"].values():
        assert req["metadata"]["payload_template"].startswith("mfi-prompt-4b-v2/")
        assert req["lineage"]["prompt_identity"]["prompt_version"] == "mfi-prompt-4b-v2"


# --- Market Bulletin Multi-Family Registry (`mb-prompt-v1` & `mb-prompt-v2`) ---


def test_mb_both_prompt_manifests_pass_strict_36_file_sha256_parity():
    assert mb_prompt_policy.validate_hitl_prompt_manifest(strict_hashes=True, family="mb-prompt-v1") == []
    assert mb_prompt_policy.validate_hitl_prompt_manifest(strict_hashes=True, family="mb-prompt-v2") == []
    mb_prompt_policy.assert_hitl_prompt_manifest_valid()


def test_mb_prompt_family_defaults_to_v2_without_env_toggle_and_preserves_persisted_v1():
    assert mb_prompt_policy.PROMPT_FAMILY == "mb-prompt-v2"
    assert mb_prompt_policy.DEFAULT_PROMPT_FAMILY == "mb-prompt-v2"
    assert not hasattr(mb_prompt_policy, "PROMPT_FAMILY_ENV_VAR")
    assert not hasattr(mb_prompt_policy, "default_prompt_family")

    # Missing/blank or legacy typo alias stays safely pinned to mb-prompt-v1 for persisted sessions
    assert mb_prompt_policy.normalize_prompt_family(None) == "mb-prompt-v1"
    assert mb_prompt_policy.normalize_prompt_family("") == "mb-prompt-v1"
    assert mb_prompt_policy.normalize_prompt_family("mb-prompts-v1") == "mb-prompt-v1"
    assert mb_prompt_policy.normalize_prompt_family("mb-prompt-v1") == "mb-prompt-v1"
    assert mb_prompt_policy.normalize_prompt_family("mb-prompt-v2") == "mb-prompt-v2"
    with pytest.raises(StorageConflict, match="unsupported_prompt_family"):
        mb_prompt_policy.normalize_prompt_family("mb-prompt-v99")

    assert mb_prompt_policy.template(language="en").startswith("mb-prompt-v2/")
    for family in ("mb-prompt-v1", "mb-prompt-v2"):
        for lang in ("en", "fr", "es"):
            tmpl = mb_prompt_policy.template(
                language=lang, integrated=True, rewrite=True, repair=True, family=family  # type: ignore[arg-type]
            )
            ident = mb_prompt_policy.identity(tmpl)
            assert ident["prompt_family"] == family
            assert ident["language"] == lang
            assert ident["repair_version"] == mb_prompt_policy.REPAIR_VERSION


def test_mb_v2_templates_contain_authentic_diacritics_and_business_rule_clauses():
    # English v2 key rules
    en_sys = mb_prompt_policy.instructions("highlights", language="en", integrated=False, family="mb-prompt-v2")
    assert "strictly diagnostic market-monitoring reports" in en_sys
    assert "empty parent `ListItem`" in en_sys
    assert "regional basket spreads and countertrends" in en_sys
    assert "top_commodity_movers" in en_sys

    en_livestock = mb_prompt_policy.instructions(
        "livestock_animal_products", language="en", integrated=True, family="mb-prompt-v2"
    )
    assert "NO UNCOMPUTED LIVESTOCK ToT" in en_livestock

    en_fuel = mb_prompt_policy.instructions(
        "fuel_energy", language="en", integrated=True, family="mb-prompt-v2"
    )
    assert 'never hardcode "Litre"' in en_fuel
    assert "is_lagged_one_month" in en_fuel

    # Authentic French diacritics
    fr_overview = mb_prompt_policy.instructions(
        "market_overview", language="fr", integrated=True, family="mb-prompt-v2"
    )
    assert "Aperçu du marché" in fr_overview or "APERÇU DU MARCHÉ" in fr_overview
    assert "dépréciation" in fr_overview
    assert "panier principal" in fr_overview

    # Authentic Spanish diacritics
    es_labour = mb_prompt_policy.instructions(
        "labour_market", language="es", integrated=True, family="mb-prompt-v2"
    )
    assert "DESCOMPOSICIÓN OBLIGATORIA" in es_labour
    assert "términos de intercambio" in es_labour


def test_mb_eval_harness_dry_run_makes_zero_model_calls(tmp_path):
    run_root = tmp_path / "mb-dry-run"
    evaluate_mb_prompt_semantics.main(
        [
            "--run-root",
            str(run_root),
            "--prompt-families",
            "paired",
            "--languages",
            "en,fr,es",
        ]
    )
    results = json.loads((run_root / "results.json").read_text(encoding="utf-8"))
    assert results["mode"] == "dry-run"
    assert results["actual_generation_calls"] == 0
    assert results["summary"]["total_planned"] == 48  # 24 cases * 2 families
    assert results["summary"]["by_language"] == {"en": 24, "fr": 12, "es": 12}
    assert results["semantic_acceptance"] == "pending_human_review"
