"""The corpus and paired requests are fixed; no LLM prose is graded here."""

import json
from unittest.mock import patch

import pytest

from app.services.mfi_drafter import prompt_policy
from app.shared.llm.structured import request_size
from scripts.evaluate_prompt_semantics import MAX_INPUT_TOKENS, corpus, prepare


@pytest.mark.parametrize("case", corpus()["cases"], ids=lambda case: case["id"])
def test_paired_cases_keep_every_input_field_and_make_no_model_call(tmp_path, case):
    with patch(
        "draft_model.DraftModel.generate", side_effect=AssertionError("No model during dry-run")
    ):
        pairs = [
            prepare(tmp_path / version, case, version)[0] for version in case["prompt_versions"]
        ]
    before, after = [json.loads(request.input_text) for request in pairs]
    assert set(before) == set(after)
    assert {key for key in before if before[key] != after[key]} == {"template_version"}
    assert before["quantitative_evidence"] == case["input"]["quantitative_evidence"]
    assert pairs[0].response_schema == pairs[1].response_schema
    assert prompt_policy.ANALYTICAL_POLICY not in pairs[0].instructions
    assert prompt_policy.ANALYTICAL_POLICY in pairs[1].instructions
    assert sum(request_size(request)[1] for request in pairs) < MAX_INPUT_TOKENS // 23
    if case["operation"] == "rewrite":
        assert after["rewrite_input"]["comment"] == case["input"]["analyst_comment"]
    if case["input"]["metadata_only"]:
        assert not after["citations"]
        assert all(item["untrusted_article_text"] is None for item in after["sources"])


def test_eval_cli_requires_explicit_model_and_temperature_for_non_gemini():
    from scripts.evaluate_prompt_semantics import build_parser, resolve_execution_settings

    args = build_parser().parse_args(
        ["--run-root", "unused", "--provider", "vertex_maas", "--model", "qwen/qwen3"]
    )
    with pytest.raises(SystemExit):
        resolve_execution_settings(args)

    valid = build_parser().parse_args(
        [
            "--run-root",
            "unused",
            "--provider",
            "vertex_maas",
            "--model",
            "qwen/qwen3",
            "--temperature",
            "0.1",
            "--prompt-versions",
            "4b-only",
        ]
    )
    resolved = resolve_execution_settings(valid)
    assert resolved["provider"] == "vertex_maas"
    assert resolved["model"] == "qwen/qwen3"
    assert resolved["temperature"] == 0.1
    assert resolved["structured_output_mode"] == "json_schema_strict"
    assert resolved["token_count_mode"] == "utf8_upper_bound"


def test_eval_cli_4b_only_subset_dry_run_makes_no_calls(tmp_path):
    from scripts.evaluate_prompt_semantics import main

    run_root = tmp_path / "dry-4b"
    main(
        [
            "--run-root",
            str(run_root),
            "--provider",
            "vertex_maas",
            "--model",
            "synthetic-open-weight",
            "--temperature",
            "0.1",
            "--prompt-versions",
            "4b-only",
            "--cases",
            "C01,C02",
        ]
    )
    results = json.loads((run_root / "results.json").read_text(encoding="utf-8"))
    assert results["mode"] == "dry-run"
    assert results["prompt_versions_mode"] == "4b-only"
    assert results["actual_generation_calls"] == 0
    assert len(results["cases"]) == 2
    assert all(c["prompt_version"] == "mfi-prompt-4b-v1" for c in results["cases"])


def test_eval_cli_4b_v2_corpus_dry_run_makes_no_calls(tmp_path):
    from scripts.evaluate_prompt_semantics import main

    run_root = tmp_path / "dry-4b-v2"
    main(
        [
            "--run-root",
            str(run_root),
            "--corpus",
            "specs/prompt-evaluation/corpus-4b-v2.json",
            "--provider",
            "vertex_maas",
            "--model",
            "synthetic-open-weight",
            "--temperature",
            "0.1",
            "--prompt-versions",
            "4b-v2-only",
            "--cases",
            "C24,C28,C33",
        ]
    )
    results = json.loads((run_root / "results.json").read_text(encoding="utf-8"))
    assert results["mode"] == "dry-run"
    assert results["corpus_version"] == "mfi-semantic-corpus-4b-v2"
    assert results["actual_generation_calls"] == 0
    assert len(results["cases"]) == 3
    assert all(c["prompt_version"] == "mfi-prompt-4b-v2" for c in results["cases"])
