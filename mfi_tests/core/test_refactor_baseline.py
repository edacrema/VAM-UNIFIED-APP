"""Production request assembly is compared with an intentionally recorded baseline."""

import json
from pathlib import Path

from scripts.check_refactor_baseline import expected_snapshot, render, snapshot

ROOT = Path(__file__).resolve().parents[2]


def test_baseline_and_actual_prompt_combinations(tmp_path):
    expected = render(expected_snapshot())
    assert render(snapshot(tmp_path)) == expected


def test_baseline_is_a_contract_not_a_hash_of_relocatable_modules():
    baseline = json.loads(
        (ROOT / "contracts/refactor-baseline-v1.json").read_text(encoding="utf-8")
    )
    assert set(baseline["existing_contracts"]) == {
        "contracts/openapi-v1.json",
        "contracts/fixtures/editor-v1.json",
        "contracts/fixtures/commands-v1.json",
    }
    assert len(baseline["requests"]) == 20
