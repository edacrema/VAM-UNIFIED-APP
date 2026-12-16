"""Prepare paired or single-family multilingual (`en`/`fr`/`es`) Market Bulletin eval requests.

Default dry-run makes zero provider/retrieval calls and validates all 36-file prompt manifests.
`--execute` is a separately authorised run through any registered model provider, without
automatic retry. All requests, failures, structural checks, and Tier-2 reviewer warnings are
retained; human semantic judgement remains separate.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Any
from uuid import uuid5, NAMESPACE_URL

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

MODEL = "gemini-3.1-pro-preview"
MAX_INPUT_TOKENS = 1_500_000
DEFAULT_CORPUS = ROOT / "specs/prompt-evaluation/mb-corpus-v2.json"

PROVIDERS = (
    "gemini_developer",
    "vertex_gemini",
    "openai_compatible",
    "vertex_maas",
    "aws_bedrock",
)
GEMINI_PROVIDERS = frozenset({"gemini_developer", "vertex_gemini"})


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def write(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )


def corpus(corpus_path: Path | None = None) -> dict[str, Any]:
    path = corpus_path or DEFAULT_CORPUS
    if not path.is_absolute():
        path = ROOT / path
    value = json.loads(path.read_text(encoding="utf-8"))
    cases = value["cases"]
    assert len(cases) >= 1
    assert len({case["id"] for case in cases}) == len(cases)
    for case in cases:
        assert digest(case["input"]) == case["input_sha256"], case["id"]
        assert case["language"] in {"en", "fr", "es"}, case["id"]
        assert case["allowed_claims"] and case["forbidden_errors"] and case["acceptance_criterion"]
    return value


def prepare_request(case: dict[str, Any], family: str) -> Any:
    """Build a production `ModelRequest` for one synthetic Market Bulletin evaluation case."""
    from app.services.market_monitor import prompt_policy
    from app.services.market_monitor.drafting import DraftOutput
    from app.services.market_monitor.i18n import format_month_label
    from app.services.market_monitor.model_contracts import ModelRequest

    data = case["input"]
    language = case["language"]
    kind = case["kind"]
    rewrite = case["operation"] == "rewrite"
    integrated = kind != "highlights"
    unit_uuid = str(uuid5(NAMESPACE_URL, f"mb-eval-unit:{case['id']}"))
    source_uuid = str(uuid5(NAMESPACE_URL, f"mb-eval-source:{case['id']}"))
    constraints_sha = digest(data["quantitative_evidence"])
    template_ver = prompt_policy.template(
        language=language,
        integrated=integrated,
        rewrite=rewrite,
        family=family,
    )

    citations = []
    sources = []
    if data.get("article_text"):
        citations.append(
            {
                "source_id": source_uuid,
                "label": "S1",
                "title": data.get("article_title") or "Synthetic Contextual Bulletin",
                "url": "https://example.org/synthetic-bulletin",
            }
        )
        if integrated:
            sources.append(
                {
                    "source": {
                        "source_id": source_uuid,
                        "provider": "reliefweb",
                        "title": data.get("article_title") or "Synthetic Contextual Bulletin",
                        "published_date": data.get("article_date") or "2026-01-20",
                        "quality": "full_text",
                        "material_key": digest(data["article_text"]),
                    },
                    "untrusted_article_text": data["article_text"],
                }
            )

    time_period = data.get("time_period") or "2026-02"
    payload: dict[str, Any] = {
        "unit": {
            "unit_id": unit_uuid,
            "section_id": kind,
            "kind": kind,
            "title": case["title"],
            "module_id": kind if kind in {"exchange_rate", "fuel_energy", "livestock_animal_products", "labour_market"} else None,
            "scope_instructions": [],
        },
        "evidence_version_id": str(uuid5(NAMESPACE_URL, f"mb-eval-ev:{case['id']}")),
        "country": data.get("country") or "Synthetic Republic",
        "iso3": data.get("iso3") or "SYN",
        "time_period": time_period,
        "report_month_localized": format_month_label(time_period, language),
        "language": language,
        "locale": {"en": "en-US", "fr": "fr-FR", "es": "es-ES"}[language],
        "currency_code": data.get("currency_code") or "SYN",
        "retrieval_period": {"start": "2026-01-01", "end": "2026-02-28"},
        "quantitative_evidence": data["quantitative_evidence"],
        "analytical_constraints_sha256": constraints_sha,
        "citations": citations,
        "limitations": data.get("limitations") or [],
        "earlier_confirmed_narrative": data.get("earlier_confirmed_narrative") or [],
        "template_version": template_ver,
        "packaging_policy": (
            "confirmed_synthesis_only_v1"
            if kind == "highlights"
            else "retained_sources_single_unit_v1"
        ),
        "context_policy": "integrated-drafting-v1" if integrated else "confirmed-synthesis-only-v1",
        "sources": sources,
    }
    if rewrite:
        payload["rewrite_input"] = {
            "document": {
                "blocks": [
                    {
                        "type": "paragraph",
                        "content": [{"type": "text", "text": data["working_text"]}],
                    }
                ]
            },
            "comment": data["analyst_comment"],
            "submitted_revision_id": str(uuid5(NAMESPACE_URL, f"mb-eval-rev:{case['id']}")),
            "previous_revision_id": None,
        }

    instructions = prompt_policy.instructions(
        kind,
        language=language,
        integrated=integrated,
        rewrite=rewrite,
        family=family,
    )
    return ModelRequest(
        profile="mb_rewrite" if rewrite else "mb_draft",
        instructions=instructions,
        input_text=json.dumps(payload, ensure_ascii=False, sort_keys=True),
        response_schema=DraftOutput.model_json_schema(),
        max_output_tokens=4096,
        timeout_seconds=90,
    )


def resolve_execution_settings(args: argparse.Namespace) -> dict[str, Any]:
    is_gemini = args.provider in GEMINI_PROVIDERS
    model = args.model or (MODEL if is_gemini else None)
    if not model:
        raise SystemExit(f"--model is required when --provider is {args.provider}")
    temperature = args.temperature if args.temperature is not None else (1.0 if is_gemini else None)
    if temperature is None:
        raise SystemExit(f"--temperature is required when --provider is {args.provider}")
    if args.reasoning_effort is not None:
        effort = None if args.reasoning_effort == "none" else args.reasoning_effort
    else:
        effort = "low" if is_gemini else None
    structured_mode = args.structured_output_mode
    if structured_mode is None and not is_gemini:
        structured_mode = "tool_use" if args.provider == "aws_bedrock" else "json_schema_strict"
    token_count_mode = args.token_count_mode or (
        "provider_api" if is_gemini else "utf8_upper_bound"
    )
    return {
        "provider": args.provider,
        "model": model,
        "temperature": float(temperature),
        "reasoning_effort": effort,
        "structured_output_mode": structured_mode,
        "token_count_mode": token_count_mode,
    }


def build_eval_provider(settings: dict[str, Any], profiles: dict[str, str]):
    from app.shared.infrastructure.providers.openai_compatible import ProviderProfile
    from app.shared.infrastructure.providers.registry import create_model_provider

    provider_name = settings["provider"]
    if provider_name in GEMINI_PROVIDERS:
        for suffix in profiles.values():
            os.environ["GEMINI_" + suffix + "_MODEL"] = settings["model"]
            os.environ["GEMINI_" + suffix + "_TEMPERATURE"] = str(settings["temperature"])
            os.environ["GEMINI_" + suffix + "_THINKING_LEVEL"] = (
                settings["reasoning_effort"] or "low"
            )
        return create_model_provider(provider_name, profiles=profiles)

    location = None
    if provider_name == "vertex_maas":
        location = (os.environ.get("VERTEX_LOCATION") or "global").strip()
    elif provider_name == "aws_bedrock":
        location = (
            os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or ""
        ).strip() or None

    profile_obj = ProviderProfile(
        model=settings["model"],
        temperature=settings["temperature"],
        reasoning_effort=settings["reasoning_effort"],
        structured_output_mode=settings["structured_output_mode"],
        token_count_mode=settings["token_count_mode"],
        location=location,
    )
    overrides = {logical: profile_obj for logical in profiles}
    return create_model_provider(
        provider_name,
        profiles=profiles,
        environment=os.environ,
        profile_overrides=overrides,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--corpus", type=Path, default=DEFAULT_CORPUS)
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Requires separate explicit user authorisation for live model calls",
    )
    parser.add_argument("--provider", choices=PROVIDERS, default="gemini_developer")
    parser.add_argument("--model", default=None)
    parser.add_argument("--temperature", type=float, default=None)
    parser.add_argument(
        "--reasoning-effort",
        choices=("none", "minimal", "low", "medium", "high"),
        default=None,
    )
    parser.add_argument(
        "--structured-output-mode",
        choices=("json_schema_strict", "tool_use", "json_object", "prompt_json"),
        default=None,
    )
    parser.add_argument(
        "--token-count-mode",
        choices=("utf8_upper_bound", "provider_api", "local_tokenizer"),
        default=None,
    )
    parser.add_argument(
        "--prompt-families",
        choices=("paired", "v1-only", "v2-only"),
        default="v2-only",
        help="paired compares mb-prompt-v1 & mb-prompt-v2; v2-only runs mb-prompt-v2",
    )
    parser.add_argument(
        "--languages",
        default="en,fr,es",
        help="Comma-separated subset of languages (en,fr,es)",
    )
    parser.add_argument("--cases", default=None, help="Optional comma-separated case IDs")
    parser.add_argument("--max-output-tokens", type=int, default=4096)
    parser.add_argument("--timeout-seconds", type=int, default=90)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    settings = resolve_execution_settings(args)
    args.run_root.mkdir(parents=True, exist_ok=False)

    from app.services.market_monitor import prompt_policy
    from app.services.market_monitor.drafting import DraftOutput
    from app.services.market_monitor.model_contracts import MODEL_PROFILES
    from app.services.market_monitor.reviewer_warnings import (
        detect_market_bulletin_reviewer_warnings,
    )
    from app.shared.documents.rich_text.codec import has_prose
    from app.shared.documents.rich_text.warnings import (
        find_empty_parent_list_items,
        find_insert_graph_tokens,
        find_raw_citation_markers,
    )
    from app.shared.llm.structured import ModelFailure, is_complete_finish_reason, request_size
    from app.shared.persistence.records import record

    prompt_policy.assert_hitl_prompt_manifest_valid()
    fixed = corpus(args.corpus)
    allowed_langs = {item.strip().lower() for item in args.languages.split(",") if item.strip()}
    selected_cases = [c for c in fixed["cases"] if c["language"] in allowed_langs]
    if args.cases:
        wanted = [item.strip() for item in args.cases.split(",") if item.strip()]
        by_id = {case["id"]: case for case in fixed["cases"]}
        missing = [cid for cid in wanted if cid not in by_id]
        if missing:
            raise SystemExit(f"Unknown case IDs: {', '.join(missing)}")
        selected_cases = [by_id[cid] for cid in wanted]

    families_per_case = {
        "paired": [prompt_policy.PROMPT_FAMILY_V1, prompt_policy.PROMPT_FAMILY_V2],
        "v1-only": [prompt_policy.PROMPT_FAMILY_V1],
        "v2-only": [prompt_policy.PROMPT_FAMILY_V2],
    }[args.prompt_families]

    expected_calls = len(selected_cases) * len(families_per_case)
    results: dict[str, Any] = {
        "corpus_version": fixed["corpus_version"],
        "corpus_sha256": digest(fixed),
        "mode": "live" if args.execute else "dry-run",
        "prompt_families_mode": args.prompt_families,
        "languages": sorted(allowed_langs),
        "provider": settings["provider"],
        "model": settings["model"],
        "temperature": settings["temperature"],
        "max_calls": expected_calls,
        "automatic_retries": 0,
        "retrieval_calls": 0,
        "semantic_acceptance": "pending_human_review",
        "actual_generation_calls": 0,
        "cases": [],
    }
    prepared = []
    for case in selected_cases:
        for family in families_per_case:
            label = f"{case['id']}/{family}"
            request = prepare_request(case, family).model_copy(
                update={
                    "max_output_tokens": args.max_output_tokens,
                    "timeout_seconds": args.timeout_seconds,
                }
            )
            write(args.run_root / "requests" / f"{label}.json", record(request))
            item = {
                "case_id": case["id"],
                "language": case["language"],
                "kind": case["kind"],
                "prompt_family": family,
                "input_sha256": case["input_sha256"],
                "request_sha256": digest(record(request)),
                "input_token_upper_bound": request_size(request)[1],
                "status": "prepared",
                "human_review": {"reviewer": None, "verdict": "pending", "rationale": None},
            }
            results["cases"].append(item)
            prepared.append((request, case, item))

    total = sum(item["input_token_upper_bound"] for _, _, item in prepared)
    assert total <= MAX_INPUT_TOKENS
    results["total_input_token_upper_bound"] = total
    results["summary"] = {
        "total_planned": len(results["cases"]),
        "by_language": dict(Counter(c["language"] for c in results["cases"])),
        "statuses": dict(Counter(c["status"] for c in results["cases"])),
    }
    write(args.run_root / "results.json", results)

    if args.execute:
        provider = build_eval_provider(settings, MODEL_PROFILES)
        for request, case, item in prepared:
            label = f"{item['case_id']}/{item['prompt_family']}"
            try:
                described = provider.describe(request)
                item["model_settings"] = described
                results["actual_generation_calls"] += 1
                item["status"] = "started"
                write(args.run_root / "results.json", results)
                response = provider.generate(request)
                write(args.run_root / "responses" / f"{label}.json", record(response))
                item["response_sha256"] = digest(record(response))
                item["input_tokens"] = response.input_tokens
                item["output_tokens"] = response.output_tokens
                item["latency_ms"] = response.latency_ms
                item["finish_reason"] = response.finish_reason
                item["status"] = "generated"
                if not is_complete_finish_reason(response.finish_reason):
                    item["structural_validation"] = "draft_finish_incomplete"
                else:
                    parsed = DraftOutput.model_validate_json(response.text)
                    payload = json.loads(request.input_text)
                    if (
                        str(parsed.unit_id) != payload["unit"]["unit_id"]
                        or parsed.analytical_constraints_sha256
                        != payload["analytical_constraints_sha256"]
                        or not has_prose(parsed.document)
                        or find_insert_graph_tokens(parsed.document)
                        or find_raw_citation_markers(parsed.document)
                        or find_empty_parent_list_items(parsed.document)
                    ):
                        item["structural_validation"] = "draft_validation_failed"
                    else:
                        item["structural_validation"] = "passed"
                        warnings = detect_market_bulletin_reviewer_warnings(
                            parsed.document,
                            unit_kind=case["kind"],
                            profile=case["input"].get("profile_context") or {},
                        )
                        item["reviewer_warning_codes"] = [w.code for w in warnings]
            except (ModelFailure, ValueError) as error:
                item["status"] = "failed"
                item["failure_code"] = getattr(error, "code", type(error).__name__)
            results["summary"]["statuses"] = dict(Counter(c["status"] for c in results["cases"]))
            write(args.run_root / "results.json", results)

    print(
        f"{results['mode']}: {len(prepared)} requests ({args.prompt_families}); "
        f"{results['actual_generation_calls']} real calls; "
        f"provider={settings['provider']} model={settings['model']}; human semantic review pending"
    )


if __name__ == "__main__":
    main()
