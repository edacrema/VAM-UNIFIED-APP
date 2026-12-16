"""Prepare paired or single-version synthetic requests with the production assembler.

Default dry-run makes zero provider/retrieval calls. --execute is a separately
authorised run through any registered model provider, without automatic retry.
All requests, failures and outputs are retained; human judgement remains separate.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections import Counter
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.check_refactor_baseline import initialize  # noqa: E402

MODEL = "gemini-3.1-pro-preview"
MAX_CALLS = 46
MAX_INPUT_TOKENS = 1_500_000
MAX_OUTPUT_TOKENS = 46 * 4096

PROVIDERS = (
    "gemini_developer",
    "vertex_gemini",
    "openai_compatible",
    "vertex_maas",
    "aws_bedrock",
)
GEMINI_PROVIDERS = frozenset({"gemini_developer", "vertex_gemini"})


def digest(value):
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )


DEFAULT_CORPUS = ROOT / "specs/prompt-evaluation/corpus-4b-v1.json"


def corpus(corpus_path: Path | None = None):
    path = corpus_path or DEFAULT_CORPUS
    if not path.is_absolute():
        path = ROOT / path
    value = json.loads(path.read_text(encoding="utf-8"))
    assert len(value["cases"]) >= 1
    assert len({case["id"] for case in value["cases"]}) == len(value["cases"])
    for case in value["cases"]:
        assert digest(case["input"]) == case["input_sha256"], case["id"]
        assert case["allowed_claims"] and case["forbidden_errors"] and case["acceptance_criterion"]
    return value


def classify_validation_error(error: BaseException) -> str:
    """Return a value-free classification for a failed structural validation."""
    cause = getattr(error, "__cause__", None) or error
    if isinstance(cause, json.JSONDecodeError):
        return "json_decode"
    errors_fn = getattr(cause, "errors", None)
    if callable(errors_fn):
        details = errors_fn()
        if details:
            err_type = str(details[0].get("type", "schema_error"))
            if "json_invalid" in err_type:
                return "json_decode"
            return err_type
    message = str(cause)
    if message == "identity":
        return "receipt_or_unit_mismatch"
    if message == "empty":
        return "empty_prose"
    if "citation" in message.lower() or "source" in message.lower():
        return "invalid_citation"
    return getattr(error, "code", "validation_error")


def _percentile(values: list[int], ratio: float) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * ratio))))
    return ordered[index]


def summarize_cases(cases: list[dict]) -> dict:
    latencies = [c["latency_ms"] for c in cases if isinstance(c.get("latency_ms"), int)]
    input_tokens = [c["input_tokens"] for c in cases if isinstance(c.get("input_tokens"), int)]
    output_tokens = [c["output_tokens"] for c in cases if isinstance(c.get("output_tokens"), int)]
    return {
        "total_planned": len(cases),
        "statuses": dict(Counter(c["status"] for c in cases)),
        "structural_validation": dict(
            Counter(c.get("structural_validation", "not_run") for c in cases)
        ),
        "validation_error_kinds": dict(
            Counter(c["validation_error_kind"] for c in cases if c.get("validation_error_kind"))
        ),
        "finish_reasons": dict(
            Counter(c["finish_reason"] for c in cases if c.get("finish_reason"))
        ),
        "failure_codes": dict(
            Counter(c["failure_code"] for c in cases if c.get("failure_code"))
        ),
        "latency_ms_p50": _percentile(latencies, 0.50),
        "latency_ms_p95": _percentile(latencies, 0.95),
        "latency_ms_max": max(latencies) if latencies else None,
        "total_input_tokens": sum(input_tokens),
        "total_output_tokens": sum(output_tokens),
    }


def prepare(root, case, version):
    from app.services.mfi_drafter.model_contracts import ModelRequest
    from app.services.mfi_drafter.preparation_service import read_json
    from fixtures import refactor_contracts as old
    from fixtures.prompt_contracts import seed

    original_revision = old.revision
    data = case["input"]

    def revision(artifacts, identity, unit_id, text):
        text = data["confirmed_text"] if identity == old.uid(8) else data["working_text"]
        return original_revision(artifacts, identity, unit_id, text)

    def sources(deps, context, manifest):
        first, metadata = manifest.source_outcomes[0].sources
        if data["metadata_only"]:
            first = first.model_copy(update={"quality": "metadata_only", "article": None})
        entries = [first, metadata]
        if data["duplicate_article"]:
            duplicate = first.model_copy(
                update={
                    "source_id": old.uid(24),
                    "provider_document_id": "syndicated",
                    "url": "https://example.org/syndicated",
                }
            )
            entries.append(duplicate)
            manifest.citations += (
                manifest.citations[0].model_copy(
                    update={"source_id": duplicate.source_id, "label": "S3", "url": duplicate.url}
                ),
            )
            manifest.relevance = (
                manifest.relevance[0].model_copy(
                    update={
                        "source_ids": (*manifest.relevance[0].source_ids, duplicate.source_id)
                    }
                ),
            )
        manifest.source_outcomes[0].sources = tuple(entries)

    with (
        patch.object(old, "ARTICLE", data["article_text"]),
        patch.object(old, "COMMENT", data["analyst_comment"]),
        patch.object(old, "QUANTITIES", data["quantitative_evidence"]),
        patch.object(old, "revision", revision),
    ):
        seeded = seed(
            root,
            case["mode"],
            case["kind"],
            case["operation"] == "rewrite",
            version=None if version == "session-04" else version,
            transform=sources,
        )
    package = seeded.deps.repository.read("draft_packages", str(old.uid(2)) + ":0")
    request = ModelRequest.model_validate(read_json(seeded.deps.artifacts, package["request"]))
    return request, seeded.manifest


def resolve_execution_settings(args) -> dict:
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


def build_eval_provider(settings: dict, profiles: dict[str, str]):
    from app.shared.infrastructure.providers.openai_compatible import ProviderProfile
    from app.shared.infrastructure.providers.registry import create_model_provider

    provider_name = settings["provider"]
    if provider_name in GEMINI_PROVIDERS:
        # No .env discovery; apply explicit per-process Gemini profile settings only.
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
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Requires separate explicit user authorisation for live model calls",
    )
    parser.add_argument("--provider", choices=PROVIDERS, default="gemini_developer")
    parser.add_argument("--model", default=None, help="Explicit physical model identifier")
    parser.add_argument(
        "--temperature",
        type=float,
        default=None,
        help="Sampling temperature (required for non-Gemini providers)",
    )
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
        "--corpus",
        type=Path,
        default=DEFAULT_CORPUS,
        help="Path to the synthetic evaluation corpus JSON (default: specs/prompt-evaluation/corpus-4b-v1.json)",
    )
    parser.add_argument(
        "--prompt-versions",
        choices=("paired", "4b-only", "4b-v2-only", "4b-v1-vs-v2"),
        default="paired",
        help="paired uses each case's prompt_versions; 4b-only runs 4b-v1; 4b-v2-only runs 4b-v2; 4b-v1-vs-v2 pairs v1 and v2",
    )
    parser.add_argument(
        "--cases",
        default=None,
        help="Optional comma-separated subset of case IDs (e.g., C01,C05,C12) for smoke tests",
    )
    parser.add_argument("--max-output-tokens", type=int, default=4096)
    parser.add_argument("--timeout-seconds", type=int, default=60)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    settings = resolve_execution_settings(args)
    args.run_root.mkdir(parents=True, exist_ok=False)
    initialize()

    from app.services.mfi_drafter import drafting
    from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
    from app.services.mfi_drafter.reviewer_warnings import detect_mfi_reviewer_warnings
    from app.shared.llm.structured import ModelFailure, is_complete_finish_reason, request_size
    from app.shared.persistence.records import record

    fixed = corpus(args.corpus)
    selected_cases = fixed["cases"]
    if args.cases:
        wanted = [item.strip() for item in args.cases.split(",") if item.strip()]
        by_id = {case["id"]: case for case in fixed["cases"]}
        missing = [cid for cid in wanted if cid not in by_id]
        if missing:
            raise SystemExit(f"Unknown case IDs: {', '.join(missing)}")
        selected_cases = [by_id[cid] for cid in wanted]

    versions_per_case = {
        "paired": None,
        "4b-only": ["mfi-prompt-4b-v1"],
        "4b-v2-only": ["mfi-prompt-4b-v2"],
        "4b-v1-vs-v2": ["mfi-prompt-4b-v1", "mfi-prompt-4b-v2"],
    }[args.prompt_versions]
    expected_calls = sum(
        len(versions_per_case or case["prompt_versions"]) for case in selected_cases
    )
    max_total_output = expected_calls * args.max_output_tokens

    results = {
        "corpus_version": fixed["corpus_version"],
        "corpus_sha256": digest(fixed),
        "mode": "live" if args.execute else "dry-run",
        "prompt_versions_mode": args.prompt_versions,
        "provider": settings["provider"],
        "api_backend": None,
        "model": settings["model"],
        "temperature": settings["temperature"],
        "reasoning_effort": settings["reasoning_effort"],
        "structured_output_mode": settings["structured_output_mode"],
        "token_count_mode": settings["token_count_mode"],
        "max_calls": expected_calls,
        "max_total_input_tokens": MAX_INPUT_TOKENS,
        "max_total_output_tokens": max_total_output,
        "max_output_tokens_per_call": args.max_output_tokens,
        "timeout_seconds": args.timeout_seconds,
        "automatic_retries": 0,
        "retrieval_calls": 0,
        "semantic_acceptance": "pending_human_review",
        "actual_generation_calls": 0,
        "cases": [],
    }
    prepared = []
    for case in selected_cases:
        pair = []
        target_versions = versions_per_case or case["prompt_versions"]
        for version in target_versions:
            label = case["id"] + "/" + version
            request, manifest = prepare(args.run_root / "storage" / label, case, version)
            if (
                args.max_output_tokens != request.max_output_tokens
                or args.timeout_seconds != request.timeout_seconds
            ):
                request = request.model_copy(
                    update={
                        "max_output_tokens": args.max_output_tokens,
                        "timeout_seconds": args.timeout_seconds,
                    }
                )
            pair.append(json.loads(request.input_text))
            write(args.run_root / "requests" / (label + ".json"), record(request))
            item = {
                "case_id": case["id"],
                "prompt_version": version,
                "input_sha256": case["input_sha256"],
                "request_sha256": digest(record(request)),
                "input_token_upper_bound": request_size(request)[1],
                "status": "prepared",
                "human_review": {"reviewer": None, "verdict": "pending", "rationale": None},
            }
            results["cases"].append(item)
            prepared.append((request, manifest, item))
        if len(pair) == 2:
            assert pair[0].keys() == pair[1].keys()
            assert {key for key in pair[0] if pair[0][key] != pair[1][key]} == {
                "template_version"
            }

    assert len(prepared) == expected_calls
    total = sum(item["input_token_upper_bound"] for _, _, item in prepared)
    assert total <= MAX_INPUT_TOKENS
    results["total_input_token_upper_bound"] = total
    results["summary"] = summarize_cases(results["cases"])
    write(args.run_root / "results.json", results)

    if args.execute:
        provider = build_eval_provider(settings, MODEL_PROFILES)
        for request, manifest, item in prepared:
            label = item["case_id"] + "/" + item["prompt_version"]
            try:
                described = provider.describe(request)
                item["model_settings"] = described
                if results["api_backend"] is None:
                    results["api_backend"] = described.get("api_backend")
                assert results["actual_generation_calls"] < expected_calls
                results["actual_generation_calls"] += 1
                item["status"] = "started"
                write(args.run_root / "results.json", results)
                response = provider.generate(request)
                write(args.run_root / "responses" / (label + ".json"), record(response))
                item["response_sha256"] = digest(record(response))
                item["input_tokens"] = response.input_tokens
                item["output_tokens"] = response.output_tokens
                item["latency_ms"] = response.latency_ms
                item["finish_reason"] = response.finish_reason
                item["raw_finish_reason"] = response.raw_finish_reason
                item["status"] = "generated"
                try:
                    if not is_complete_finish_reason(response.finish_reason):
                        raise ModelFailure("draft_finish_incomplete")
                    validated = drafting.validate(response.text, request, manifest)
                    item["structural_validation"] = "passed"
                    warnings = detect_mfi_reviewer_warnings(
                        validated.document,
                        unit_kind=json.loads(request.input_text)["unit"]["kind"],
                    )
                    item["reviewer_warning_codes"] = [w.code for w in warnings]
                except ModelFailure as error:
                    item["structural_validation"] = error.code
                    item["validation_error_kind"] = classify_validation_error(error)
            except ModelFailure as error:
                item.update(
                    status="failed",
                    failure_code=error.code,
                    diagnostic=error.diagnostic,
                )
            results["summary"] = summarize_cases(results["cases"])
            write(args.run_root / "results.json", results)

    print(
        f"{results['mode']}: {len(prepared)} requests ({args.prompt_versions}); "
        f"{results['actual_generation_calls']} real calls; "
        f"provider={settings['provider']} model={settings['model']}; human semantic review pending"
    )


if __name__ == "__main__":
    main()
