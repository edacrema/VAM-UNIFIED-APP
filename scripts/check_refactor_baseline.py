"""Verify the refactor baseline; updating it requires explicit --write.

No provider calls. Only synthetic temporary storage is created. The historical
audit is input evidence and is never rewritten. See docs/refactoring/session-01-contracts.md.
"""

import argparse
import ast
import hashlib
import importlib
import inspect
import json
import sys
import tempfile
import textwrap
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def initialize(source_root=ROOT):
    source_root = source_root.resolve()
    # Explicit source ownership: never mix fixture imports from two checkouts.
    assert (source_root / "mfi_tests/core/fixtures/refactor_contracts.py").is_file()
    sys.path[:0] = [str(source_root), str(source_root / "mfi_tests/core")]
    import app
    from fixtures import refactor_contracts

    assert Path(app.__file__).resolve().is_relative_to(source_root)
    assert (
        Path(refactor_contracts.__file__)
        .resolve()
        .is_relative_to(source_root / "mfi_tests/core")
    )


def source_module(source_root, old, new):
    """Resolve one of two explicit layouts; neither missing nor mixed is allowed."""
    paths = [
        source_root / (name.replace(".", "/") + ".py")
        for name in (old, new)
    ]
    assert sum(path.is_file() for path in paths) == 1, (old, new, source_root)
    selected = old if paths[0].is_file() else new
    module = importlib.import_module(selected)
    assert (
        Path(module.__file__)
        .resolve()
        .is_relative_to(source_root.resolve())
    )
    return module


def expected_snapshot(source_root=ROOT):
    """Keep the historical baseline intact; authorize only enumerated Python names."""
    expected = json.loads(
        (ROOT / "contracts/refactor-baseline-v1.json").read_text(encoding="utf-8")
    )
    manifests = [
        json.loads((ROOT / "contracts" / name).read_text(encoding="utf-8"))
        for name in ("python-renames-session-02.json", "python-renames-session-03.json")
    ]
    assert all(manifest["schema_version"] == 1 for manifest in manifests)
    names = expected["persistent_identity"]["python_names"]
    seen = set()
    for entry in [entry for manifest in manifests for entry in manifest["renames"]]:
        key = entry["old"].rsplit(".", 1)[1]
        assert key not in seen and names[key] in (entry["old"], entry["new"])
        seen.add(key)
        old_module, old_name = entry["old"].rsplit(".", 1)
        new_module, new_name = entry["new"].rsplit(".", 1)
        assert old_name == new_name
        # A defining module may remain (graph factories now import their states).
        # Select the actual class definition, never an alias or the current checkout.
        candidates = [
            name
            for name in (old_module, new_module)
            if (
                path := source_root / (name.replace(".", "/") + ".py")
            ).is_file()
            and any(
                isinstance(node, ast.ClassDef) and node.name == key
                for node in ast.parse(path.read_text(encoding="utf-8")).body
            )
        ]
        assert len(candidates) == 1, (key, candidates, source_root)
        module = importlib.import_module(candidates[0])
        assert (
            Path(module.__file__)
            .resolve()
            .is_relative_to(source_root.resolve())
        )
        cls = getattr(module, key)
        qualified = cls.__module__ + "." + cls.__qualname__
        assert qualified in (entry["old"], entry["new"])
        names[key] = qualified
    return expected


def text_hash(value):
    return {
        "characters": len(value),
        "sha256_utf8": hashlib.sha256(value.encode("utf-8")).hexdigest(),
    }


def snapshot(scratch, source_root=ROOT):
    from app.services.mfi_drafter import (
        analysis,
        drafting,
        graph,
        methodology,
        prompts,
        review_flow,
        schemas,
        workspace,
    )
    from app.services.mfi_drafter.context_service import digest
    from app.services.mfi_drafter.identity import context_token
    from app.services.mfi_drafter.nodes import (
        human_review,
        prepare_workspace,
        resolve_context_failure,
    )
    from fixtures.refactor_contracts import (
        KINDS,
        draft_case,
        request_snapshot,
        uid,
    )

    LocalArtifacts = source_module(
        source_root,
        "app.shared.cloud.local.artifacts",
        "app.shared.infrastructure.local.artifacts",
    ).LocalArtifacts
    thread_config = source_module(
        source_root,
        "app.shared.cloud.local.checkpoints",
        "app.shared.infrastructure.local.checkpoints",
    ).thread_config
    CanonicalDocument = source_module(
        source_root,
        "app.shared.documents.schema",
        "app.shared.documents.rich_text.schema",
    ).CanonicalDocument
    from app.shared.types import ArtifactRef
    from langgraph.types import Interrupt

    blocks = {
        name: text_hash(value)
        if isinstance(value, str)
        else {key: text_hash(item) for key, item in sorted(value.items())}
        for name, value in vars(prompts).items()
        if name.isupper() and isinstance(value, (str, dict))
    }
    audit = json.loads(
        (ROOT / "docs/integration-audit/prompt-manifest.json").read_text(
            encoding="utf-8"
        )
    )
    expected_blocks = {
        name: value
        for name, value in audit["hitl"]["blocks"].items()
        if not name.startswith("CONTEXT_")
    }
    assert blocks == expected_blocks, (
        "Prompt blocks differ from historical audit"
    )
    requests, variants = {}, {}
    for mode in ("preclassified", "integrated"):
        for kind in ("slice", *KINDS):
            for rewrite in (False, True):
                name = f"{mode}/{kind}/{'rewrite' if rewrite else 'draft'}"
                first, repair, metadata = draft_case(
                    scratch / name, mode, kind, rewrite
                )
                requests[name] = {
                    "base": request_snapshot(first),
                    "repair": request_snapshot(repair),
                    "metadata": metadata,
                }
                variants[name] = text_hash(first.instructions)
                variants[name + "/structural-repair"] = text_hash(repair.instructions)
    assert variants == audit["hitl"]["static_instruction_variants"], (
        "Actual instruction composition differs from audit"
    )

    route_record = {}
    routing_deps = SimpleNamespace(
        repository=SimpleNamespace(read=lambda *_: route_record)
    )
    routing_context = SimpleNamespace(session_id=str(uid(1)))
    namespaces = {
        name: graph.preparation_graph(
            routing_deps, routing_context, None, namespace=name
        )
        for name in ("mfi-preparation-v1", "mfi-preparation-v3")
    }
    namespaces[drafting.NAMESPACE] = graph.drafting_graph(
        routing_deps, routing_context, None
    )
    namespaces[review_flow.NAMESPACE] = graph.full_review_graph(
        routing_deps, routing_context, None
    )
    topology = {}
    for name, compiled in namespaces.items():
        # get_graph() omits dynamic routes with no path_map. Inspect actual
        # unconditional edges and evaluate every routing outcome on synthetic state.
        branches = {}
        for origin, routes in compiled.builder.branches.items():
            assert len(routes) == 1
            branch = next(iter(routes.values())).path
            samples = {
                "__start__": [
                    ("initial", {}, {}),
                    ("reopen", {"resume": {"action": "reopen"}}, {}),
                ],
                "select_unit": [
                    ("complete", {"unit_id": None}, {}),
                    *[
                        (status, {"unit_id": str(uid(2))}, {"status": status})
                        for status in ("pending", "awaiting_review", "needs_review")
                    ],
                ],
                "human_review": [
                    (action, {"resume": {"action": action}}, {})
                    for action in ("confirm", "rewrite", "reopen")
                ],
                "context_retrieval": [
                    ("available", {}, {"outcomes": []}),
                    ("failed", {}, {"outcomes": [{"status": "failed"}]}),
                ],
                "resolve_context_failure": [
                    (action, {"decision": action}, {})
                    for action in ("retry_failed", "continue_available")
                ],
            }[origin]
            branches[origin] = {}
            for label, state, saved in samples:
                route_record.clear()
                route_record.update(saved)
                branches[origin][label] = branch.invoke(state)
        topology[name] = {
            "nodes": sorted(compiled.builder.nodes),
            "edges": sorted([list(edge) for edge in compiled.builder.edges]),
            "conditional_routes": branches,
        }

    def calls(function, call_name):
        tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
        return sorted(
            ast.unparse(node)
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == call_name
        )

    units = workspace.plan_units(
        {"session_id": str(uid(1))},
        uid(3),
        {
            "dimensions": [{"section_id": "availability", "title": "Availability"}],
            "markets": [
                {"section_id": "synthetic-market", "title": "Synthetic market"}
            ],
        },
    )
    artifact = LocalArtifacts(scratch / "identity").put_immutable(
        b"identity fixture", "text/plain"
    )
    return {
        "schema_version": 1,
        "source_commit": "81dd7c2b78ea588b739feca8bedfa69fce20cc51",
        "normalization": "No request fields removed. Fixed synthetic UUIDs, dates, text and quantities; runtime call IDs/timestamps are not request fields. JSON schema and stored JSON hashes use canonical sorted compact UTF-8; instructions and input_text use exact UTF-8; repository text reads normalize CRLF to LF.",
        "existing_contracts": {
            path: digest(json.loads((source_root / path).read_text(encoding="utf-8")))
            for path in (
                "contracts/openapi-v1.json",
                "contracts/fixtures/editor-v1.json",
                "contracts/fixtures/commands-v1.json",
            )
        },
        "prompt_blocks": blocks,
        "requests": requests,
        "graphs": topology,
        "persistent_identity": {
            "analysis_versions": {
                name: value
                for name, value in vars(analysis).items()
                if "VERSION" in name and isinstance(value, (str, tuple, frozenset, set))
            },
            "analysis_schema": methodology.ANALYSIS_SCHEMA_VERSION,
            "methodology": methodology.METHODOLOGY_VERSION,
            "thread_config": thread_config(uid(1)),
            "unit_plan": [
                {
                    "unit_id": str(u.unit_id),
                    "kind": u.kind,
                    "drafting_position": u.drafting_position,
                    "document_position": u.document_position,
                }
                for u in units
            ],
            "artifact": artifact.model_dump(mode="json"),
            "market_context_tokens": {
                name: context_token(name) for name in ("Café", "Cafe", "Market A")
            },
            "evidence_uuid5": calls(prepare_workspace.prepare_workspace, "uuid5"),
            "review_uuid5": calls(drafting.publish_draft, "uuid5"),
            "interrupts": {
                "human_review": calls(human_review.human_review, "interrupt"),
                "full_review": calls(human_review.full_review, "interrupt"),
                "source_decision": calls(
                    resolve_context_failure.resolve_context_failure, "interrupt"
                ),
            },
            "python_names": {
                cls.__name__: cls.__module__ + "." + cls.__qualname__
                for cls in (
                    graph.PreparationState,
                    graph.DraftState,
                    CanonicalDocument,
                    ArtifactRef,
                    schemas.TextRevision,
                    schemas.ConfirmationEvent,
                    schemas.ReviewAction,
                    Interrupt,
                )
            },
        },
    }


def render(value):
    return (
        json.dumps(
            value,
            indent=2,
            ensure_ascii=False,
            sort_keys=True,
            default=lambda value: sorted(value),
        )
        + "\n"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true")
    action.add_argument(
        "--write", action="store_true", help="Intentional reviewed baseline update only"
    )
    parser.add_argument(
        "--source-root", type=Path, default=ROOT, help="Read-only source comparison"
    )
    args = parser.parse_args()
    initialize(args.source_root)
    scratch_root = ROOT / "qa/refactor-baseline"
    scratch_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="run-", dir=scratch_root) as folder:
        assert Path(folder).resolve().is_relative_to(scratch_root.resolve())
        payload = render(snapshot(Path(folder), args.source_root))
    target = ROOT / "contracts/refactor-baseline-v1.json"
    if args.check:
        if (
            not target.exists()
            or render(expected_snapshot(args.source_root)) != payload
        ):
            raise SystemExit(
                "Refactor contract drift. Inspect the change; do not regenerate expected values to hide it."
            )
        print(
            "Refactor baseline verified: 40 draft/repair requests, API anchors and persistent identities"
        )
    else:
        target.write_text(payload, encoding="utf-8", newline="\n")
        print(target)


if __name__ == "__main__":
    main()
