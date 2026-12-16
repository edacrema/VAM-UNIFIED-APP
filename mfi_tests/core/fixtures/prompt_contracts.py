"""4b cases reuse the immutable Session 4 seed, not its expected results.

Only synthetic inputs/projection are substituted. Production assemble, request
storage, calls, validation, repair and candidate reuse all run unmodified.
"""

import json
from types import SimpleNamespace
from unittest.mock import patch

from app.services.mfi_drafter import drafting, prompt_policy
from app.services.mfi_drafter.preparation_service import read_json
from app.shared.persistence.records import record, update
from fixtures import refactor_contracts as old


class SeedReady(Exception):
    pass


def seed(root, mode, kind, rewrite, *, version=prompt_policy.VERSION, transform=None):
    captured = {}
    assemble = drafting.assemble

    def prepare(deps, context):
        manifest = drafting.read_evidence(deps, old.uid(1))
        full = kind != "slice"

        def configure(tx, operation, session):
            update(tx, "sessions", old.uid(1), session, prompt_version=version)
            collection = "full_review" if full else "draft_slice"
            policy = tx.get(collection, old.uid(1))
            if version in prompt_policy.SUPPORTED_VERSIONS:
                policy["configuration"]["template_version"] = prompt_policy.template(
                    full=full, integrated=mode == "integrated", version=version
                )
            update(tx, collection, old.uid(1), policy)

        context.publish(configure)
        captured.update(deps=deps, context=context, manifest=manifest)
        if transform:
            transform(deps, context, manifest)
        assemble(deps, context)
        raise SeedReady

    with patch.object(drafting, "assemble", prepare):
        try:
            old.draft_case(root, mode, kind, rewrite)
        except SeedReady:
            pass
        else:
            raise AssertionError("Production assembler was not reached")
    return SimpleNamespace(**captured)


def generate(case):
    with patch.object(drafting, "read_evidence", return_value=case.manifest):
        drafting.draft(case.deps, case.context)
    return case.deps.model.requests


def capture(case):
    requests = generate(case)
    assert len(requests) == 2
    base, repair = requests
    key = str(old.uid(2)) + ":0"
    package = case.deps.repository.read("draft_packages", key)
    assert record(base) == read_json(case.deps.artifacts, package["request"])
    # A published candidate is a durable result, not a reason to call again.
    generate(case)
    assert len(requests) == 2
    with case.deps.repository.transaction() as tx:
        calls = sorted(tx.scan("draft_calls"), key=lambda c: c["attempt"])
    assert len(calls) == 2
    payload = json.loads(base.input_text)
    return {
        "base": record(base),
        "repair": record(repair),
        "metadata": {
            "configuration": package["configuration"],
            "recorded_call_templates": sorted(c["template_version"] for c in calls),
            "payload_template": payload["template_version"],
            "packaging_policy": payload["packaging_policy"],
            "input_fields": sorted(payload),
            "request_fingerprint": package["request_fingerprint"],
        },
        "lineage": {
            "prompt_identity": package.get("prompt_identity"),
            "calls": [
                {
                    "attempt": c["attempt"],
                    "configuration": c["configuration"],
                    "model_settings": c["model_settings"],
                    "prompt_identity": c.get("prompt_identity"),
                    "request_fingerprint": c["request_fingerprint"],
                    "template_version": c["template_version"],
                }
                for c in calls
            ],
        },
    }
