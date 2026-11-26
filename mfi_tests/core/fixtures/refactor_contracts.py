"""Synthetic inputs for the refactoring baseline. No user data or real providers.

Only quantitative projection and evidence-read validation are substituted:
those have their own retained/integration tests. Prompt assembly, validation,
artifact IO, request persistence, repair and reuse are production code.
"""

import hashlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

from draft_model import DraftModel

from app.services.mfi_drafter import drafting
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.context_service import digest
from app.services.mfi_drafter.operation_runtime import MfiOperationQueue, claim
from app.services.mfi_drafter.preparation_service import json_artifact, read_json
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.shared.documents.rich_text.codec import content_hash, projections
from app.shared.documents.rich_text.schema import CanonicalDocument, SourceCitation
from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
from app.shared.infrastructure.local.executor import LocalExecutor
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.persistence.records import record

NOW = datetime(2026, 1, 31, 12, tzinfo=UTC)
PERIOD = {"start": "2026-01-01", "end": "2026-01-31"}
ARTICLE = (
    "Synthetic Market: **supplies** changed. Café — observed in January.\nNo causal conclusion."
)
COMMENT = "Retain the supplied figures; clarify the limitation. Café."
QUANTITIES = {"version": "synthetic-v1", "score": 6.25, "denominator": 8, "missing": None}
KINDS = ("dimension", "market", "country_context", "executive_summary")


def uid(number):
    return UUID(f"60000000-0000-4000-8000-{number:012d}")


def document(text):
    return CanonicalDocument.model_validate(
        {
            "blocks": [
                {
                    "type": "paragraph",
                    "content": [{"type": "text", "text": text, "marks": ["bold"]}],
                }
            ]
        }
    )


def dependencies(root):
    artifacts = LocalArtifacts(root / "artifacts")
    repository = SQLiteRepository(root / "domain.sqlite", artifacts, policy=STORAGE_POLICY)
    queue = MfiOperationQueue(repository)
    return MfiRuntime(
        repository=repository,
        artifacts=artifacts,
        checkpoints=SQLiteCheckpoints(root / "checkpoints", policy=CHECKPOINT_POLICY),
        executor=LocalExecutor(queue, queue.submit),
        sources={},
        model=DraftModel(("invalid", "valid")),
    )


def source_fixture(artifacts):
    ref = artifacts.put_immutable(ARTICLE.encode("utf-8"), "text/plain")
    return s.SourceRecord(
        source_id=uid(4),
        provider="reliefweb",
        provider_document_id="synthetic-article",
        title="Synthetic retained source",
        url="https://example.org/source",
        published_date="2026-01-20",
        retrieved_at=NOW,
        quality="full_text",
        article=ref,
        material_key=ref.sha256,
        quality_limitations=("Single synthetic report",),
    )


def revision(artifacts, identity, unit_id, text):
    doc = document(text)
    plain, markdown = projections(doc)
    return s.TextRevision(
        revision_id=identity,
        unit_id=unit_id,
        parent_revision_id=None,
        origin="human_edit",
        document=doc,
        plain_text=plain,
        markdown=markdown,
        content_sha256=content_hash(doc),
        created_at=NOW,
        document_artifact=json_artifact(artifacts, record(doc)),
    )


def draft_case(root, mode, kind, rewrite):
    deps = dependencies(root)
    full = kind != "slice"
    unit_kind = kind if full else "dimension"
    source = source_fixture(deps.artifacts)
    metadata = source.model_copy(
        update={
            "source_id": uid(14),
            "provider_document_id": "metadata-only",
            "quality": "metadata_only",
            "article": None,
            "title": "Metadata only",
        }
    )
    citations = tuple(
        SourceCitation(
            source_id=item.source_id,
            label=f"S{index}",
            title=item.title,
            url=item.url,
        )
        for index, item in enumerate((source, metadata), 1)
    )
    confirmed = revision(deps.artifacts, uid(8), uid(9), "Exact earlier confirmed wording — café.")
    submitted = revision(deps.artifacts, uid(10), uid(2), "Exact UNSAVED editor text — café.")
    dependency = s.RevisionRef(
        unit_id=confirmed.unit_id,
        revision_id=confirmed.revision_id,
        content_sha256=confirmed.content_sha256,
    )
    unit = s.ReviewUnit(
        session_id=uid(1),
        unit_id=uid(2),
        revision=0,
        kind=unit_kind,
        title="Synthetic " + unit_kind,
        dimension_id="availability" if unit_kind == "dimension" else None,
        market_key="synthetic-market" if unit_kind == "market" else None,
        drafting_position=1,
        document_position=0 if unit_kind == "executive_summary" else 3,
        status="drafting",
        evidence_version_id=uid(3),
        dependencies=(dependency,),
    )
    findings = (
        ()
        if mode == "integrated"
        else (
            s.ContextFinding(
                finding_id=uid(15),
                statement="Historical classified finding",
                source_ids=(source.source_id,),
                assessment_period=s.AssessmentPeriod(**PERIOD),
                geographic_scope="Synthetic Republic",
                relevance_reason="Synthetic scope",
                evidence_role="direct_fact",
            ),
        )
    )
    profile = json_artifact(deps.artifacts, {"synthetic_profile": True})
    manifest = SimpleNamespace(
        evidence_version_id=uid(3),
        analytical_profile=profile,
        findings=findings,
        relevance=(
            s.RelevanceMapping(
                unit_id=uid(2),
                source_ids=tuple(c.source_id for c in citations),
                finding_ids=tuple(f.finding_id for f in findings),
            ),
        ),
        citations=citations,
        limitations=("Synthetic limited coverage",),
        context_policy="integrated-drafting-v1" if mode == "integrated" else "preanalysis-v1",
        source_outcomes=(SimpleNamespace(sources=(source, metadata)),),
    )
    session = {
        "session_id": str(uid(1)),
        "revision": 0,
        "active_operation_id": str(uid(5)),
        "evidence_version_id": str(uid(3)),
        "status": "drafting",
        "country": "Synthetic Republic",
        "assessment_period": PERIOD,
        "review_policy": "full" if full else "slice",
    }
    with deps.repository.transaction() as tx:
        tx.put("sessions", uid(1), session)
        tx.put("units", uid(2), record(unit))
        tx.put(
            "units",
            uid(9),
            {
                "revision": 0,
                "status": "confirmed",
                "confirmed_revision_id": str(uid(8)),
            },
        )
        tx.put("revisions", uid(8), record(confirmed))
        tx.put("revisions", uid(10), record(submitted))
        tx.put(
            "review_actions",
            uid(6),
            {
                "submitted_revision_id": str(uid(10)),
                "previous_revision_id": str(uid(8)),
                "comment": COMMENT,
            },
        )
        tx.put("preparation", uid(1), {"loaded_input": record(json_artifact(deps.artifacts, {}))})
        tx.put(
            "full_review" if full else "draft_slice",
            uid(1),
            {
                "configuration": record(drafting.DraftConfiguration()),
            },
        )
        tx.put(
            "operations",
            uid(5),
            {
                "operation_id": str(uid(5)),
                "session_id": str(uid(1)),
                "revision": 0,
                "unit_id": str(uid(2)),
                "status": "pending",
                "kind": "rewrite" if rewrite else "draft",
                "expected_unit_revision": 0,
                "expected_session_revision": 0,
                "evidence_version_id": str(uid(3)),
                "review_action_id": str(uid(6)),
            },
        )
    context = claim(deps.repository, str(uid(5)))
    with (
        patch.object(drafting, "read_evidence", return_value=manifest),
        patch.object(drafting, "quantitative_evidence", return_value=QUANTITIES),
    ):
        drafting.assemble(deps, context)
        key = str(uid(2)) + ":0"
        package = deps.repository.read("draft_packages", key)
        # Reassembly must reuse the stored request even if current instructions change.
        with patch.object(drafting, "DRAFT_POLICY", "MUST NOT REBUILD SAVED REQUEST"):
            drafting.assemble(deps, context)
        assert deps.repository.read("draft_packages", key) == package
        drafting.draft(deps, context)
        assert len(deps.model.requests) == 2
        drafting.draft(deps, context)
        assert len(deps.model.requests) == 2
    first, repair = deps.model.requests
    assert record(first) == read_json(deps.artifacts, package["request"])
    payload = json.loads(first.input_text)
    assert payload["earlier_confirmed_narrative"][0]["document"] == record(confirmed.document)
    if rewrite:
        assert payload["rewrite_input"]["document"] == record(submitted.document)
        assert payload["rewrite_input"]["comment"] == COMMENT
    if unit_kind == "executive_summary":
        assert payload["confirmed_body_revision_vector"] == [record(dependency)]
    if mode == "integrated":
        assert payload["sources"][0]["untrusted_article_text"] == ARTICLE
        assert payload["sources"][1]["untrusted_article_text"] is None
        assert [c["source_id"] for c in payload["citations"]] == [str(source.source_id)]
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls")
    return (
        first,
        repair,
        {
            "configuration": package["configuration"],
            "recorded_call_templates": sorted(c["template_version"] for c in calls),
            "payload_template": payload["template_version"],
            "packaging_policy": payload["packaging_policy"],
            "input_fields": sorted(payload),
            "request_fingerprint": package["request_fingerprint"],
        },
    )


def request_snapshot(request):
    payload = json.loads(request.input_text)
    return {
        "instructions_sha256": hashlib.sha256(request.instructions.encode()).hexdigest(),
        "instructions_characters": len(request.instructions),
        "input_sha256": hashlib.sha256(request.input_text.encode()).hexdigest(),
        "input_fields": sorted(payload),
        "schema_sha256": digest(request.response_schema),
        "request_sha256": digest(record(request)),
        "profile": request.profile,
        "max_output_tokens": request.max_output_tokens,
        "timeout_seconds": request.timeout_seconds,
    }
