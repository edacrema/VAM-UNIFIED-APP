"""Synthetic P03 fixture only. Infrastructure is the production local composition."""

from uuid import UUID, uuid4

from app.bootstrap import compose
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.revisions import new_operation
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.infrastructure.config import Settings
from app.shared.persistence.records import record

SESSION = UUID("30000000-0000-4000-8000-000000000001")
UNIT = UUID("30000000-0000-4000-8000-000000000002")
EVIDENCE = UUID("30000000-0000-4000-8000-000000000003")


def dependencies(root):
    return compose(Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(root)}))


def document(text="Synthetic candidate – café"):
    return CanonicalDocument.model_validate(
        {"blocks": [{"type": "paragraph", "content": [{"type": "text", "text": text}]}]}
    )


def seed(root):
    deps = dependencies(root)
    artifact = deps.artifacts.put_immutable(b"explicit synthetic fixture", "text/plain")
    session = s.ReportSession(
        session_id=SESSION,
        revision=0,
        created_at=now(),
        updated_at=now(),
        country="Synthetic",
        assessment_period=s.AssessmentPeriod(start="2026-01-01", end="2026-01-31"),
        input=artifact,
        configuration_version="test-v1",
        analytical_version="test-v1",
        prompt_version="test-only",
        evidence_version_id=EVIDENCE,
        ordered_unit_ids=(UNIT,),
        active_unit_id=UNIT,
        status="preparing",
    )
    op = new_operation(session, uuid4(), "draft")
    session = session.model_copy(update={"active_operation_id": op.operation_id})
    unit = s.ReviewUnit(
        session_id=SESSION,
        unit_id=UNIT,
        revision=0,
        kind="dimension",
        dimension_id="availability",
        title="Synthetic",
        drafting_position=0,
        document_position=0,
        status="pending",
        evidence_version_id=EVIDENCE,
    )
    evidence = s.EvidenceManifest(
        evidence_version_id=EVIDENCE,
        session_id=SESSION,
        created_at=now(),
        input_sha256=artifact.sha256,
        analytical_profile=artifact,
        analytical_version="test-only",
        source_outcomes=tuple(
            s.SourceOutcome(
                outcome_id=uuid4(),
                revision=0,
                provider=p,
                status="no_results",
                request_scope="Injected fixture only",
                attempt=1,
                completed_at=now(),
            )
            for p in ("seerist", "reliefweb")
        ),
        preparation=s.PreparationChecks(
            analysis_complete=True,
            sources_resolved=True,
            context_complete=True,
            applicable_figures_complete=True,
            artifacts_verified=True,
        ),
    )
    with deps.repository.transaction() as tx:
        tx.put("sessions", SESSION, record(session))
        tx.put("units", UNIT, record(unit))
        tx.put("evidence", EVIDENCE, record(evidence), immutable=True)
        tx.put("operations", op.operation_id, record(op))
    return deps, op


def command(deps, *, confirm=False, text="Latest unsaved edit – Україна"):
    session = deps.repository.read("sessions", SESSION)
    unit = deps.repository.read("units", UNIT)
    kwargs = dict(
        request_id=uuid4(),
        expected_session_revision=session["revision"],
        expected_unit_revision=unit["revision"],
        document=document(text),
    )
    if confirm:
        return s.ConfirmUnit(**kwargs, expected_evidence_version_id=EVIDENCE, dependencies=())
    return s.SaveDraft(**kwargs)
