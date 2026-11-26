from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.services.mfi_drafter.contracts import (
    ContractError,
    command_hash,
    transition_session,
    transition_unit,
    validate_action,
    validate_completion,
    validate_confirmation,
    validate_expected,
    validate_source_decision,
)
from app.services.mfi_drafter.schemas import (
    ConfirmUnit,
    EvidenceManifest,
    FailedSourceVersion,
    RevisionRef,
    SaveDraft,
    SourceDecision,
    SourceOutcome,
)
from app.services.mfi_drafter.schemas import (
    SessionStatus as S,
)
from app.services.mfi_drafter.schemas import (
    UnitStatus as U,
)
from review_harness import ReviewHarness


def command(session, unit, document):
    return ConfirmUnit(
        request_id=uuid4(),
        expected_session_revision=session.revision,
        expected_unit_revision=unit.revision,
        expected_evidence_version_id=unit.evidence_version_id,
        dependencies=unit.dependencies,
        document=document,
    )


def test_save_never_confirms_and_confirm_accepts_exact_unsaved_editor_text(
    session, unit, evidence, proof_request
):
    harness = ReviewHarness(session, unit, evidence)
    original = harness.save(
        SaveDraft(
            request_id=uuid4(),
            expected_session_revision=4,
            expected_unit_revision=2,
            document=proof_request.document,
        )
    )
    assert harness.unit.confirmed_revision_id is None
    assert harness.confirmations == harness.successor_intents == []
    assert harness.session.status == S.REVIEW
    payload = proof_request.document.model_dump(mode="json")
    payload["blocks"][0]["content"][0]["text"] = "Latest visible editor wording Ω"
    changed = proof_request.document.model_validate(payload)
    confirm = command(harness.session, harness.unit, changed)
    event = harness.confirm(confirm)
    accepted = harness.revisions[event.revision_id]
    assert accepted.document == changed and accepted.revision_id != original.revision_id
    assert harness.revisions[original.revision_id].document == proof_request.document
    assert harness.confirm(confirm) == event
    assert len(harness.confirmations) == len(harness.successor_intents) == 1
    with pytest.raises(ValueError, match="idempotency_conflict"):
        harness.confirm(confirm.model_copy(update={"document": proof_request.document}))


@pytest.mark.parametrize(
    "field,value,code",
    [
        ("expected_session_revision", 0, "stale_session_revision"),
        ("expected_unit_revision", 0, "stale_unit_revision"),
    ],
)
def test_stale_edits_cannot_overwrite_current_revisions(
    session, unit, proof_request, field, value, code
):
    stale = command(session, unit, proof_request.document).model_copy(update={field: value})
    with pytest.raises(ContractError) as caught:
        validate_expected(stale, session, unit)
    assert caught.value.status == 409 and caught.value.error.code == code
    assert caught.value.error.latest_unit_revision == 2


def test_unknown_citation_empty_content_and_changed_dependencies_cannot_confirm(
    session, unit, evidence, proof_request
):
    valid = command(session, unit, proof_request.document)
    validate_confirmation(valid, session, unit, evidence, current_dependencies=())
    with pytest.raises(ContractError, match="dependencies"):
        validate_confirmation(
            valid.model_copy(
                update={
                    "dependencies": (
                        RevisionRef(unit_id=uuid4(), revision_id=uuid4(), content_sha256="a" * 64),
                    )
                }
            ),
            session,
            unit,
            evidence,
            current_dependencies=(),
        )
    empty = proof_request.document.model_validate(
        {"blocks": [{"type": "paragraph", "content": []}]}
    )
    with pytest.raises(ContractError, match="nonempty"):
        validate_confirmation(
            valid.model_copy(update={"document": empty}),
            session,
            unit,
            evidence,
            current_dependencies=(),
        )


def test_matching_client_and_unit_cannot_confirm_stale_authoritative_dependencies(
    session, unit, evidence, proof_request
):
    old = RevisionRef(unit_id=uuid4(), revision_id=uuid4(), content_sha256="a" * 64)
    dependent = unit.model_copy(update={"dependencies": (old,)})
    submitted = command(session, dependent, proof_request.document)
    current = old.model_copy(update={"revision_id": uuid4(), "content_sha256": "b" * 64})
    with pytest.raises(ContractError) as caught:
        validate_confirmation(
            submitted, session, dependent, evidence, current_dependencies=(current,)
        )
    assert caught.value.error.code == "stale_dependencies"


def test_request_fingerprint_includes_route_target_and_action(session, unit, proof_request):
    payload = command(session, unit, proof_request.document)
    original = command_hash(payload, action="confirm", target_id=unit.unit_id)
    assert original == command_hash(
        ConfirmUnit.model_validate_json(payload.model_dump_json()),
        action="confirm",
        target_id=unit.unit_id,
    )
    assert original != command_hash(payload, action="confirm", target_id=uuid4())
    assert original != command_hash(payload, action="rewrite", target_id=unit.unit_id)


def test_in_flight_operation_blocks_all_mutations(session, unit):
    busy = session.model_copy(update={"active_operation_id": uuid4()})
    for action in ("save", "confirm", "rewrite", "reopen"):
        with pytest.raises(ContractError, match="active operation"):
            validate_action(action, busy, unit)


def test_human_pauses_source_decisions_and_preparation_gate():
    assert transition_session(S.PREPARING, "source_failed") == S.CONTEXT_DECISION
    for decision in ("retry_failed", "continue_available"):
        assert transition_session(S.CONTEXT_DECISION, decision) == S.PREPARING
    with pytest.raises(ValueError, match="Frozen"):
        transition_session(S.PREPARING, "prepared")
    assert transition_session(S.PREPARING, "prepared", evidence_ready=True) == S.DRAFTING
    assert transition_session(S.DRAFTING, "candidate_saved") == S.REVIEW
    assert transition_session(S.REVIEW, "save") == S.REVIEW


def test_rewrite_failure_and_retry_never_confirm():
    assert transition_unit(U.REVIEW, "rewrite") == U.DRAFTING
    assert transition_unit(U.DRAFTING, "failed") == U.FAILED
    assert transition_unit(U.FAILED, "return_to_saved_review") == U.REVIEW
    assert transition_session(S.DRAFTING, "failed") == S.FAILED
    assert transition_session(S.FAILED, "retry", retry_target=S.DRAFTING) == S.DRAFTING
    assert transition_unit(U.DRAFTING, "candidate_saved") == U.REVIEW
    with pytest.raises(ValueError):
        transition_unit(U.DRAFTING, "confirm")


def test_reopen_invalidations_and_completion_are_explicit(session, unit):
    confirmed = unit.model_copy(update={"status": U.CONFIRMED, "confirmed_revision_id": uuid4()})
    validate_action("reopen", session, confirmed)
    assert transition_session(S.COMPLETED, "reopen") == S.NEEDS_REVIEW
    assert transition_unit(U.CONFIRMED, "reopen") == U.REVIEW
    assert transition_unit(U.CONFIRMED, "dependency_changed") == U.NEEDS_REVIEW
    with pytest.raises(ValueError):
        transition_session(S.REVIEW, "all_confirmed")
    assert transition_session(S.REVIEW, "all_confirmed", completion_valid=True) == S.ASSEMBLING
    assert transition_session(S.ASSEMBLING, "assembled") == S.COMPLETED
    with pytest.raises(ContractError):
        validate_action("reopen", session.model_copy(update={"status": S.PREPARING}), confirmed)


def test_empty_retrieval_failure_and_stale_source_decision_are_distinct(session, evidence):
    original = evidence.source_outcomes[0].model_dump()
    empty = SourceOutcome.model_validate({**original, "status": "no_results", "sources": ()})
    failed = SourceOutcome.model_validate(
        {**original, "status": "failed", "sources": (), "diagnostic_code": "source_timeout"}
    )
    with pytest.raises(ValidationError):
        SourceOutcome.model_validate({**original, "status": "succeeded", "sources": ()})
    paused = session.model_copy(update={"status": S.CONTEXT_DECISION})
    decision = SourceDecision(
        request_id=uuid4(),
        expected_session_revision=4,
        decision="continue_available",
        failed_sources=(
            FailedSourceVersion(outcome_id=failed.outcome_id, revision=failed.revision),
        ),
    )
    validate_source_decision(decision, paused, (failed, empty))
    with pytest.raises(ContractError, match="failed source versions"):
        validate_source_decision(decision, paused, (empty,))


@pytest.mark.parametrize(
    "field",
    [
        "analysis_complete",
        "sources_resolved",
        "context_complete",
        "applicable_figures_complete",
        "artifacts_verified",
    ],
)
def test_each_incomplete_preparation_requirement_blocks_manifest(evidence, field):
    payload = evidence.model_dump(mode="json")
    payload["preparation"][field] = False
    with pytest.raises(ValidationError, match="Unfinished preparation"):
        EvidenceManifest.model_validate(payload)


def test_frozen_evidence_requires_acknowledged_failure_and_rejects_mutation(evidence):
    with pytest.raises(ValidationError, match="frozen"):
        evidence.input_sha256 = "b" * 64
    payload = evidence.model_dump(mode="json")
    payload["source_outcomes"][0].update(status="failed", sources=[], diagnostic_code="timeout")
    with pytest.raises(ValidationError, match="exact continue decision"):
        EvidenceManifest.model_validate(payload)


def test_last_summary_requires_exact_current_body_revision(unit):
    body = unit.model_copy(update={"status": U.CONFIRMED, "confirmed_revision_id": uuid4()})
    country = body.model_copy(
        update={
            "unit_id": uuid4(),
            "kind": "country_context",
            "dimension_id": None,
            "drafting_position": 1,
            "document_position": 1,
            "confirmed_revision_id": uuid4(),
        }
    )
    summary = body.model_copy(
        update={
            "unit_id": uuid4(),
            "kind": "executive_summary",
            "dimension_id": None,
            "drafting_position": 2,
            "document_position": 0,
            "confirmed_revision_id": uuid4(),
            "dependencies": (),
        }
    )
    with pytest.raises(ValueError, match="exact current confirmed body"):
        validate_completion([body, country, summary])
    deps = tuple(
        RevisionRef(unit_id=u.unit_id, revision_id=u.confirmed_revision_id, content_sha256="a" * 64)
        for u in (body, country)
    )
    validate_completion([body, country, summary.model_copy(update={"dependencies": deps})])
