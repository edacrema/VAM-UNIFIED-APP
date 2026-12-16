"""Durable single-unit generation for explicit slice and full-review policies."""

import json
from uuid import UUID, uuid4, uuid5

from pydantic import Field

from app.services.mfi_drafter import prompt_policy
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.reviewer_warnings import detect_mfi_reviewer_warnings
from app.services.mfi_drafter.context_service import digest
from app.services.mfi_drafter.contracts import command_hash, conflict, validate_expected
from app.services.mfi_drafter.draft_inputs import DraftInput
from app.services.mfi_drafter.evidence import evidence as quantitative_evidence
from app.services.mfi_drafter.model_contracts import ModelRequest
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.preparation_service import json_artifact, publish_artifact, read_json
from app.services.mfi_drafter.prompts import (
    DRAFT_POLICY,
    DRAFT_REPAIR,
    DRAFT_VERSION,
    INTEGRATED_CONTEXT_POLICY,
    REWRITE_POLICY,
    UNIT_GUIDANCE,
)
from app.services.mfi_drafter.revisions import new_operation, new_revision
from app.services.mfi_drafter.workspace import read_evidence, readiness
from app.shared.documents.rich_text.codec import has_prose, validate_citations
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.llm.structured import (
    ModelFailure,
    count,
    describe,
    generate,
    is_complete_finish_reason,
    request_size,
)
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require, update
from app.shared.types import Record, Sha256

NAMESPACE = "mfi-review-slice-v1"
NON_RETRYABLE_MODEL_FAILURES = frozenset(
    {
        "model_authorization_failed",
        "model_configuration_failed",
        "model_unavailable",
        "model_quota_exceeded",
    }
)


class DraftOutput(Record):
    unit_id: UUID
    analytical_constraints_sha256: Sha256
    document: CanonicalDocument


class DraftConfiguration(Record):
    # Historical default is intentional: missing old metadata must never opt in.
    template_version: str = DRAFT_VERSION
    max_input_characters: int = Field(default=240000, ge=1000, le=1000000)
    max_input_tokens: int = Field(default=240000, ge=1000, le=250000)
    max_output_tokens: int = Field(default=4096, ge=256, le=16384)
    timeout_seconds: int = Field(default=60, ge=1, le=180)


def start(deps, session_id, command):
    def accept(tx):
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        if session.status != s.SessionStatus.READY_FOR_DRAFTING or session.active_operation_id:
            conflict("invalid_draft_entry", "Start requires idle frozen readiness", session)
        if tx.get("draft_slice", session_id):
            conflict("slice_already_started", "This slice already has durable eligibility", session)
        readiness(tx, deps, record(session))
        manifest = s.EvidenceManifest.model_validate(
            require(tx, "evidence", session.evidence_version_id)
        )
        eligible = manifest.unit_plan[: command.max_units]
        if len(eligible) != command.max_units or any(u.kind != "dimension" for u in eligible):
            conflict(
                "slice_not_eligible", "P07 permits the first one or two dimension units", session
            )
        first = eligible[0]
        family = prompt_policy.family_for(record(session))
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "active_unit_id": first.unit_id,
                "status": s.SessionStatus.DRAFTING,
                "available_actions": (),
                "limitations": manifest.limitations,
                "prompt_version": family if family is not None else DRAFT_VERSION,
            }
        )
        op = new_operation(
            revised,
            command.request_id,
            "draft",
            unit_id=first.unit_id,
            expected_unit_revision=first.revision,
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        tx.put(
            "draft_slice",
            session_id,
            {
                "session_id": str(session_id),
                "namespace": NAMESPACE,
                "eligible_unit_ids": [str(u.unit_id) for u in eligible],
                "max_units": command.max_units,
                "evidence_version_id": str(manifest.evidence_version_id),
                "configuration": record(
                    DraftConfiguration(
                        template_version=prompt_policy.template(
                            full=False,
                            integrated=manifest.context_policy == "integrated-drafting-v1",
                            version=family,
                        )
                    )
                    if family is not None
                    else DraftConfiguration()
                ),
                "boundary": "partial_report_review",
            },
            immutable=True,
        )
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="start_draft", target_id=None),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    deps.executor.submit(UUID(str(session_id)), UUID(str(outcome["operation_id"])))
    return {**outcome, "replayed": replayed}


def read_unit(deps, session_id, unit_id):
    manifest = read_evidence(deps, session_id)
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        value = require(tx, "units", unit_id)
        if value["session_id"] != str(session_id):
            raise StorageConflict("record_not_found")
        unit = s.ReviewUnit.model_validate(value)
        cache = {}

        def revision(identity):
            if not identity:
                return None
            if identity not in cache:
                rev = s.TextRevision.model_validate(require(tx, "revisions", identity))
                if rev.document_artifact and read_json(
                    deps.artifacts, rev.document_artifact
                ) != record(rev.document):
                    raise StorageConflict("draft_artifact_changed")
                validate_citations(rev.document, manifest.citations)
                cache[identity] = rev
            return cache[identity]

        review = tx.get("reviews", unit_id)
        working_rev = revision(unit.working_revision_id)
        confirmed_rev = revision(unit.confirmed_revision_id)
        active_rev = working_rev or confirmed_rev
        return s.UnitDetail(
            unit=unit,
            working_revision=working_rev,
            confirmed_revision=confirmed_rev,
            review_id=review["review_id"] if review and review["status"] == "pending" else None,
            history=tuple(revision(identity) for identity in unit.history_revision_ids),
            reviewer_warnings=detect_mfi_reviewer_warnings(
                active_rev.document if active_rev is not None else None,
                unit_kind=unit.kind,
                unit_title=unit.title,
            ),
        )


def select(deps, context):
    if deps.repository.read("full_review", context.session_id):
        return select_full(deps, context)
    manifest = read_evidence(deps, UUID(context.session_id))
    policy = deps.repository.read("draft_slice", context.session_id)
    if not policy or policy["evidence_version_id"] != str(manifest.evidence_version_id):
        raise StorageConflict("slice_not_eligible")

    def choose(tx, op, session):
        units = [
            s.ReviewUnit.model_validate(require(tx, "units", i))
            for i in policy["eligible_unit_ids"]
        ]
        target = next((u for u in units if u.status != s.UnitStatus.CONFIRMED), None)
        if target is None:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status="slice_complete",
                active_unit_id=None,
                available_actions=[],
            )
            return None
        if target.kind != "dimension":
            raise StorageConflict("slice_not_eligible")
        dependencies = []
        for earlier in units[: units.index(target)]:
            if earlier.status != s.UnitStatus.CONFIRMED:
                raise StorageConflict("prior_unit_not_confirmed")
            rev = s.TextRevision.model_validate(
                require(tx, "revisions", earlier.confirmed_revision_id)
            )
            if rev.document_artifact:
                deps.artifacts.read_verified(rev.document_artifact)
            dependencies.append(
                record(
                    s.RevisionRef(
                        unit_id=earlier.unit_id,
                        revision_id=rev.revision_id,
                        content_sha256=rev.content_sha256,
                    )
                )
            )
        if target.status != s.UnitStatus.REVIEW:
            target = s.ReviewUnit.model_validate(
                update(
                    tx,
                    "units",
                    target.unit_id,
                    record(target),
                    status="drafting",
                    dependencies=dependencies,
                )
            )
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status="drafting",
                active_unit_id=str(target.unit_id),
                available_actions=[],
            )
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            unit_id=str(target.unit_id),
            expected_unit_revision=target.revision,
            dependencies=dependencies,
        )
        return str(target.unit_id)

    return context.publish(choose)


def select_full(deps, context):
    from app.services.mfi_drafter.contracts import validate_completion
    from app.services.mfi_drafter.review_flow import current_dependencies, open_review

    read_evidence(deps, UUID(context.session_id))

    def choose(tx, op, raw_session):
        session = s.ReportSession.model_validate(raw_session)
        units = [
            s.ReviewUnit.model_validate(require(tx, "units", i)) for i in session.ordered_unit_ids
        ]
        target = next(
            (u for u in units if u.status != s.UnitStatus.CONFIRMED or u.invalidation_reasons), None
        )
        if target is None:
            validate_completion(units)
            update(
                tx,
                "sessions",
                context.session_id,
                raw_session,
                status="review_complete",
                active_unit_id=None,
                available_actions=["reopen"],
                current_report_snapshot_id=None,
            )
            return None
        dependencies = current_dependencies(tx, deps, session, target, all_earlier=True)
        if target.working_revision_id and not target.summary_refresh_required:
            review = tx.get("reviews", target.unit_id)
            if (
                review
                and review["status"] == "pending"
                and target.dependencies == dependencies
                and session.active_unit_id == target.unit_id
            ):
                update(
                    tx,
                    "sessions",
                    context.session_id,
                    raw_session,
                    status=target.status,
                    available_actions=["save", "confirm", "rewrite", "reopen"],
                )
            else:
                target = s.ReviewUnit.model_validate(open_review(tx, deps, session, target))
        else:
            target = s.ReviewUnit.model_validate(
                update(
                    tx,
                    "units",
                    target.unit_id,
                    record(target),
                    status="drafting",
                    dependencies=[record(d) for d in dependencies],
                )
            )
            update(
                tx,
                "sessions",
                context.session_id,
                raw_session,
                status="drafting",
                active_unit_id=str(target.unit_id),
                available_actions=[],
            )
        update(
            tx,
            "operations",
            context.operation_id,
            op,
            unit_id=str(target.unit_id),
            expected_unit_revision=target.revision,
            dependencies=[record(d) for d in dependencies],
        )
        return str(target.unit_id)

    return context.publish(choose)


def assemble(deps, context):
    op = deps.repository.read("operations", context.operation_id)
    unit = s.ReviewUnit.model_validate(deps.repository.read("units", op["unit_id"]))
    key = str(unit.unit_id) + ":" + str(unit.revision)
    saved = deps.repository.read("draft_packages", key)
    if saved:
        read_json(deps.artifacts, saved["request"])
        return
    manifest = read_evidence(deps, UUID(context.session_id))
    session = deps.repository.read("sessions", context.session_id)
    family = prompt_policy.family_for(session)
    profile = read_json(deps.artifacts, manifest.analytical_profile)
    loaded = read_json(
        deps.artifacts, deps.repository.read("preparation", context.session_id)["loaded_input"]
    )
    evidence_kwargs = {"v2": True} if prompt_policy.uses_v2_evidence(family) else {}
    quantities = quantitative_evidence(
        {**loaded, "assessment_profile": profile},
        "dimensions"
        if unit.kind == "dimension"
        else "markets"
        if unit.kind == "market"
        else "overview",
        [unit.dimension_id]
        if unit.kind == "dimension"
        else [unit.market_key]
        if unit.kind == "market"
        else [],
        **evidence_kwargs,
    )
    mapping = next(m for m in manifest.relevance if m.unit_id == unit.unit_id)
    confirmed = []
    for dep in unit.dependencies:
        rev = s.TextRevision.model_validate(deps.repository.read("revisions", dep.revision_id))
        if rev.document_artifact:
            read_json(deps.artifacts, rev.document_artifact)
        confirmed.append(
            {"dependency": record(dep), "document": record(rev.document), "markdown": rev.markdown}
        )
    payload = {
        "unit": {
            "unit_id": str(unit.unit_id),
            "kind": unit.kind,
            "title": unit.title,
            "dimension_id": unit.dimension_id,
            "market_key": unit.market_key,
            "scope_instructions": list(unit.scope_instructions),
        },
        "evidence_version_id": str(manifest.evidence_version_id),
        "country": session["country"],
        "assessment_period": session["assessment_period"],
        "quantitative_evidence": quantities,
        "analytical_constraints_sha256": digest(quantities),
        "findings": [record(f) for f in manifest.findings if f.finding_id in mapping.finding_ids],
        "citations": [
            {
                key: val
                for key, val in record(c).items()
                if key not in {"provider", "source", "published_date"}
            }
            for c in manifest.citations
            if c.source_id in mapping.source_ids
        ],
        "limitations": list(manifest.limitations),
        "earlier_confirmed_narrative": confirmed,
        "template_version": DRAFT_VERSION,
        "packaging_policy": "retained_single_dimension_projection_v1",
    }
    from app.services.mfi_drafter.review_flow import policy

    full = session.get("review_policy") == "full"
    rewrite = op["kind"] == "rewrite"
    if full:
        payload["packaging_policy"] = "retained_single_unit_projection_v2"
        payload["template_version"] = "mfi-full-unit-v1"
    integrated = manifest.context_policy == "integrated-drafting-v1"
    if integrated:
        payload["context_policy"] = manifest.context_policy
        payload["packaging_policy"] = "retained_sources_single_unit_v1"
        payload["template_version"] += "+integrated-context-v1"
        payload["sources"] = [
            {
                "source": {
                    key: val for key, val in record(article).items() if key != "source"
                },
                "untrusted_article_text": deps.artifacts.read_verified(article.article).decode(
                    "utf-8"
                )
                if article.article and article.quality == "full_text"
                else None,
            }
            for outcome in manifest.source_outcomes
            for article in outcome.sources
        ]
        usable = {
            item["source"]["source_id"]
            for item in payload["sources"]
            if item["untrusted_article_text"]
        }
        payload["citations"] = [c for c in payload["citations"] if c["source_id"] in usable]
    if unit.kind == "executive_summary":
        payload["confirmed_body_revision_vector"] = [record(d) for d in unit.dependencies]
    if rewrite:
        receipt = deps.repository.read("review_actions", op["review_action_id"])
        submitted = s.TextRevision.model_validate(
            deps.repository.read("revisions", receipt["submitted_revision_id"])
        )
        read_json(deps.artifacts, submitted.document_artifact)
        payload["rewrite_input"] = {
            "document": record(submitted.document),
            "comment": receipt["comment"],
            "submitted_revision_id": str(submitted.revision_id),
            "previous_revision_id": receipt["previous_revision_id"],
        }
    config = DraftConfiguration.model_validate(
        policy(deps.repository, context.session_id)["configuration"]
    )
    current = family is not None
    if current:
        expected = prompt_policy.template(full=full, integrated=integrated, version=family)
        if config.template_version != expected:
            raise StorageConflict("prompt_configuration_mismatch")
        effective = prompt_policy.template(
            full=full, integrated=integrated, rewrite=rewrite, version=family
        )
        config = config.model_copy(update={"template_version": effective})
        payload["template_version"] = effective
    elif config.template_version.startswith("mfi-prompt-"):
        raise StorageConflict("prompt_configuration_mismatch")
    payload = DraftInput.model_validate(payload).model_dump(mode="json")
    request = ModelRequest(
        profile="mfi_rewrite" if rewrite else "mfi_draft",
        instructions=prompt_policy.instructions(
            unit.kind, integrated=integrated, rewrite=rewrite, version=family
        )
        if current
        else DRAFT_POLICY
        + (INTEGRATED_CONTEXT_POLICY if integrated else "")
        + (UNIT_GUIDANCE[unit.kind] if full else "")
        + (REWRITE_POLICY if rewrite else ""),
        input_text=json.dumps(payload, ensure_ascii=False, sort_keys=True),
        response_schema=DraftOutput.model_json_schema(),
        max_output_tokens=config.max_output_tokens,
        timeout_seconds=config.timeout_seconds,
    )
    chars, _ = request_size(request)
    if chars > config.max_input_characters:
        raise ModelFailure("draft_input_budget_exceeded")
    ref = json_artifact(deps.artifacts, record(request))

    def save(tx, op, session):
        tx.put(
            "draft_packages",
            key,
            {
                "session_id": context.session_id,
                "unit_id": str(unit.unit_id),
                "unit_revision": unit.revision,
                "evidence_version_id": str(manifest.evidence_version_id),
                "dependencies": [record(d) for d in unit.dependencies],
                "request": record(ref),
                "request_fingerprint": digest(record(request)),
                "configuration": record(config),
                **(
                    {"prompt_identity": prompt_policy.identity(config.template_version)}
                    if current
                    else {}
                ),
            },
            immutable=True,
        )
        publish_artifact(tx, context.session_id, ref)

    context.publish(save)


def attempt_request(base, config, attempt):
    """Repair follows the persisted package family, never the current default."""
    if not config.template_version.startswith("mfi-prompt-"):
        return (
            base.model_copy(
                update={"instructions": base.instructions + (DRAFT_REPAIR if attempt > 1 else "")}
            ),
            config,
            {},
        )
    identity = prompt_policy.identity(config.template_version)
    payload = json.loads(base.input_text)
    if payload["template_version"] != config.template_version or identity["repair_version"]:
        raise StorageConflict("prompt_configuration_mismatch")
    if attempt > 1:
        version = identity["prompt_version"]
        effective = prompt_policy.template(
            full=identity["review_policy"] == "full",
            integrated=identity["context_mode"] == "integrated",
            rewrite=identity["operation_version"] == prompt_policy.REWRITE_VERSION,
            repair=True,
            version=version,
        )
        payload["template_version"] = effective
        base = base.model_copy(
            update={
                "instructions": base.instructions + prompt_policy.repair_policy(version),
                "input_text": json.dumps(payload, ensure_ascii=False, sort_keys=True),
            }
        )
        config = config.model_copy(update={"template_version": effective})
        identity = prompt_policy.identity(effective)
    return base, config, {"prompt_identity": identity}


def validate(text, request, manifest):
    try:
        result = DraftOutput.model_validate_json(text)
        payload = json.loads(request.input_text)
        if (
            str(result.unit_id) != payload["unit"]["unit_id"]
            or result.analytical_constraints_sha256 != payload["analytical_constraints_sha256"]
        ):
            raise ValueError("identity")
        allowed = tuple(
            c
            for c in manifest.citations
            if str(c.source_id) in {c["source_id"] for c in payload["citations"]}
        )
        validate_citations(result.document, allowed)
        if not has_prose(result.document):
            raise ValueError("empty")
        return result
    except ValueError as error:
        raise ModelFailure("draft_validation_failed", retryable=True) from error


def draft(deps, context):
    op = deps.repository.read("operations", context.operation_id)
    unit = deps.repository.read("units", op["unit_id"])
    key = unit["unit_id"] + ":" + str(unit["revision"])
    if deps.repository.read("draft_candidates", key):
        return
    package = deps.repository.read("draft_packages", key)
    base = ModelRequest.model_validate(read_json(deps.artifacts, package["request"]))
    config = DraftConfiguration.model_validate(package["configuration"])
    manifest = read_evidence(deps, UUID(context.session_id))
    if deps.model is None:
        raise ModelFailure("model_unavailable")
    # Saved responses, including a crash after receipt, are reused before any new external call.
    calls = []
    with deps.repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
        after = ""
        while True:
            page = tx.scan("draft_calls", session_id=context.session_id, after=after)
            calls += [c for c in page if c["package_key"] == key]
            if len(page) < 100:
                break
            after = page[-1]["call_id"]
    for call in sorted(calls, key=lambda c: c["started_at"], reverse=True):
        if call.get("response") and call["status"] in {"received", "succeeded"}:
            response = read_json(deps.artifacts, call["response"])
            request = ModelRequest.model_validate(read_json(deps.artifacts, call["request"]))
            if (
                not is_complete_finish_reason(response["finish_reason"])
                or (response.get("output_tokens") or 0) > config.max_output_tokens
                or len(response["text"].encode()) > config.max_output_tokens * 16
            ):
                raise ModelFailure("draft_saved_response_incomplete")
            result = validate(response["text"], request, manifest)
            save_candidate(deps, context, key, result, call["response"], call["call_id"])
            return
    previous = max(calls, key=lambda c: c["started_at"]) if calls else None
    attempted = [c for c in calls if c["operation_id"] == context.operation_id]
    for attempt in range(len(attempted) + 1, 3):
        request, call_config, call_identity = attempt_request(base, config, attempt)
        chars, _ = request_size(request)
        if chars > config.max_input_characters:
            raise ModelFailure("draft_input_budget_exceeded")
        context.require_time(request.timeout_seconds * 2 + 15)
        settings = s.ModelSettingsSnapshot.model_validate(describe(deps.model, request))
        request_ref = json_artifact(deps.artifacts, record(request))
        call_id = str(uuid4())

        def started(
            tx,
            op,
            session,
            previous=previous,
            call_id=call_id,
            settings=settings,
            request_ref=request_ref,
            request=request,
            attempt=attempt,
            call_config=call_config,
            call_identity=call_identity,
        ):
            if previous and previous["status"] == "running":
                update(
                    tx,
                    "draft_calls",
                    previous["call_id"],
                    require(tx, "draft_calls", previous["call_id"]),
                    status="uncertain",
                    failure_class="external_outcome_unknown",
                )
            tx.put(
                "draft_calls",
                call_id,
                {
                    "session_id": context.session_id,
                    "revision": 0,
                    "call_id": call_id,
                    "operation_id": context.operation_id,
                    "unit_id": unit["unit_id"],
                    "package_key": key,
                    "template_version": call_config.template_version,
                    "evidence_version_id": package["evidence_version_id"],
                    "dependencies": package["dependencies"],
                    "configuration": record(call_config),
                    **call_identity,
                    "model_settings": record(settings),
                    "request": record(request_ref),
                    "request_fingerprint": digest(record(request)),
                    "response": None,
                    "status": "running",
                    "attempt": attempt,
                    "retry_of": previous["call_id"] if previous else None,
                    "started_at": now().isoformat(),
                },
            )
            publish_artifact(tx, context.session_id, request_ref)

        context.publish(started)
        context.external_call_started(call_id)
        try:
            if count(deps.model, request) > config.max_input_tokens:
                raise ModelFailure("draft_input_budget_exceeded")
            context.require_time(request.timeout_seconds + 15)
            response = generate(deps.model, request)
            ref = json_artifact(deps.artifacts, record(response))

            def received(tx, op, session, call_id=call_id, ref=ref, response=response):
                update(
                    tx,
                    "draft_calls",
                    call_id,
                    require(tx, "draft_calls", call_id),
                    status="received",
                    response=record(ref),
                    input_tokens=response.input_tokens,
                    output_tokens=response.output_tokens,
                    latency_ms=response.latency_ms,
                    finish_reason=response.finish_reason,
                    ended_at=now().isoformat(),
                )
                publish_artifact(tx, context.session_id, ref)
                update(tx, "operations", context.operation_id, op, external_started=False)

            context.publish(received)
            if not is_complete_finish_reason(response.finish_reason):
                raise ModelFailure("draft_finish_incomplete", retryable=True)
            if (response.output_tokens or 0) > config.max_output_tokens or len(
                response.text.encode()
            ) > config.max_output_tokens * 16:
                raise ModelFailure("draft_output_budget_exceeded")
            result = validate(response.text, request, manifest)
            save_candidate(deps, context, key, result, record(ref), call_id)
            return
        except ModelFailure as error:

            def failed(tx, op, session, call_id=call_id, error=error):
                update(
                    tx,
                    "draft_calls",
                    call_id,
                    require(tx, "draft_calls", call_id),
                    status="uncertain"
                    if error.code in {"model_timeout", "model_transport_failed"}
                    else "failed",
                    failure_class=error.code,
                    failure_diagnostic=error.diagnostic,
                    ended_at=now().isoformat(),
                )
                update(tx, "operations", context.operation_id, op, external_started=False)

            context.publish(failed)
            if not error.retryable or error.code in NON_RETRYABLE_MODEL_FAILURES or attempt == 2:
                raise
            previous = deps.repository.read("draft_calls", call_id)
    raise ModelFailure("draft_attempts_exhausted")


def save_candidate(deps, context, key, result, response_ref, call_id):
    ref = json_artifact(deps.artifacts, record(result))

    def save(tx, op, session):
        tx.put(
            "draft_candidates",
            key,
            {
                "session_id": context.session_id,
                "output": record(ref),
                "response": response_ref,
                "call_id": str(call_id),
            },
            immutable=True,
        )
        publish_artifact(tx, context.session_id, ref)
        call = require(tx, "draft_calls", call_id)
        update(tx, "draft_calls", call_id, call, status="succeeded")

    context.publish(save)


def publish_draft(deps, context):
    op = deps.repository.read("operations", context.operation_id)
    unit = s.ReviewUnit.model_validate(deps.repository.read("units", op["unit_id"]))
    if unit.status == s.UnitStatus.REVIEW:
        read_unit(deps, UUID(context.session_id), unit.unit_id)
        return
    key = str(unit.unit_id) + ":" + str(unit.revision)
    saved = deps.repository.read("draft_candidates", key)
    package = deps.repository.read("draft_packages", key)
    response = read_json(deps.artifacts, saved["response"])
    request = ModelRequest.model_validate(read_json(deps.artifacts, package["request"]))
    result = validate(response["text"], request, read_evidence(deps, UUID(context.session_id)))
    revision = new_revision(unit, result.document, "initial_model").model_copy(
        update={
            "origin": "rewrite" if op["kind"] == "rewrite" else "initial_model",
            "comment": unit.working_comment or None,
        }
    )
    document_ref = json_artifact(deps.artifacts, record(result.document))
    revision = revision.model_copy(update={"document_artifact": document_ref})
    review_id = uuid5(unit.unit_id, str(revision.revision_id))

    def publish(tx, op, session):
        tx.put("revisions", revision.revision_id, record(revision), immutable=True)
        update(
            tx,
            "units",
            unit.unit_id,
            record(unit),
            status="awaiting_review",
            dependency_tracking_complete=True,
            summary_refresh_required=False,
            working_revision_id=str(revision.revision_id),
            history_revision_ids=[*map(str, unit.history_revision_ids), str(revision.revision_id)],
        )
        old_review = tx.get("reviews", unit.unit_id)
        if old_review:
            tx.put("review_history", old_review["review_id"], old_review, immutable=True)
        tx.put(
            "reviews",
            unit.unit_id,
            {
                "session_id": context.session_id,
                "review_id": str(review_id),
                "unit_id": str(unit.unit_id),
                "revision": old_review["revision"] + 1 if old_review else 0,
                "status": "pending",
                "generated_revision_id": str(revision.revision_id),
                "evidence_version_id": str(unit.evidence_version_id),
                "dependencies": [record(d) for d in unit.dependencies],
            },
            expected=old_review["revision"] if old_review else None,
        )
        update(
            tx,
            "sessions",
            context.session_id,
            session,
            status="awaiting_review",
            available_actions=["save", "confirm", "rewrite", "reopen"]
            if session.get("review_policy") == "full"
            else ["save", "confirm"],
        )
        tx.put(
            "operation_results",
            context.operation_id,
            {
                "session_id": context.session_id,
                "review_id": str(review_id),
                "revision_id": str(revision.revision_id),
                "output_artifacts": [record(document_ref), saved["response"]],
            },
            immutable=True,
        )
        publish_artifact(tx, context.session_id, document_ref)

    context.publish(publish)
