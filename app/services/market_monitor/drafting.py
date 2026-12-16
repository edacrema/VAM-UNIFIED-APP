"""Single-unit prompt assembly, crash-safe 2-attempt structured LLM generation, and fail-closed validation."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any, Literal
from uuid import UUID, uuid4, uuid5

from pydantic import Field

from app.services.market_monitor import prompt_policy
from app.services.market_monitor import schemas as s
from app.services.market_monitor.analytical_schemas import (
    MarketBulletinAnalysisProfile,
)
from app.services.market_monitor.contracts import (
    command_hash,
    conflict,
    transition_session,
    validate_completion,
    validate_expected,
    validate_unit_plan,
)
from app.services.market_monitor.draft_inputs import DraftInput
from app.services.market_monitor.evidence import (
    project_unit_evidence,
    unit_constraints_digest,
)
from app.services.market_monitor.identity import canonical_sha256
from app.services.market_monitor.model_contracts import ModelRequest
from app.services.market_monitor.preparation import json_artifact, read_json
from app.services.market_monitor.preparation_service import new_operation
from app.services.market_monitor.review_flow import (
    current_dependencies,
    open_review,
    policy,
    verified_revision,
)
from app.services.market_monitor.reviewer_warnings import (
    detect_market_bulletin_reviewer_warnings,
)
from app.services.market_monitor.revisions import (
    new_revision,
    record_revision_artifact,
    usable_citations_for_unit,
)
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.storage_policy import FULL_REVIEW_NAMESPACE
from app.services.market_monitor.workspace import read_evidence, readiness
from app.services.market_monitor.i18n import (
    format_month_label,
    normalize_generated_text,
)
from app.shared.documents.rich_text.codec import (
    has_prose,
    normalize,
    report_blocks,
    validate_citations,
)
from app.shared.documents.rich_text.schema import (
    Block,
    CanonicalDocument,
    Inline,
    ListBlock,
    ListItem,
    Text,
)
from app.shared.documents.rich_text.warnings import (
    find_empty_parent_list_items,
    find_insert_graph_tokens,
    find_raw_citation_markers,
)
from app.shared.infrastructure.operation_runtime import OperationContext, now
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

NON_RETRYABLE_MODEL_FAILURES: frozenset[str] = frozenset(
    {
        "model_authorization_failed",
        "model_configuration_failed",
        "model_unavailable",
        "model_quota_exceeded",
    }
)

_INSERT_GRAPH_RE = re.compile(r"\[\s*INSERT\s+GRAPH\b", re.IGNORECASE)
_RAW_CITATION_MARKER_RE = re.compile(r"\[S[1-9][0-9]*\]|\[\s*@source:", re.IGNORECASE)


class DraftOutput(Record):
    unit_id: UUID
    analytical_constraints_sha256: Sha256
    document: CanonicalDocument


class DraftConfiguration(Record):
    template_version: str
    max_input_characters: int = Field(default=600_000, ge=1_000, le=1_000_000)
    max_input_tokens: int = Field(default=240_000, ge=1_000, le=250_000)
    max_output_tokens: int = Field(default=4096, ge=256, le=16_384)
    timeout_seconds: int = Field(default=90, ge=1, le=180)


def normalize_generated_document(
    document: CanonicalDocument,
    language: s.ReportLanguage,
    *,
    reference_titles: Sequence[str] = (),
    protected_phrases: Sequence[str] = (),
) -> CanonicalDocument:
    """Apply `i18n.normalize_generated_text` ONLY to non-link `Text` leaves of LLM-generated documents."""
    if language == "en":
        return normalize(document)

    titles = tuple(t for t in reference_titles if str(t or "").strip())
    phrases = tuple(p for p in protected_phrases if str(p or "").strip())

    def transform_inline(parts: Sequence[Inline]) -> tuple[Inline, ...]:
        out: list[Inline] = []
        for part in parts:
            if isinstance(part, Text) and part.href is None:
                normalized_text, _ = normalize_generated_text(
                    part.text,
                    language,
                    reference_titles=titles,
                    protected_phrases=phrases,
                )
                out.append(
                    part.model_copy(
                        update={"text": normalized_text if normalized_text else part.text}
                    )
                )
            else:
                out.append(part)
        return tuple(out)

    def transform_list(block: ListBlock) -> ListBlock:
        return block.model_copy(
            update={
                "items": tuple(
                    ListItem(
                        content=transform_inline(item.content),
                        children=tuple(transform_list(child) for child in item.children),
                    )
                    for item in block.items
                )
            }
        )

    def transform_block(block: Block) -> Block:
        if isinstance(block, ListBlock):
            return transform_list(block)
        return block.model_copy(update={"content": transform_inline(block.content)})

    return normalize(
        CanonicalDocument(blocks=tuple(transform_block(b) for b in document.blocks))
    )


def start_drafting(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    command: s.StartDraftCommand,
) -> s.AcceptedOperation:
    """Enter `mb-full-review-v1` across all planned sections and dispatch the first `draft` operation."""

    def accept(tx: Any) -> dict[str, Any]:
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        validate_expected(command, session)
        if (
            session.status != s.SessionStatus.READY_FOR_DRAFTING
            or session.active_operation_id is not None
            or tx.get("full_review", session_id) is not None
        ):
            conflict(
                "invalid_draft_entry",
                "Starting drafting requires an idle session in ready_for_drafting.",
                session,
            )

        readiness(tx, deps, record(session))
        assert session.evidence_version_id is not None
        manifest = s.EvidenceManifest.model_validate(
            require(tx, "evidence", session.evidence_version_id)
        )
        validate_unit_plan(manifest.unit_plan)
        units = [
            s.ReviewUnit.model_validate(require(tx, "units", u.unit_id))
            for u in manifest.unit_plan
        ]
        first = units[0]
        integrated = manifest.context_policy == "integrated-drafting-v1"
        family = prompt_policy.normalize_prompt_family(session.prompt_version)
        tmpl = prompt_policy.template(
            language=session.language,
            integrated=integrated,
            family=family,
        )
        cfg = DraftConfiguration(template_version=tmpl)

        tx.put(
            "full_review",
            session_id,
            {
                "session_id": str(session_id),
                "namespace": FULL_REVIEW_NAMESPACE,
                "eligible_unit_ids": [str(u.unit_id) for u in units],
                "evidence_version_id": str(manifest.evidence_version_id),
                "configuration": record(cfg),
                "boundary": "full_review",
                "request_id": str(command.request_id),
            },
            immutable=True,
        )

        next_status = transition_session(session.status, "start_drafting")
        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "active_unit_id": first.unit_id,
                "status": next_status,
                "available_actions": (),
                "limitations": manifest.limitations,
                "prompt_version": family,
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
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session.session_id,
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
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def read_unit(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    unit_id: UUID,
) -> s.UnitDetail:
    """Read and hash-verify a `ReviewUnit`, its working/confirmed revisions, and history."""
    manifest = read_evidence(deps, session_id)
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(session_id=str(session_id), include_new=False)
    ) as tx:
        value = require(tx, "units", unit_id)
        if value.get("session_id") != str(session_id):
            raise StorageConflict("record_not_found")
        unit = s.ReviewUnit.model_validate(value)
        cache: dict[UUID, s.TextRevision] = {}

        def load_revision(identity: UUID | None) -> s.TextRevision | None:
            if identity is None:
                return None
            if identity not in cache:
                rev = s.TextRevision.model_validate(require(tx, "revisions", identity))
                if (
                    rev.document_artifact is not None
                    and read_json(deps.artifacts, rev.document_artifact)
                    != record(rev.document)
                ):
                    raise StorageConflict("draft_artifact_changed")
                validate_citations(rev.document, manifest.citations)
                cache[identity] = rev
            return cache[identity]

        review = tx.get("reviews", unit_id)
        working_rev = load_revision(unit.working_revision_id)
        confirmed_rev = load_revision(unit.confirmed_revision_id)
        active_rev = working_rev or confirmed_rev
        history_items = tuple(
            rev
            for identity in unit.history_revision_ids
            if (rev := load_revision(identity)) is not None
        )
        profile_payload = read_json(deps.artifacts, manifest.analytical_profile)
        return s.UnitDetail(
            unit=unit,
            working_revision=working_rev,
            confirmed_revision=confirmed_rev,
            review_id=(
                UUID(str(review["review_id"]))
                if review is not None and review.get("status") == "pending"
                else None
            ),
            history=history_items,
            reviewer_warnings=detect_market_bulletin_reviewer_warnings(
                active_rev.document if active_rev is not None else None,
                unit_kind=unit.kind,
                profile=profile_payload,
            ),
        )


def select(deps: MarketBulletinRuntime, context: OperationContext) -> str | None:
    """Select the next unconfirmed or invalidated unit in bottom-up order, or finalize `review_complete`."""
    manifest = read_evidence(deps, UUID(str(context.session_id)))
    full = policy(deps.repository, context.session_id)
    if not full or full.get("evidence_version_id") != str(manifest.evidence_version_id):
        raise StorageConflict("full_review_required")

    def choose(tx: Any, op: Any, raw_session: Any) -> str | None:
        session = s.ReportSession.model_validate(raw_session)
        units = [
            s.ReviewUnit.model_validate(require(tx, "units", uid))
            for uid in session.ordered_unit_ids
        ]
        target = next(
            (
                u
                for u in units
                if u.status != s.UnitStatus.CONFIRMED or bool(u.invalidation_reasons)
            ),
            None,
        )
        if target is None:
            validate_completion(units)
            update(
                tx,
                "sessions",
                context.session_id,
                raw_session,
                status=s.SessionStatus.QUEUE_COMPLETE.value,
                active_unit_id=None,
                available_actions=["reopen"],
                current_report_snapshot_id=None,
            )
            return None

        dependencies = current_dependencies(tx, deps, session, target)
        if target.working_revision_id is not None and not target.summary_refresh_required:
            review = tx.get("reviews", target.unit_id)
            if (
                review is not None
                and review.get("status") == "pending"
                and target.dependencies == dependencies
                and session.active_unit_id == target.unit_id
            ):
                update(
                    tx,
                    "sessions",
                    context.session_id,
                    raw_session,
                    status=target.status.value,
                    available_actions=["save", "confirm", "rewrite", "reopen"],
                )
            else:
                target = s.ReviewUnit.model_validate(
                    open_review(tx, deps, session, target)
                )
        else:
            target = s.ReviewUnit.model_validate(
                update(
                    tx,
                    "units",
                    target.unit_id,
                    record(target),
                    status=s.UnitStatus.DRAFTING.value,
                    dependencies=[record(d) for d in dependencies],
                )
            )
            update(
                tx,
                "sessions",
                context.session_id,
                raw_session,
                status=s.SessionStatus.DRAFTING.value,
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

    result = context.publish(choose)
    return str(result) if result is not None else None


def assemble(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    """Idempotently build and freeze the structured `ModelRequest` for `(unit_id, unit.revision)`."""
    op = deps.repository.read("operations", context.operation_id)
    if op is None or not op.get("unit_id"):
        raise StorageConflict("record_not_found")
    unit = s.ReviewUnit.model_validate(deps.repository.read("units", op["unit_id"]))
    key = f"{unit.unit_id}:{unit.revision}"
    saved = deps.repository.read("draft_packages", key)
    if saved is not None:
        read_json(deps.artifacts, saved["request"])
        return

    manifest = read_evidence(deps, UUID(str(context.session_id)))
    raw_session = deps.repository.read("sessions", context.session_id)
    if raw_session is None:
        raise StorageConflict("record_not_found")
    session = s.ReportSession.model_validate(raw_session)
    profile = MarketBulletinAnalysisProfile.model_validate(
        read_json(deps.artifacts, manifest.analytical_profile)
    )

    quantities = project_unit_evidence(profile, unit)
    constraints_sha = unit_constraints_digest(quantities)

    confirmed_inputs: list[dict[str, Any]] = []
    confirmed_revs: list[s.TextRevision] = []
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(
            session_id=str(context.session_id), include_new=False
        )
    ) as tx:
        for dep in unit.dependencies:
            upstream_unit = s.ReviewUnit.model_validate(require(tx, "units", dep.unit_id))
            rev = verified_revision(tx, deps, dep.revision_id)
            confirmed_revs.append(rev)
            confirmed_inputs.append(
                {
                    "unit_id": str(upstream_unit.unit_id),
                    "section_id": upstream_unit.section_id,
                    "kind": upstream_unit.kind,
                    "title": upstream_unit.title,
                    "dependency": record(dep),
                    "document": record(rev.document),
                    "markdown": rev.markdown,
                }
            )

    allowed_citations = usable_citations_for_unit(
        manifest,
        unit,
        upstream_revisions=confirmed_revs,
    )
    prompt_citations = [
        {
            "source_id": str(c.source_id),
            "label": c.label,
            "title": c.title,
            "url": c.url,
        }
        for c in allowed_citations
    ]

    full_policy = policy(deps.repository, context.session_id)
    if full_policy is None:
        raise StorageConflict("full_review_required")
    config = DraftConfiguration.model_validate(full_policy["configuration"])
    integrated = manifest.context_policy == "integrated-drafting-v1"
    rewrite = op["kind"] == "rewrite"

    family = prompt_policy.normalize_prompt_family(session.prompt_version)
    expected_base = prompt_policy.template(
        language=session.language,
        integrated=integrated,
        family=family,
    )
    if config.template_version != expected_base:
        raise StorageConflict("prompt_configuration_mismatch")

    effective_template = prompt_policy.template(
        language=session.language,
        integrated=integrated,
        rewrite=rewrite,
        family=family,
    )
    config = config.model_copy(update={"template_version": effective_template})

    payload_dict: dict[str, Any] = {
        "unit": {
            "unit_id": str(unit.unit_id),
            "section_id": unit.section_id,
            "kind": unit.kind,
            "title": unit.title,
            "module_id": unit.module_id,
            "scope_instructions": list(unit.scope_instructions),
        },
        "evidence_version_id": str(manifest.evidence_version_id),
        "country": session.country,
        "iso3": session.iso3,
        "time_period": session.time_period,
        "report_month_localized": format_month_label(
            session.time_period, session.language
        ),
        "language": session.language,
        "locale": session.locale,
        "currency_code": session.currency_code,
        "retrieval_period": record(session.retrieval_period),
        "quantitative_evidence": quantities,
        "analytical_constraints_sha256": constraints_sha,
        "citations": prompt_citations,
        "limitations": list(manifest.limitations),
        "earlier_confirmed_narrative": confirmed_inputs,
        "template_version": effective_template,
        "packaging_policy": (
            "confirmed_synthesis_only_v1"
            if unit.kind == "highlights"
            else "retained_sources_single_unit_v1"
        ),
        "context_policy": manifest.context_policy,
    }

    if unit.kind == "highlights":
        payload_dict["sources"] = []
        payload_dict["confirmed_body_revision_vector"] = [
            record(d) for d in unit.dependencies
        ]
    elif integrated:
        payload_dict["sources"] = [
            {
                "source": {
                    k: v for k, v in record(article).items() if k != "source"
                },
                "untrusted_article_text": (
                    deps.artifacts.read_verified(article.article).decode("utf-8")
                    if article.article is not None and article.quality == "full_text"
                    else None
                ),
            }
            for outcome in manifest.source_outcomes
            for article in outcome.sources
        ]

    if rewrite:
        receipt = deps.repository.read("review_actions", op["review_action_id"])
        if receipt is None:
            raise StorageConflict("record_not_found")
        submitted = s.TextRevision.model_validate(
            deps.repository.read("revisions", receipt["submitted_revision_id"])
        )
        if submitted.document_artifact is not None:
            read_json(deps.artifacts, submitted.document_artifact)
        payload_dict["rewrite_input"] = {
            "document": record(submitted.document),
            "comment": receipt["comment"],
            "submitted_revision_id": str(submitted.revision_id),
            "previous_revision_id": receipt["previous_revision_id"],
        }

    validated_payload = DraftInput.model_validate(payload_dict).model_dump(mode="json")
    request = ModelRequest(
        profile="mb_rewrite" if rewrite else "mb_draft",
        instructions=prompt_policy.instructions(
            unit.kind,
            language=session.language,
            integrated=integrated,
            rewrite=rewrite,
            family=family,
        ),
        input_text=json.dumps(validated_payload, ensure_ascii=False, sort_keys=True),
        response_schema=DraftOutput.model_json_schema(),
        max_output_tokens=config.max_output_tokens,
        timeout_seconds=config.timeout_seconds,
    )
    chars, _ = request_size(request)
    if chars > config.max_input_characters:
        raise ModelFailure("draft_input_budget_exceeded")
    ref = json_artifact(deps.artifacts, record(request))

    def save(tx: Any, current_op: Any, current_session: Any) -> None:
        tx.put(
            "draft_packages",
            key,
            {
                "session_id": str(context.session_id),
                "unit_id": str(unit.unit_id),
                "unit_revision": unit.revision,
                "evidence_version_id": str(manifest.evidence_version_id),
                "dependencies": [record(d) for d in unit.dependencies],
                "request": record(ref),
                "request_fingerprint": canonical_sha256(record(request)),
                "configuration": record(config),
                "prompt_identity": prompt_policy.identity(config.template_version),
            },
            immutable=True,
        )

    context.publish(save)


def attempt_request(
    base: ModelRequest,
    config: DraftConfiguration,
    attempt: int,
) -> tuple[ModelRequest, DraftConfiguration, dict[str, Any]]:
    """Derive attempt 1 or attempt 2 (`+structural-repair-v1`) request from persisted package."""
    parsed_identity = prompt_policy.identity(config.template_version)
    payload = json.loads(base.input_text)
    if (
        payload.get("template_version") != config.template_version
        or parsed_identity["repair_version"] is not None
    ):
        raise StorageConflict("prompt_configuration_mismatch")

    if attempt > 1:
        lang = str(parsed_identity["language"])
        fam = str(parsed_identity["prompt_family"])
        effective = prompt_policy.template(
            language=lang,  # type: ignore[arg-type]
            integrated=parsed_identity["context_mode"] == "integrated",
            rewrite=parsed_identity["operation_version"] == prompt_policy.REWRITE_VERSION,
            repair=True,
            family=fam,
        )
        payload["template_version"] = effective
        base = base.model_copy(
            update={
                "instructions": base.instructions
                + prompt_policy.repair_instructions(lang, family=fam),  # type: ignore[arg-type]
                "input_text": json.dumps(payload, ensure_ascii=False, sort_keys=True),
            }
        )
        config = config.model_copy(update={"template_version": effective})
        parsed_identity = prompt_policy.identity(effective)

    return base, config, {"prompt_identity": parsed_identity}


def validate(
    text: str,
    request: ModelRequest,
    manifest: s.EvidenceManifest,
) -> DraftOutput:
    """Fail-closed deterministic validation of structured `DraftOutput`."""
    try:
        result = DraftOutput.model_validate_json(text)
        payload = json.loads(request.input_text)
        if (
            str(result.unit_id) != payload["unit"]["unit_id"]
            or result.analytical_constraints_sha256
            != payload["analytical_constraints_sha256"]
        ):
            raise ValueError("DraftOutput identity or analytical_constraints_sha256 mismatch")

        if not has_prose(result.document):
            raise ValueError("DraftOutput document contains no prose")

        if find_insert_graph_tokens(result.document):
            raise ValueError("Forbidden [INSERT GRAPH] placeholder in prose")
        if find_raw_citation_markers(result.document):
            raise ValueError(
                "Forbidden raw textual citation marker in prose; use Citation AST atoms"
            )
        if find_empty_parent_list_items(result.document):
            raise ValueError(
                "Malformed list structure: empty parent ListItem wrapping nested children"
            )

        permitted_ids = {item["source_id"] for item in payload["citations"]}
        allowed = tuple(
            c for c in manifest.citations if str(c.source_id) in permitted_ids
        )
        validate_citations(result.document, allowed)
        return result
    except (ValueError, KeyError) as error:
        raise ModelFailure("draft_validation_failed", retryable=True) from error


def save_candidate(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    key: str,
    result: DraftOutput,
    response_ref: dict[str, Any],
    call_id: str,
) -> None:
    ref = json_artifact(deps.artifacts, record(result))

    def save(tx: Any, op: Any, session: Any) -> None:
        tx.put(
            "draft_candidates",
            key,
            {
                "session_id": str(context.session_id),
                "output": record(ref),
                "response": response_ref,
                "call_id": str(call_id),
            },
            immutable=True,
        )
        call = require(tx, "draft_calls", call_id)
        update(tx, "draft_calls", call_id, call, status="succeeded")

    context.publish(save)


def draft(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    """Execute crash-safe up-to-2-attempt structured LLM generation with persisted receipt reuse."""
    op = deps.repository.read("operations", context.operation_id)
    if op is None or not op.get("unit_id"):
        raise StorageConflict("record_not_found")
    unit = deps.repository.read("units", op["unit_id"])
    if unit is None:
        raise StorageConflict("record_not_found")
    key = f"{unit['unit_id']}:{unit['revision']}"
    if deps.repository.read("draft_candidates", key) is not None:
        return

    package = deps.repository.read("draft_packages", key)
    if package is None:
        raise StorageConflict("record_not_found")
    base = ModelRequest.model_validate(read_json(deps.artifacts, package["request"]))
    config = DraftConfiguration.model_validate(package["configuration"])
    manifest = read_evidence(deps, UUID(str(context.session_id)))
    if deps.model is None:
        raise ModelFailure("model_unavailable")

    calls: list[dict[str, Any]] = []
    with deps.repository.transaction(
        artifact_scope=ArtifactScope(include_new=False)
    ) as tx:
        after = ""
        while True:
            page = tx.scan("draft_calls", session_id=context.session_id, after=after)
            calls.extend(c for c in page if c["package_key"] == key)
            if len(page) < 100:
                break
            after = page[-1]["call_id"]

    for call in sorted(calls, key=lambda c: c["started_at"], reverse=True):
        if call.get("response") and call["status"] in {"received", "succeeded"}:
            response = read_json(deps.artifacts, call["response"])
            saved_req = ModelRequest.model_validate(
                read_json(deps.artifacts, call["request"])
            )
            if (
                not is_complete_finish_reason(response["finish_reason"])
                or (response.get("output_tokens") or 0) > config.max_output_tokens
                or len(response["text"].encode("utf-8")) > config.max_output_tokens * 16
            ):
                raise ModelFailure("draft_saved_response_incomplete")
            result = validate(response["text"], saved_req, manifest)
            save_candidate(
                deps, context, key, result, call["response"], call["call_id"]
            )
            return

    previous = max(calls, key=lambda c: c["started_at"]) if calls else None
    attempted = [
        c for c in calls if str(c["operation_id"]) == str(context.operation_id)
    ]
    for attempt in range(len(attempted) + 1, 3):
        request, call_config, call_identity = attempt_request(base, config, attempt)
        chars, _ = request_size(request)
        if chars > config.max_input_characters:
            raise ModelFailure("draft_input_budget_exceeded")
        context.require_time(request.timeout_seconds * 2 + 15)
        settings = s.ModelSettingsSnapshot.model_validate(
            describe(deps.model, request)
        )
        request_ref = json_artifact(deps.artifacts, record(request))
        call_id = str(uuid4())

        def started(
            tx: Any,
            current_op: Any,
            current_session: Any,
            previous: dict[str, Any] | None = previous,
            call_id: str = call_id,
            settings: s.ModelSettingsSnapshot = settings,
            request_ref: Any = request_ref,
            request: ModelRequest = request,
            attempt: int = attempt,
            call_config: DraftConfiguration = call_config,
            call_identity: dict[str, Any] = call_identity,
        ) -> None:
            if previous is not None and previous["status"] == "running":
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
                    "session_id": str(context.session_id),
                    "revision": 0,
                    "call_id": call_id,
                    "operation_id": str(context.operation_id),
                    "unit_id": str(unit["unit_id"]),
                    "package_key": key,
                    "template_version": call_config.template_version,
                    "evidence_version_id": package["evidence_version_id"],
                    "dependencies": package["dependencies"],
                    "configuration": record(call_config),
                    **call_identity,
                    "model_settings": record(settings),
                    "request": record(request_ref),
                    "request_fingerprint": canonical_sha256(record(request)),
                    "response": None,
                    "status": "running",
                    "attempt": attempt,
                    "retry_of": previous["call_id"] if previous else None,
                    "started_at": now().isoformat(),
                },
            )

        context.publish(started)
        context.external_call_started(call_id)
        try:
            if count(deps.model, request) > config.max_input_tokens:
                raise ModelFailure("draft_input_budget_exceeded")
            context.require_time(request.timeout_seconds + 15)
            response = generate(deps.model, request)
            ref = json_artifact(deps.artifacts, record(response))

            def received(
                tx: Any,
                current_op: Any,
                current_session: Any,
                call_id: str = call_id,
                ref: Any = ref,
                response: Any = response,
            ) -> None:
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
                update(
                    tx,
                    "operations",
                    context.operation_id,
                    current_op,
                    external_started=False,
                )

            context.publish(received)
            if not is_complete_finish_reason(response.finish_reason):
                raise ModelFailure("draft_finish_incomplete", retryable=True)
            if (
                (response.output_tokens or 0) > config.max_output_tokens
                or len(response.text.encode("utf-8")) > config.max_output_tokens * 16
            ):
                raise ModelFailure("draft_output_budget_exceeded")
            result = validate(response.text, request, manifest)
            save_candidate(deps, context, key, result, record(ref), call_id)
            return
        except ModelFailure as error:

            def failed(
                tx: Any,
                current_op: Any,
                current_session: Any,
                call_id: str = call_id,
                error: ModelFailure = error,
            ) -> None:
                update(
                    tx,
                    "draft_calls",
                    call_id,
                    require(tx, "draft_calls", call_id),
                    status=(
                        "uncertain"
                        if error.code in {"model_timeout", "model_transport_failed"}
                        else "failed"
                    ),
                    failure_class=error.code,
                    failure_diagnostic=error.diagnostic,
                    ended_at=now().isoformat(),
                )
                update(
                    tx,
                    "operations",
                    context.operation_id,
                    current_op,
                    external_started=False,
                )

            context.publish(failed)
            if (
                not error.retryable
                or error.code in NON_RETRYABLE_MODEL_FAILURES
                or attempt == 2
            ):
                raise
            previous = deps.repository.read("draft_calls", call_id)

    raise ModelFailure("draft_attempts_exhausted")


def publish_draft(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    """Re-validate saved candidate, apply LLM-only locale number normalization, and open review."""
    op = deps.repository.read("operations", context.operation_id)
    if op is None or not op.get("unit_id"):
        raise StorageConflict("record_not_found")
    unit = s.ReviewUnit.model_validate(deps.repository.read("units", op["unit_id"]))
    if unit.status == s.UnitStatus.REVIEW:
        read_unit(deps, UUID(str(context.session_id)), unit.unit_id)
        return

    key = f"{unit.unit_id}:{unit.revision}"
    saved = deps.repository.read("draft_candidates", key)
    if saved is None:
        raise StorageConflict("record_not_found")
    call = deps.repository.read("draft_calls", saved["call_id"])
    if call is None:
        raise StorageConflict("record_not_found")
    response = read_json(deps.artifacts, saved["response"])
    request = ModelRequest.model_validate(read_json(deps.artifacts, call["request"]))
    manifest = read_evidence(deps, UUID(str(context.session_id)))
    raw_session = deps.repository.read("sessions", context.session_id)
    if raw_session is None:
        raise StorageConflict("record_not_found")
    session_obj = s.ReportSession.model_validate(raw_session)

    result = validate(response["text"], request, manifest)
    basket_protected: list[str] = []
    try:
        basket_tbl = read_json(deps.artifacts, manifest.basket_definitions_table)
        for row in basket_tbl.get("rows") or ():
            if isinstance(row, Mapping):
                for key_name in ("basket_name", "short_description"):
                    val = str(row.get(key_name) or "").strip()
                    if val:
                        basket_protected.append(val)
    except Exception:
        pass
    normalized_doc = normalize_generated_document(
        result.document,
        session_obj.language,
        reference_titles=tuple(c.title for c in manifest.citations),
        protected_phrases=tuple(basket_protected),
    )
    if not has_prose(normalized_doc):
        raise ModelFailure("draft_validation_failed", retryable=False)

    origin: Literal["initial_model", "rewrite"] = (
        "rewrite" if op["kind"] == "rewrite" else "initial_model"
    )
    rewrite_comment: str | None = unit.working_comment or None
    if origin == "rewrite" and not (rewrite_comment and rewrite_comment.strip()):
        receipt = (
            deps.repository.read("review_actions", op["review_action_id"])
            if op.get("review_action_id")
            else None
        )
        rewrite_comment = (receipt or {}).get("comment") or None

    document_ref = json_artifact(deps.artifacts, record(normalized_doc))
    revision = new_revision(
        unit,
        normalized_doc,
        origin,
        comment=rewrite_comment,
    ).model_copy(
        update={
            "document_artifact": document_ref,
        }
    )
    review_id = uuid5(unit.unit_id, str(revision.revision_id))

    def publish(tx: Any, current_op: Any, current_session: Any) -> None:
        tx.put("revisions", revision.revision_id, record(revision), immutable=True)
        record_revision_artifact(
            tx,
            context.session_id,
            revision.revision_id,
            document_ref,
        )
        update(
            tx,
            "units",
            unit.unit_id,
            record(unit),
            status=s.UnitStatus.REVIEW.value,
            dependency_tracking_complete=True,
            summary_refresh_required=False,
            working_revision_id=str(revision.revision_id),
            history_revision_ids=[
                *map(str, unit.history_revision_ids),
                str(revision.revision_id),
            ],
        )
        old_review = tx.get("reviews", unit.unit_id)
        if old_review is not None:
            tx.put(
                "review_history",
                old_review["review_id"],
                old_review,
                immutable=True,
            )
        tx.put(
            "reviews",
            unit.unit_id,
            {
                "session_id": str(context.session_id),
                "review_id": str(review_id),
                "unit_id": str(unit.unit_id),
                "revision": old_review["revision"] + 1 if old_review is not None else 0,
                "status": "pending",
                "generated_revision_id": str(revision.revision_id),
                "evidence_version_id": str(unit.evidence_version_id),
                "dependencies": [record(d) for d in unit.dependencies],
            },
            expected=old_review["revision"] if old_review is not None else None,
        )
        update(
            tx,
            "sessions",
            context.session_id,
            current_session,
            status=s.SessionStatus.REVIEW.value,
            available_actions=["save", "confirm", "rewrite", "reopen"],
        )
        tx.put(
            "operation_results",
            context.operation_id,
            {
                "session_id": str(context.session_id),
                "review_id": str(review_id),
                "revision_id": str(revision.revision_id),
                "output_artifacts": [record(document_ref), saved["response"]],
            },
            immutable=True,
        )

    context.publish(publish)
