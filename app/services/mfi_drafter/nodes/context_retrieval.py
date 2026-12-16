"""Sequential provider attempts. Accepted outcomes precede the next request."""

import hashlib
from uuid import UUID, uuid4, uuid5

from app.services.mfi_drafter.operation_runtime import ExecutionBudgetError, now
from app.services.mfi_drafter.preparation_service import publish_artifact
from app.services.mfi_drafter.schemas import AssessmentPeriod, SourceOutcome, SourceRecord
from app.services.mfi_drafter.source_policy import (
    LOOKBACK_DAYS,
    PROVIDERS,
    QUERY_POLICY_VERSION,
    RETAINED_LIMIT,
    retrieval_window,
)
from app.services.mfi_drafter.source_schemas import SourceAttempt, SourceState
from app.shared.context.articles.models import SourceFailure
from app.shared.persistence.records import record, require, update


def snapshot(deps, context, provider, article):
    body = (
        deps.artifacts.put_immutable(article.content.encode("utf-8"), "text/plain")
        if article.content
        else None
    )
    digest = body.sha256 if body else hashlib.sha256(article.title.encode()).hexdigest()
    return SourceRecord(
        source_id=uuid5(UUID(context.session_id), f"{provider}:{article.document_id}:{digest}"),
        provider=provider,
        provider_document_id=article.document_id,
        title=article.title,
        source=article.source or ("Seerist" if provider == "seerist" else "ReliefWeb"),
        url=article.url,
        published_date=article.published_date,
        retrieved_at=now(),
        event_period=AssessmentPeriod(start=article.event_start, end=article.event_end)
        if article.event_start and article.event_end
        else None,
        quality="full_text" if body else "metadata_only",
        article=body,
        material_key=article.material_key,
        quality_limitations=("No usable article body returned",)
        if not body
        else ("Provider summary only; full article body unavailable",)
        if article.content_kind == "summary"
        else (),
    )


def context_retrieval(deps, context):
    def request_budget(seconds):
        try:
            return context.request_budget(seconds)
        except ExecutionBudgetError as exc:
            # The next HTTP request has not been sent. Retain completed pages
            # through SourceFailure and offer the normal source recovery choices.
            raise SourceFailure(exc.code) from exc

    if deps.repository.read("source_state", context.session_id) is None:
        context.publish(
            lambda tx, op, session: tx.put(
                "source_state",
                context.session_id,
                record(SourceState(session_id=context.session_id)),
            )
        )
    session = deps.repository.read("sessions", context.session_id)
    assessment_start = session["assessment_period"]["start"]
    assessment_end = session["assessment_period"]["end"]
    retrieval_start, retrieval_end = retrieval_window(assessment_start, assessment_end)
    scope = {
        "country": session["country"],
        "start_date": retrieval_start,
        "end_date": retrieval_end,
        "limit": RETAINED_LIMIT,
    }
    for provider in PROVIDERS:
        state = SourceState.model_validate(deps.repository.read("source_state", context.session_id))
        old = next((o for o in state.outcomes if o.provider == provider), None)
        if old is not None and provider not in state.retry_providers:
            for source in old.sources:
                if source.article:
                    deps.artifacts.read_verified(source.article)
            continue
        client = deps.sources[provider]
        context.require_time(client.timeout)
        attempt = SourceAttempt(
            session_id=context.session_id,
            attempt_id=uuid4(),
            provider=provider,
            attempt=state.attempt_counters.get(provider, old.attempt if old else 0) + 1,
            operation_id=context.operation_id,
            started_at=now(),
        )

        def started(tx, op, session, provider=provider, attempt=attempt):
            # An older unreturned attempt remains explicit uncertainty on retry.
            for previous in tx.scan("source_attempts", session_id=context.session_id):
                if previous["provider"] == provider and previous["status"] == "running":
                    update(
                        tx,
                        "source_attempts",
                        previous["attempt_id"],
                        previous,
                        status="uncertain",
                        diagnostic_code="external_outcome_unknown",
                    )
            tx.put("source_attempts", attempt.attempt_id, record(attempt))
            source_state = require(tx, "source_state", context.session_id)
            update(
                tx,
                "source_state",
                context.session_id,
                source_state,
                attempt_counters={
                    **source_state.get("attempt_counters", {}),
                    provider: attempt.attempt,
                },
            )
            current = require(tx, "preparation", context.session_id)
            update(tx, "preparation", context.session_id, current, retrieval="running")

        context.publish(started)
        # Page checks coordinate HTTP timeouts with the actual ownership deadline.
        client.before_request = request_budget
        context.external_call_started(model=False)
        diagnostic, accepted, recoverable = None, (), ()
        try:
            documents = client.fetch(**scope)
        except SourceFailure as exc:
            diagnostic = exc.code
            recoverable = tuple(snapshot(deps, context, provider, a) for a in exc.partial)
        else:
            accepted = tuple(snapshot(deps, context, provider, a) for a in documents)
        outcome = SourceOutcome(
            outcome_id=uuid5(UUID(context.session_id), "outcome:" + provider),
            revision=old.revision + 1 if old else 0,
            provider=provider,
            status="failed" if diagnostic else "succeeded" if accepted else "no_results",
            request_scope=f"{scope['country']} / {scope['start_date']}..{scope['end_date']} / {QUERY_POLICY_VERSION}",
            configuration={
                **scope,
                "assessment_start": assessment_start,
                "assessment_end": assessment_end,
                "lookback_days": LOOKBACK_DAYS,
                "query_policy": QUERY_POLICY_VERSION,
                "page_size": client.page_size,
                "timeout_seconds": client.timeout,
                "maximum_call_seconds": 4 * client.timeout,
                "automatic_retries": 0,
                **client.configuration,
            },
            attempt=attempt.attempt,
            attempt_id=attempt.attempt_id,
            completed_at=now(),
            sources=accepted,
            diagnostic_code=diagnostic,
        )

        def publish(
            tx,
            op,
            session,
            provider=provider,
            outcome=outcome,
            attempt=attempt,
            diagnostic=diagnostic,
            accepted=accepted,
            recoverable=recoverable,
        ):
            current = require(tx, "source_state", context.session_id)
            tx.put(
                "source_outcomes",
                f"{outcome.outcome_id}:{outcome.revision}",
                {**record(outcome), "session_id": context.session_id},
                immutable=True,
            )
            revised = [o for o in current["outcomes"] if o["provider"] != provider] + [
                record(outcome)
            ]
            revised.sort(key=lambda o: ("reliefweb", "seerist").index(o["provider"]))
            update(
                tx,
                "source_state",
                context.session_id,
                current,
                outcomes=revised,
                retry_providers=[p for p in current["retry_providers"] if p != provider],
            )
            saved_attempt = require(tx, "source_attempts", attempt.attempt_id)
            update(
                tx,
                "source_attempts",
                attempt.attempt_id,
                saved_attempt,
                status=outcome.status,
                completed_at=outcome.completed_at.isoformat(),
                diagnostic_code=diagnostic,
                recoverable_sources=[record(a) for a in recoverable],
            )
            for source in [*accepted, *recoverable]:
                if source.article:
                    publish_artifact(tx, context.session_id, source.article)
            update(tx, "operations", context.operation_id, op, external_started=False)

        context.publish(publish)
    state = SourceState.model_validate(deps.repository.read("source_state", context.session_id))
    failed = any(o.status == "failed" for o in state.outcomes)

    def complete(tx, op, session):
        current = require(tx, "preparation", context.session_id)
        update(
            tx,
            "preparation",
            context.session_id,
            current,
            retrieval="awaiting_decision" if failed else "succeeded",
        )
        if failed:
            update(
                tx,
                "sessions",
                context.session_id,
                session,
                status="awaiting_context_decision",
                limitations=[
                    f"{o.provider}: {o.diagnostic_code}"
                    for o in state.outcomes
                    if o.status == "failed"
                ],
                available_actions=["retry_failed", "continue_available"],
            )

    context.publish(complete)
