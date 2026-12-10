"""Sequential ReliefWeb and Seerist context retrieval over the deterministic 2-month window.

Full-text article bodies (`text/plain`) are stored in `ArtifactStore` strictly for
server-side Phase 3 prompt assembly and are NEVER registered via `publish_artifact`.
"""

from __future__ import annotations

import hashlib
from typing import Any, Literal
from uuid import UUID, uuid4, uuid5

from app.services.market_monitor.hitl.contracts import transition_session
from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
from app.services.market_monitor.hitl.schemas import (
    AssessmentPeriod,
    SessionStatus,
    SourceOutcome,
    SourceRecord,
)
from app.services.market_monitor.hitl.source_policy import (
    PROVIDERS,
    QUERY_POLICY_VERSION,
    RETAINED_LIMIT,
)
from app.services.market_monitor.hitl.source_schemas import SourceAttempt, SourceState
from app.shared.context.articles.models import Article, SourceFailure
from app.shared.infrastructure.operation_runtime import (
    ExecutionBudgetError,
    OperationContext,
    now,
)
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import record, require, update


def snapshot(
    deps: MarketBulletinRuntime,
    context: OperationContext,
    provider: Literal["reliefweb", "seerist"],
    article: Article,
) -> SourceRecord:
    """Persist an article snapshot; full-text `text/plain` blobs stay strictly server-only."""
    body = (
        deps.artifacts.put_immutable(article.content.encode("utf-8"), "text/plain")
        if article.content
        else None
    )
    digest = (
        body.sha256
        if body is not None
        else hashlib.sha256(article.title.encode("utf-8")).hexdigest()
    )
    return SourceRecord(
        source_id=uuid5(
            UUID(str(context.session_id)),
            f"{provider}:{article.document_id}:{digest}",
        ),
        provider=provider,
        provider_document_id=article.document_id,
        title=article.title,
        source=article.source or ("Seerist" if provider == "seerist" else "ReliefWeb"),
        url=article.url,
        published_date=article.published_date,
        retrieved_at=now(),
        event_period=(
            AssessmentPeriod(start=article.event_start, end=article.event_end)
            if article.event_start and article.event_end
            else None
        ),
        quality="full_text" if body is not None else "metadata_only",
        article=body,
        material_key=article.material_key,
        quality_limitations=(
            ("No usable article body returned",)
            if body is None
            else ("Provider summary only; full article body unavailable",)
            if article.content_kind == "summary"
            else ()
        ),
    )


def context_retrieval(deps: MarketBulletinRuntime, context: OperationContext) -> None:
    """Execute sequential bounded provider retrievals without re-fetching succeeded providers."""

    def request_budget(seconds: float) -> float:
        try:
            return context.request_budget(seconds)
        except ExecutionBudgetError as exc:
            raise SourceFailure(exc.code) from exc

    if deps.repository.read("source_state", context.session_id) is None:
        context.publish(
            lambda tx, op, session: tx.put(
                "source_state",
                context.session_id,
                record(SourceState(session_id=UUID(str(context.session_id)))),
            )
        )

    session = deps.repository.read("sessions", context.session_id)
    if session is None:
        raise StorageConflict("record_not_found")
    scope = {
        "country": session["country"],
        "start_date": session["retrieval_period"]["start"],
        "end_date": session["retrieval_period"]["end"],
        "limit": RETAINED_LIMIT,
    }

    for raw_provider in PROVIDERS:
        provider: Literal["reliefweb", "seerist"] = (
            "seerist" if raw_provider == "seerist" else "reliefweb"
        )
        state = SourceState.model_validate(
            deps.repository.read("source_state", context.session_id)
        )
        old = next((o for o in state.outcomes if o.provider == provider), None)
        if old is not None and provider not in state.retry_providers:
            for source in old.sources:
                if source.article is not None:
                    deps.artifacts.read_verified(source.article)
            continue

        client = (
            deps.sources.get(provider)
            if isinstance(deps.sources, dict)
            else None
        )
        client_timeout = int(getattr(client, "timeout", 30)) if client is not None else 5
        client_page_size = int(getattr(client, "page_size", RETAINED_LIMIT))
        client_config = dict(getattr(client, "configuration", {}) or {})
        context.require_time(client_timeout)

        attempt = SourceAttempt(
            session_id=UUID(str(context.session_id)),
            attempt_id=uuid4(),
            provider=provider,
            attempt=state.attempt_counters.get(provider, old.attempt if old else 0) + 1,
            operation_id=UUID(str(context.operation_id)),
            started_at=now(),
        )

        def started(
            tx: Any,
            op: Any,
            sess: Any,
            provider: str = provider,
            attempt: SourceAttempt = attempt,
        ) -> None:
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
            current_prep = require(tx, "preparation", context.session_id)
            update(
                tx,
                "preparation",
                context.session_id,
                current_prep,
                retrieval="running",
            )

        context.publish(started)

        diagnostic: str | None = None
        accepted: tuple[SourceRecord, ...] = ()
        recoverable: tuple[SourceRecord, ...] = ()
        if client is None:
            diagnostic = "missing_credentials"
        else:
            client.before_request = request_budget
            context.external_call_started(model=False)
            try:
                documents = client.fetch(**scope)
            except SourceFailure as exc:
                diagnostic = exc.code
                recoverable = tuple(
                    snapshot(deps, context, provider, art) for art in exc.partial
                )
            else:
                accepted = tuple(
                    snapshot(deps, context, provider, art) for art in documents
                )

        outcome = SourceOutcome(
            outcome_id=uuid5(UUID(str(context.session_id)), "outcome:" + provider),
            revision=old.revision + 1 if old is not None else 0,
            provider=provider,
            status=(
                "failed"
                if diagnostic is not None
                else "succeeded"
                if accepted
                else "no_results"
            ),
            request_scope=(
                f"{scope['country']} / {scope['start_date']}..{scope['end_date']} / "
                f"{QUERY_POLICY_VERSION}"
            ),
            configuration={
                **scope,
                "query_policy": QUERY_POLICY_VERSION,
                "page_size": client_page_size,
                "timeout_seconds": client_timeout,
                "maximum_call_seconds": 4 * client_timeout,
                "automatic_retries": 0,
                **client_config,
            },
            attempt=attempt.attempt,
            attempt_id=attempt.attempt_id,
            completed_at=now(),
            sources=accepted,
            diagnostic_code=diagnostic,
        )

        def publish(
            tx: Any,
            op: Any,
            sess: Any,
            provider: str = provider,
            outcome: SourceOutcome = outcome,
            attempt: SourceAttempt = attempt,
            diagnostic: str | None = diagnostic,
            recoverable: tuple[SourceRecord, ...] = recoverable,
        ) -> None:
            current = require(tx, "source_state", context.session_id)
            tx.put(
                "source_outcomes",
                f"{outcome.outcome_id}:{outcome.revision}",
                {**record(outcome), "session_id": str(context.session_id)},
                immutable=True,
            )
            revised = [
                o for o in current["outcomes"] if o["provider"] != provider
            ] + [record(outcome)]
            revised.sort(key=lambda o: PROVIDERS.index(o["provider"]))
            update(
                tx,
                "source_state",
                context.session_id,
                current,
                outcomes=revised,
                retry_providers=[
                    p for p in current["retry_providers"] if p != provider
                ],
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
            # Server-only article bodies are intentionally NEVER passed to `publish_artifact`.
            if op.get("external_started"):
                update(tx, "operations", context.operation_id, op, external_started=False)

        context.publish(publish)

    final_state = SourceState.model_validate(
        deps.repository.read("source_state", context.session_id)
    )
    has_unacknowledged_failure = any(
        (o.outcome_id, o.revision)
        not in {
            (a.outcome_id, a.outcome_revision)
            for a in final_state.acknowledged_failures
        }
        for o in final_state.outcomes
        if o.status == "failed"
    )

    def complete(tx: Any, op: Any, sess: Any) -> None:
        current_prep = require(tx, "preparation", context.session_id)
        update(
            tx,
            "preparation",
            context.session_id,
            current_prep,
            retrieval=(
                "awaiting_decision"
                if has_unacknowledged_failure
                else "limited"
                if final_state.acknowledged_failures
                else "succeeded"
            ),
        )
        if has_unacknowledged_failure:
            next_status = transition_session(
                SessionStatus(sess["status"]),
                "source_failed",
            )
            provider_lims = [
                f"{o.provider}: {o.diagnostic_code}"
                for o in final_state.outcomes
                if o.status == "failed"
            ]
            existing_non_provider = [
                lim
                for lim in sess.get("limitations", ())
                if not any(lim.startswith(f"{p}: ") for p in PROVIDERS)
            ]
            update(
                tx,
                "sessions",
                context.session_id,
                sess,
                status=next_status.value,
                limitations=list(dict.fromkeys([*existing_non_provider, *provider_lims])),
                available_actions=["retry_failed", "continue_available"],
            )

    context.publish(complete)
