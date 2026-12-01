# Imported pytest fixtures share names with test parameters.
# ruff: noqa: F811
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from durable_support import SESSION, seed
from test_drafting import setup as setup_draft
from test_sources import ROOT, analytical_seed, copy_seed  # noqa: F401

from app.services.mfi_drafter import operation_runtime as operations
from app.services.mfi_drafter.operation_runtime import claim
from app.services.mfi_drafter.source_policy import SOURCE_POLICY
from app.services.mfi_drafter.worker import register
from app.shared.context.articles.models import SourceFailure
from app.shared.context.articles.retrievers import ReliefWebRetriever
from app.shared.llm.structured import ModelFailure
from app.shared.persistence.ports import StorageConflict


@pytest.mark.parametrize("timeout,budget", [(1, None), (30, 4)])
def test_stream_deadline_includes_io_reserve_and_is_not_empty_success(monkeypatch, timeout, budget):
    ticks = iter((0, 0, 4))
    monkeypatch.setattr(
        "app.shared.context.articles.retrievers.time",
        SimpleNamespace(monotonic=lambda: next(ticks)),
    )
    reserves = []

    def before_request(seconds):
        reserves.append(seconds)
        return budget

    client = ReliefWebRetriever(
        "synthetic",
        timeout=timeout,
        before_request=before_request,
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"data": [], "totalCount": 0})
        ),
        policy=SOURCE_POLICY,
    )
    with pytest.raises(SourceFailure, match="timeout"):
        client.fetch(country="South Sudan", start_date="2026-01-01", end_date="2026-01-31")
    assert reserves == [4 * timeout]
    client.close()


def test_owner_expiring_inside_publication_rolls_back_all_records(monkeypatch):
    root = ROOT / "qa/p06" / ("commit-edge-" + uuid4().hex)
    deps, operation = seed(root)
    original = operations.now()
    clock = {"late": False}
    monkeypatch.setattr(
        operations, "now", lambda: original + timedelta(seconds=360) if clock["late"] else original
    )
    context = claim(deps.repository, operation.operation_id)

    def publish(tx, op, session):
        tx.put(
            "operation_results",
            operation.operation_id,
            {"session_id": str(SESSION), "proof": "must roll back"},
            immutable=True,
        )
        clock["late"] = True

    with pytest.raises(StorageConflict, match="ownership_lost"):
        context.publish(publish)
    assert deps.repository.read("operation_results", operation.operation_id) is None


def test_partial_page_bytes_are_retained_but_not_accepted(analytical_seed):
    root, sid, deps, client, base, accepted = copy_seed(analytical_seed, "p06")

    def transport(request):
        import json

        body = json.loads(request.content)
        if body["offset"]:
            return httpx.Response(503, text="synthetic response")
        return httpx.Response(
            200,
            json={
                "totalCount": 8,
                "data": [
                    {
                        "id": str(n),
                        "fields": {
                            "title": "Partial synthetic article",
                            "body": "Retained synthetic partial text.",
                        },
                    }
                    for n in (1, 2)
                ],
            },
        )

    deps.sources["reliefweb"] = ReliefWebRetriever(
        "synthetic", page_size=2, transport=httpx.MockTransport(transport), policy=SOURCE_POLICY
    )
    register(deps)
    deps.executor.run_once()
    outcomes = client.get(base + "/sources").json()["outcomes"]
    assert outcomes[0]["status"] == "failed" and outcomes[0]["sources"] == []
    with deps.repository.transaction() as tx:
        attempt = next(
            a for a in tx.scan("source_attempts", session_id=sid) if a["provider"] == "reliefweb"
        )
    assert attempt["recoverable_sources"]
    from app.shared.types import ArtifactRef

    assert (
        deps.artifacts.read_verified(
            ArtifactRef.model_validate(attempt["recoverable_sources"][0]["article"])
        )
        == b"Retained synthetic partial text."
    )
    assert client.get(base).json()["status"] == "awaiting_context_decision"


def test_authorization_is_never_repaired_even_when_adapter_marks_retryable(analytical_seed):
    root, sid, deps, client, base, model, accepted = setup_draft(analytical_seed, max_units=1)

    def denied(request):
        model.requests.append(request)
        raise ModelFailure("model_authorization_failed", retryable=True)

    model.generate = denied
    deps.executor.run_once()
    assert len(model.requests) == 1
    assert (
        deps.repository.read("operations", accepted["operation_id"])["failure_class"]
        == "model_authorization_failed"
    )


@pytest.mark.parametrize("provider", ["reliefweb", "seerist"])
@pytest.mark.parametrize(
    "error_type,code", [(httpx.ConnectError, "transport_failure"), (httpx.ReadTimeout, "timeout")]
)
def test_source_transport_classes_have_one_request_and_sanitized_errors(provider, error_type, code):
    from app.shared.context.articles.retrievers import SeeristRetriever

    calls = []

    def transport(request):
        calls.append(request)
        raise error_type("synthetic secret exception text", request=request)

    cls = ReliefWebRetriever if provider == "reliefweb" else SeeristRetriever
    client = cls("synthetic", transport=httpx.MockTransport(transport), policy=SOURCE_POLICY)
    with pytest.raises(SourceFailure) as error:
        client.fetch(country="South Sudan", start_date="2026-01-01", end_date="2026-01-31")
    assert error.value.code == code and len(calls) == 1
    assert "secret" not in str(error.value)
    client.close()


def test_identical_body_on_different_urls_is_identified_as_duplicate_material(analytical_seed):
    root, sid, deps, client, base, _ = copy_seed(analytical_seed, "p06")
    from app.shared.context.articles.models import Article

    for provider, source in deps.sources.items():
        source.fetch = lambda provider=provider, **kwargs: [
            Article(
                provider + "-syndicated",
                "Synthetic syndicated article",
                "Supplies changed in South Sudan.",
                url="https://" + provider + ".test/article",
            )
        ]
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "ready_for_drafting"
    assert client.get(base + "/articles").status_code == 404
    from uuid import UUID

    from app.services.mfi_drafter.source_service import articles as state_articles
    from app.services.mfi_drafter.source_service import read_sources

    retained = state_articles(read_sources(deps, UUID(sid)))
    assert len(retained) == 2
    assert retained[0].article.sha256 == retained[1].article.sha256
    assert retained[0].material_key == retained[1].material_key
