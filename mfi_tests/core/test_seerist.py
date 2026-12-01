"""Content-search contract, independent of private credentials and live content."""

import json
from datetime import date

import httpx
import pytest

from app.services.mfi_drafter.source_policy import ECONOMY, FOCUS, SOURCE_POLICY, TOPICS
from app.shared.context.articles.models import SourceFailure
from app.shared.context.articles.retrievers import SeeristRetriever

SCOPE = {"country": "South Sudan", "start_date": "2026-01-01", "end_date": "2026-01-31"}


@pytest.fixture(autouse=True)
def no_politeness_delay(monkeypatch):
    monkeypatch.setattr("app.shared.context.articles.retrievers.time.sleep", lambda seconds: None)


def document(identity="report-1", **fields):
    return {
        "id": identity,
        "type": "Analysis",
        "title": "Market report",
        "body": "Body " + identity,
        **fields,
    }


def response(request, rows, *, total=None, has_more=False, **meta):
    return httpx.Response(
        200,
        json={
            "data": rows,
            "meta": {
                "total": len(rows) if total is None else total,
                "page": int(request.url.params["page"]),
                "perPage": int(request.url.params["perPage"]),
                "hasMore": has_more,
                "nextCursor": None,
                **meta,
            },
        },
    )


def test_post_authentication_geography_dates_keywords_and_new_response():
    seen = []

    def transport(request):
        seen.append(request)
        return response(
            request,
            [
                document(
                    title="<b>Market report</b>",
                    body="<p>Usable body</p><script>hidden()</script>",
                    publishedAt="2026-01-12T12:00:00Z",
                    lastPublishedAt="2026-02-01T00:00:00Z",
                    occurredAt="2026-01-03T00:00:00Z",
                    sources=[{"name": "Cited item", "url": "https://example.test/news"}],
                )
            ],
        )

    retriever = SeeristRetriever(
        "  synthetic-key  ", transport=httpx.MockTransport(transport), policy=SOURCE_POLICY
    )
    try:
        result = retriever.fetch(**SCOPE)
    finally:
        retriever.close()
    assert len(result) == 1
    article = result[0]
    assert article.title == "Market report" and article.content == "Usable body"
    assert article.published_date == date(2026, 1, 12)
    assert (
        article.url == "https://app.seerist.com/content/report-1"
        and article.url_generated is True
        and article.source == "Seerist"
        and article.event_start is None
        and article.event_end is None
    )
    assert len(seen) == 3
    for request, terms in zip(seen, ((*ECONOMY, *TOPICS), FOCUS, ()), strict=True):
        assert request.method == "POST"
        assert request.url.host == "api.platform.seerist.com"
        assert request.url.path == "/content/analysis/search"
        assert dict(request.url.params) == {
            "format": "full",
            "page": "1",
            "perPage": "8",
            "sortBy": "publishedAt",
            "sortOrder": "desc",
        }
        assert request.headers["Authorization"] == "Bearer synthetic-key"
        assert "x-api-key" not in request.headers
        payload = json.loads(request.content)
        assert payload["locations"] == {"countries": ["SS"]}
        assert payload["publishedAt"] == {
            "from": "2026-01-01T00:00:00.000Z",
            "to": "2026-01-31T23:59:59.999Z",
        }
        assert "lastPublishedAt" not in payload and "status" not in payload.get("filters", {})
        if terms:
            assert payload["keywords"] == " ".join('"' + term + '"' for term in terms)
            assert payload["keywordOperator"] == "OR"
        else:
            assert "keywords" not in payload and "keywordOperator" not in payload


@pytest.mark.parametrize(
    "body,summary,kind,content",
    [
        ("<p>Full text</p>", "Summary", "body", "Full text"),
        ("", "<p>Summary</p>", "summary", "Summary"),
        ("", "", "summary", ""),
    ],
)
def test_summary_quality_and_missing_publication_date(body, summary, kind, content):
    client = SeeristRetriever(
        "synthetic",
        transport=httpx.MockTransport(
            lambda request: response(
                request, [document(body=body, summary=summary, occurredAt="2026-01-02")]
            )
        ),
        policy=SOURCE_POLICY,
    )
    try:
        article = client.fetch(**SCOPE)[0]
    finally:
        client.close()
    assert article.content == content and article.content_kind == kind
    assert article.published_date is None


def test_failure_on_second_page_retains_only_deduplicated_partial_material():
    pages = []

    def transport(request):
        pages.append(int(request.url.params["page"]))
        if pages[-1] == 2:
            return httpx.Response(429, text="PRIVATE provider diagnostic")
        return response(
            request, [document("a"), document("b", body="Body a")], total=10, has_more=True
        )

    client = SeeristRetriever(
        "synthetic", page_size=2, transport=httpx.MockTransport(transport), policy=SOURCE_POLICY
    )
    try:
        with pytest.raises(SourceFailure) as caught:
            client.fetch(**SCOPE)
    finally:
        client.close()
    assert caught.value.code == "rate_limited" and "PRIVATE" not in str(caught.value)
    assert [a.document_id for a in caught.value.partial] == ["a"]
    assert pages == [1, 2]


@pytest.mark.parametrize(
    "meta",
    [
        {"total": "1"},
        {"total": True},
        {"total": -1},
        {"page": 2},
        {"perPage": 100},
        {"hasMore": "false"},
    ],
)
def test_malformed_pagination_is_an_explicit_failure(meta):
    client = SeeristRetriever(
        "synthetic",
        transport=httpx.MockTransport(lambda request: response(request, [document()], **meta)),
        policy=SOURCE_POLICY,
    )
    try:
        with pytest.raises(SourceFailure, match="malformed_response"):
            client.fetch(**SCOPE)
    finally:
        client.close()


@pytest.mark.parametrize(
    "rows", [[document(type="Event")], [document(type="Invalid")], [document(title="")], [None]]
)
def test_other_content_types_or_invalid_records_cannot_become_analysis_evidence(rows):
    client = SeeristRetriever(
        "synthetic",
        transport=httpx.MockTransport(lambda request: response(request, rows)),
        policy=SOURCE_POLICY,
    )
    try:
        with pytest.raises(SourceFailure, match="malformed_response"):
            client.fetch(**SCOPE)
    finally:
        client.close()


def test_missing_key_never_calls_provider():
    def forbidden(request):
        pytest.fail("Missing credentials must fail before HTTP")

    client = SeeristRetriever("", transport=httpx.MockTransport(forbidden), policy=SOURCE_POLICY)
    try:
        with pytest.raises(SourceFailure, match="missing_credentials"):
            client.fetch(**SCOPE)
    finally:
        client.close()


def test_partner_provider_label_encoded_content_url_and_content_hash_deduplication():
    rows = [
        document(
            "alpha/1 space",
            provider="Control Risks",
            body="<p>Identical syndicated analysis body</p>",
        ),
        document(
            "beta-2",
            provider="Seerist",
            body="<p>Identical syndicated analysis body</p>",
        ),
    ]
    client = SeeristRetriever(
        "synthetic",
        transport=httpx.MockTransport(lambda request: response(request, rows)),
        policy=SOURCE_POLICY,
    )
    try:
        result = client.fetch(**SCOPE)
    finally:
        client.close()
    assert len(result) == 1
    assert result[0].url == "https://app.seerist.com/content/alpha%2F1%20space"
    assert result[0].url_generated is True
    assert result[0].source == "Seerist / Control Risks"
