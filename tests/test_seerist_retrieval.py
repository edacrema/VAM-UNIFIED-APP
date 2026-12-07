import json
from importlib import import_module

from app.shared.context.news import PUBLIC_SOURCE_FIELDS
from app.shared.context.retrievers import ReliefWebRetriever, SeeristRetriever


class FakeResponse:
    def __init__(
        self,
        payload,
        status_code=200,
        text="",
        url="https://api.platform.seerist.com/content/analysis/search",
    ):
        self._payload = payload
        self.status_code = status_code
        self.url = url
        self.text = text or json.dumps(payload)

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, *, posts=None, gets=None):
        self.posts = []
        self.gets = []
        self._post_responses = list(posts or [])
        self._get_responses = list(gets or [])

    def post(self, url, **kwargs):
        self.posts.append({"url": url, **kwargs})
        return self._post_responses.pop(0)

    def get(self, url, **kwargs):
        self.gets.append({"url": url, **kwargs})
        return self._get_responses.pop(0)


class FakeReliefWebRetriever:
    def __init__(self, verbose=False):
        self.verbose = verbose
        self.last_trace = {}

    @classmethod
    def build_economy_query(cls, extra_terms=None):
        return "reliefweb-query"

    def fetch(self, country, start_date, end_date, max_records=10, query=None):
        self.last_trace = {
            "retriever": "ReliefWeb",
            "country": country,
            "num_documents": 1,
        }
        return [
            {
                "provider": "reliefweb",
                "provider_document_id": "rw_1",
                "title": "ReliefWeb update",
                "url": "https://reliefweb.test/report-1",
                "url_generated": False,
                "source": "WFP",
                "published_date": start_date,
                "date": start_date,
                "content": "ReliefWeb content",
            }
        ]


class FakeSeeristRetriever:
    DEFAULT_ECON_TERMS = ("market", "prices")

    def __init__(self, verbose=False):
        self.verbose = verbose
        self.last_trace = {}

    @classmethod
    def build_keyword_or_query(cls, terms):
        return " ".join(f'"{t}"' for t in terms)

    def fetch_batch(self, *, queries, start_date, end_date, country, max_per_query=20):
        self.last_trace = {
            "retriever": "Seerist",
            "country": country,
            "num_documents": 3,
            "error": None,
        }
        return [
            {
                "provider": "seerist",
                "provider_document_id": "seerist_1",
                "title": "Seerist title 1",
                "url": "https://app.seerist.com/content/seerist_1",
                "url_generated": True,
                "source": "Seerist",
                "published_date": end_date,
                "date": end_date,
                "content": "",
            },
            {
                "provider": "seerist",
                "provider_document_id": "seerist_1",
                "title": "Seerist title 1 duplicate",
                "url": "https://app.seerist.com/content/seerist_1",
                "url_generated": True,
                "source": "Seerist",
                "published_date": end_date,
                "date": end_date,
                "content": "duplicate content",
            },
            {
                "provider": "seerist",
                "provider_document_id": "seerist_2",
                "title": "Seerist title 2",
                "url": "https://app.seerist.com/content/seerist_2",
                "url_generated": True,
                "source": "Seerist / Control Risks",
                "published_date": end_date,
                "date": end_date,
                "content": "Seerist content 2",
            },
            {
                "provider": "seerist",
                "provider_document_id": "seerist_3_dup_body",
                "title": "Seerist title 2 syndicated copy",
                "url": "https://app.seerist.com/content/seerist_3_dup_body",
                "url_generated": True,
                "source": "Seerist",
                "published_date": end_date,
                "date": end_date,
                "content": "Seerist content 2",
            },
        ]


def import_graph_module(module_name):
    return import_module(module_name)


def _v2_response(rows, *, total=None, page=1, per_page=5, has_more=False):
    return FakeResponse(
        {
            "data": rows,
            "meta": {
                "total": len(rows) if total is None else total,
                "page": page,
                "perPage": per_page,
                "hasMore": has_more,
                "nextCursor": None,
            },
        }
    )


def test_seerist_v2_fetch_maps_analysis_to_deep_link_and_partner_label():
    session = FakeSession(
        posts=[
            _v2_response(
                [
                    {
                        "id": "123/abc",
                        "type": "Analysis",
                        "title": "<b>Market update</b>",
                        "body": "<p>Body text from Seerist</p><script>bad()</script>",
                        "provider": "Control Risks",
                        "publishedAt": "2026-01-19T10:00:00.000Z",
                        "sources": [{"name": "External", "url": "https://external.test/news"}],
                    }
                ],
                per_page=5,
            )
        ]
    )
    retriever = SeeristRetriever(api_key="test-key", session=session)
    retriever.REQUEST_DELAY = 0.0

    documents = retriever.fetch(
        search_query='"market"',
        start_date="2026-01-01",
        end_date="2026-01-31",
        country="South Sudan",
        max_records=5,
    )

    assert documents == [
        {
            "provider": "seerist",
            "provider_document_id": "123/abc",
            "title": "Market update",
            "url": "https://app.seerist.com/content/123%2Fabc",
            "url_generated": True,
            "source": "Seerist / Control Risks",
            "published_date": "2026-01-19",
            "date": "2026-01-19",
            "content": "Body text from Seerist",
            "content_kind": "body",
            "quality": "full_text",
            "content_truncated": False,
        }
    ]
    call = session.posts[0]
    assert call["url"] == "https://api.platform.seerist.com/content/analysis/search"
    assert call["headers"]["Authorization"] == "Bearer test-key"
    assert "x-api-key" not in call["headers"]
    assert call["json"]["locations"] == {"countries": ["SS"]}
    assert call["json"]["keywords"] == '"market"'
    assert call["json"]["keywordOperator"] == "OR"
    assert retriever.last_trace["retriever"] == "Seerist"
    assert retriever.last_trace["num_documents"] == 1
    assert "test-key" not in json.dumps(retriever.last_trace)


def test_reliefweb_retriever_extracts_publishing_org_and_prefers_original_date(monkeypatch):
    monkeypatch.setenv("RELIEFWEB_APPNAME", "vam-test")
    session = FakeSession(
        posts=[
            FakeResponse(
                {
                    "totalCount": 1,
                    "data": [
                        {
                            "id": "rw-99",
                            "fields": {
                                "title": "Price Bulletin",
                                "url": "https://reliefweb.int/report/ss/price-bulletin",
                                "source": [
                                    {"name": "World Food Programme", "shortname": "WFP"},
                                    {"shortname": "FEWS NET"},
                                ],
                                "date": {
                                    "created": "2026-02-02T00:00:00+00:00",
                                    "original": "2025-12-30T00:00:00+00:00",
                                },
                                "body": "<p>Full ReliefWeb text</p>",
                            },
                        }
                    ],
                },
                url="https://api.reliefweb.int/v2/reports",
            )
        ]
    )
    retriever = ReliefWebRetriever(session=session)
    docs = retriever.fetch(country="South Sudan", start_date="2025-12-01", end_date="2026-02-05")
    assert len(docs) == 1
    assert docs[0]["source"] == "World Food Programme, FEWS NET"
    assert docs[0]["published_date"] == "2025-12-30"
    assert docs[0]["url"] == "https://reliefweb.int/report/ss/price-bulletin"
    sent_fields = session.posts[0]["json"]["fields"]["include"]
    assert "source" in sent_fields and "date.original" in sent_fields


def test_seerist_normalizes_country_and_skips_unmapped_without_call():
    session = FakeSession(posts=[_v2_response([], per_page=3)])
    retriever = SeeristRetriever(api_key="test-key", session=session)
    retriever.REQUEST_DELAY = 0.0

    retriever.fetch(
        search_query="inflation",
        start_date="2026-01-01",
        end_date="2026-01-31",
        country="southsudan",
        max_records=3,
    )

    assert retriever.last_trace["canonical_country"] == "South Sudan"
    assert retriever.last_trace["country_iso3"] == "SSD"
    assert retriever.last_trace["aoi_id"] == "SS"
    assert session.posts[0]["json"]["locations"] == {"countries": ["SS"]}

    unmapped_session = FakeSession()
    unmapped_retriever = SeeristRetriever(api_key="test-key", session=unmapped_session)
    documents = unmapped_retriever.fetch_batch(
        queries=["inflation"],
        start_date="2026-01-01",
        end_date="2026-01-31",
        country="West Bank",
        max_per_query=3,
    )

    assert documents == []
    assert "does not have a Seerist country code mapping" in unmapped_retriever.last_trace["error"]
    assert unmapped_session.posts == []


def test_seerist_gaza_uses_palestine_aoi_without_changing_search():
    for country in ("Gaza", "Gaza Strip", "  gAzA  "):
        session = FakeSession(posts=[_v2_response([], per_page=3)])
        retriever = SeeristRetriever(api_key="test-key", session=session)
        retriever.REQUEST_DELAY = 0.0

        documents = retriever.fetch_batch(
            queries=['"market availability"'],
            start_date="2026-01-01",
            end_date="2026-01-31",
            country=country,
            max_per_query=3,
        )

        assert documents == []
        assert len(session.posts) == 1
        assert session.posts[0]["json"]["locations"] == {"countries": ["PS"]}
        assert session.posts[0]["json"]["keywords"] == '"market availability"'
        assert retriever.last_trace["canonical_country"] == "Gaza Strip"
        assert retriever.last_trace["country_iso3"] == "PSG"
        assert retriever.last_trace["seerist_query_country"] == "Palestine, State of"
        assert retriever.last_trace["seerist_query_iso3"] == "PSE"
        assert retriever.last_trace["country_override"] == "gaza_to_palestine_aoi"
        assert retriever.last_trace["error"] is None


def test_seerist_palestine_uses_ps_without_gaza_override():
    session = FakeSession(posts=[_v2_response([], per_page=3)])
    retriever = SeeristRetriever(api_key="test-key", session=session)
    retriever.REQUEST_DELAY = 0.0

    retriever.fetch(
        search_query="prices",
        start_date="2026-01-01",
        end_date="2026-01-31",
        country="Palestine",
        max_records=3,
    )

    assert session.posts[0]["json"]["locations"] == {"countries": ["PS"]}
    assert retriever.last_trace["canonical_country"] == "Palestine, State of"
    assert retriever.last_trace["country_iso3"] == "PSE"
    assert retriever.last_trace["seerist_query_country"] == "Palestine, State of"
    assert retriever.last_trace["country_override"] is None


def test_market_monitor_news_retrieval_combines_deduplicates_and_sanitizes_references(monkeypatch):
    mm_news = import_graph_module("app.services.market_monitor.nodes.news_retrieval")
    mm_state = import_graph_module("app.services.market_monitor.state")
    monkeypatch.setattr(mm_news, "ReliefWebRetriever", FakeReliefWebRetriever)
    monkeypatch.setattr(mm_news, "SeeristRetriever", FakeSeeristRetriever)

    state = mm_state.create_initial_state(
        country="South Sudan",
        time_period="2025-01",
        commodity_list=[],
        admin1_list=[],
        currency_code="SSP",
        enabled_modules=[],
    )
    result = mm_news.node_news_retrieval(state)

    assert result["news_counts"] == {"Seerist": 2, "ReliefWeb": 1, "total": 3}
    assert len(result["documents"]) == 3
    assert [r["label"] for r in result["document_references"]] == ["S1", "S2", "S3"]
    assert result["documents"][0]["quality"] == "full_text"
    assert result["documents"][0]["content_kind"] == "body"
    assert result["documents"][1]["quality"] == "metadata_only"
    assert result["documents"][1]["content"] == ""
    assert result["documents"][1]["content_kind"] == "none"
    for ref in result["document_references"]:
        assert tuple(ref.keys()) == PUBLIC_SOURCE_FIELDS
    assert result["document_references"][0]["source"] == "WFP"
    assert result["document_references"][0]["published_date"] == "2024-12-01"
    assert result["document_references"][2]["source"] == "Seerist / Control Risks"
    assert result["document_references"][2]["url"] == "https://app.seerist.com/content/seerist_2"
    assert "warnings" not in result
