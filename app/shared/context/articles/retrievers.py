"""Real source clients with explicit credentials and controlled HTTP transport injection.

No automatic retries, URL extraction, redirects or credential discovery. Every
page is bounded; partial pages on failure are recoverable, never accepted success.
"""

import time
from collections.abc import Callable

import httpx

from app.shared.context.articles.models import (
    Article,
    SearchPolicy,
    SourceFailure,
    deduplicate,
    known_date,
    plain,
    reliefweb_source_label,
    safe_url,
    seerist_content_url,
    seerist_source_label,
)
from app.shared.countries import resolve_country

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_ARTICLE_CHARS = 1_000_000


class HttpSource:
    configuration = {}

    def __init__(
        self,
        credential,
        *,
        policy: SearchPolicy,
        transport=None,
        page_size=8,
        timeout=30,
        before_request=None,
    ):
        self.policy = policy
        self.credential = credential.strip()
        if not 1 <= page_size <= 50 or not 1 <= timeout <= 30:
            raise ValueError("Invalid bounded source configuration")
        self.page_size, self.timeout = page_size, timeout
        self.before_request: Callable[[float], float | None] = before_request or (
            lambda seconds: None
        )
        self.client = httpx.Client(
            transport=transport, timeout=timeout, follow_redirects=False, trust_env=False
        )
        self.requests = 0

    def close(self):
        self.client.close()

    def request(self, method, url, **kwargs):
        # httpx timeouts bound individual I/O waits. Reserve four such waits,
        # and cap streaming at three, so even the final read cannot outlive
        # the owner unnoticed. This also bounds standalone client use.
        budget = self.before_request(4 * self.timeout)
        timeout = self.timeout if budget is None else min(self.timeout, budget / 4)
        if timeout <= 0:
            raise SourceFailure("execution_budget_exhausted")
        started = time.monotonic()
        self.requests += 1
        try:
            with self.client.stream(method, url, timeout=timeout, **kwargs) as response:
                if time.monotonic() - started > 3 * timeout:
                    raise SourceFailure("timeout")
                if response.status_code in {401, 403}:
                    raise SourceFailure("authentication_failed")
                if response.status_code == 429:
                    raise SourceFailure("rate_limited")
                if response.status_code != 200:
                    raise SourceFailure("http_failure")
                chunks, size = [], 0
                for chunk in response.iter_bytes():
                    if time.monotonic() - started > 3 * timeout:
                        raise SourceFailure("timeout")
                    size += len(chunk)
                    if size > MAX_RESPONSE_BYTES:
                        raise SourceFailure("response_too_large")
                    chunks.append(chunk)
                import json

                data = json.loads(b"".join(chunks))
                if not isinstance(data, dict):
                    raise SourceFailure("malformed_response")
                return data
        except httpx.TimeoutException as exc:
            raise SourceFailure("timeout") from exc
        except httpx.TransportError as exc:
            raise SourceFailure("transport_failure") from exc
        except (ValueError, TypeError) as exc:
            raise SourceFailure("malformed_response") from exc

    def pages(self, fetch_page, extract, *, limit):
        articles, offset = [], 0
        # Query policy selects at most limit raw records; dedup never causes
        # unbounded searching for replacement material.
        try:
            while offset < limit:
                size = min(self.page_size, limit - offset)
                rows, total = fetch_page(offset, size)
                if not isinstance(rows, list) or len(rows) > size:
                    raise SourceFailure("malformed_response")
                for row in rows:
                    article = extract(row)
                    if (
                        not 1 <= len(article.title) <= 1000
                        or not 1 <= len(article.document_id) <= 1000
                    ):
                        raise SourceFailure("malformed_response")
                    if len(article.content) > MAX_ARTICLE_CHARS:
                        raise SourceFailure("article_too_large")
                    articles.append(article)
                offset += len(rows)
                if len(rows) < size or (total is not None and offset >= total):
                    break
            return deduplicate(articles)
        except SourceFailure as exc:
            raise SourceFailure(exc.code, deduplicate([*articles, *exc.partial])) from exc
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise SourceFailure("malformed_response", deduplicate(articles)) from exc


class ReliefWebRetriever(HttpSource):
    BASE_URL = "https://api.reliefweb.int/v2/reports"

    def fetch(self, *, country, start_date, end_date, limit=None):
        limit = self.policy.maximum_records if limit is None else limit
        if not self.credential:
            raise SourceFailure("missing_credentials")
        if not 1 <= limit <= self.policy.maximum_records:
            raise ValueError(self.policy.limit_error)
        query = self.policy.reliefweb_query

        def page(offset, size):
            payload = {
                "filter": {
                    "operator": "AND",
                    "conditions": [
                        {"field": "country", "value": country},
                        {
                            "field": "date.created",
                            "value": {
                                "from": f"{start_date}T00:00:00+00:00",
                                "to": f"{end_date}T23:59:59+00:00",
                            },
                        },
                    ],
                },
                "limit": size,
                "offset": offset,
                "fields": {
                    "include": ["title", "url", "source", "date.created", "date.original", "body"]
                },
                "sort": ["date.created:desc"],
                "query": {"value": query, "operator": "OR", "fields": ["title", "body"]},
            }
            data = self.request(
                "POST",
                self.BASE_URL,
                params={"appname": self.credential},
                json=payload,
                headers={"User-Agent": self.policy.user_agent},
            )
            if "data" not in data:
                raise SourceFailure("malformed_response")
            return data["data"], data.get("totalCount")

        def extract(row):
            fields = row["fields"]
            dates = fields.get("date") if isinstance(fields.get("date"), dict) else {}
            title = plain(fields["title"])
            if not row.get("id") or not title:
                raise ValueError("Missing document identity/title")
            return Article(
                str(row["id"]),
                title,
                plain(fields.get("body")),
                safe_url(fields.get("url")),
                known_date(
                    dates.get("original")
                    or dates.get("created")
                    or fields.get("date.original")
                    or fields.get("date.created")
                ),
                source=reliefweb_source_label(fields.get("source")),
            )

        return self.pages(page, extract, limit=limit)


class SeeristRetriever(HttpSource):
    BASE_URL = "https://api.platform.seerist.com/content/analysis/search"
    configuration = {
        "endpoint": BASE_URL,
        "api_contract": "seerist-content-search-v2",
        "content_type": "Analysis",
        "authentication": "bearer",
        "geography_field": "locations.countries",
        "date_field": "publishedAt",
        "pagination": "page/perPage",
    }
    # Country mapping retained from the pinned reference; content search uses ISO2.
    ISO3_TO_ISO2 = {
        "AFG": "AF",
        "AGO": "AO",
        "ARM": "AM",
        "BGD": "BD",
        "BEN": "BJ",
        "BFA": "BF",
        "BDI": "BI",
        "BOL": "BO",
        "CAF": "CF",
        "CIV": "CI",
        "CMR": "CM",
        "COD": "CD",
        "COG": "CG",
        "COL": "CO",
        "DJI": "DJ",
        "DZA": "DZ",
        "ECU": "EC",
        "EGY": "EG",
        "SLV": "SV",
        "LAO": "LA",
        "ETH": "ET",
        "GHA": "GH",
        "GIN": "GN",
        "GMB": "GM",
        "GNB": "GW",
        "GTM": "GT",
        "HTI": "HT",
        "HND": "HN",
        "IDN": "ID",
        "IRN": "IR",
        "IRQ": "IQ",
        "JOR": "JO",
        "KEN": "KE",
        "KGZ": "KG",
        "KHM": "KH",
        "LBN": "LB",
        "LBR": "LR",
        "LBY": "LY",
        "LKA": "LK",
        "LSO": "LS",
        "MDA": "MD",
        "MDG": "MG",
        "MLI": "ML",
        "MMR": "MM",
        "MOZ": "MZ",
        "MRT": "MR",
        "MWI": "MW",
        "NER": "NE",
        "NGA": "NG",
        "NPL": "NP",
        "PAK": "PK",
        "PHL": "PH",
        "PSE": "PS",
        "RWA": "RW",
        "SDN": "SD",
        "SEN": "SN",
        "SLE": "SL",
        "SOM": "SO",
        "SSD": "SS",
        "SWZ": "SZ",
        "SYR": "SY",
        "TCD": "TD",
        "TJK": "TJ",
        "TLS": "TL",
        "TUR": "TR",
        "TZA": "TZ",
        "UGA": "UG",
        "UKR": "UA",
        "VEN": "VE",
        "VNM": "VN",
        "YEM": "YE",
        "ZMB": "ZM",
        "ZWE": "ZW",
    }

    @classmethod
    def country_scope(cls, country):
        try:
            canonical, iso3 = resolve_country(country)
        except ValueError as exc:
            raise SourceFailure("unsupported_geography") from exc
        if canonical == "Gaza Strip":
            return "PS"
        if canonical == "West Bank" or iso3 not in cls.ISO3_TO_ISO2:
            raise SourceFailure("unsupported_geography")
        return cls.ISO3_TO_ISO2[iso3]

    def fetch(self, *, country, start_date, end_date, limit=None):
        limit = self.policy.maximum_records if limit is None else limit
        if not self.credential:
            raise SourceFailure("missing_credentials")
        if not 1 <= limit <= self.policy.maximum_records:
            raise ValueError(self.policy.limit_error)
        country_code = self.country_scope(country)
        # perPage must stay fixed within a query: reducing it on the final page
        # changes page offsets and repeats/skips records. Only select the
        # remaining bounded records from that last response.
        per_page = min(self.page_size, limit)
        articles = []
        try:
            for terms in self.policy.seerist_queries:
                payload = {
                    "locations": {"countries": [country_code]},
                    "publishedAt": {
                        "from": f"{start_date}T00:00:00.000Z",
                        "to": f"{end_date}T23:59:59.999Z",
                    },
                }
                if terms:
                    # Content search defaults to AND and uses keyword syntax,
                    # rather than Hyperion's Lucene OR expression.
                    payload.update(
                        keywords=" ".join('"' + term + '"' for term in terms),
                        keywordOperator="OR",
                    )

                def page(offset, size, payload=payload):
                    if self.requests:
                        time.sleep(0.5)
                    page_number = offset // per_page + 1
                    data = self.request(
                        "POST",
                        self.BASE_URL,
                        params={
                            "format": "full",
                            "page": page_number,
                            "perPage": per_page,
                            "sortBy": "publishedAt",
                            "sortOrder": "desc",
                        },
                        json=payload,
                        headers={"Authorization": "Bearer " + self.credential},
                    )
                    rows, meta = data.get("data"), data.get("meta")
                    if (
                        not isinstance(rows, list)
                        or len(rows) > per_page
                        or not isinstance(meta, dict)
                    ):
                        raise SourceFailure("malformed_response")
                    total = meta.get("total")
                    if (
                        type(total) is not int
                        or total < offset + len(rows)
                        or type(meta.get("hasMore")) is not bool
                        or type(meta.get("page")) is not int
                        or meta["page"] != page_number
                        or type(meta.get("perPage")) is not int
                        or meta["perPage"] != per_page
                    ):
                        raise SourceFailure("malformed_response")
                    if not meta["hasMore"]:
                        total = offset + len(rows)
                    return rows[:size], total

                def extract(row):
                    identity = row.get("id")
                    title = plain(row.get("title"))
                    if row.get("type") != "Analysis" or not identity or not title:
                        raise ValueError(
                            "Missing analysis identity/title or unexpected content type"
                        )
                    content = plain(row.get("body"))
                    content_kind = "body" if content else "summary"
                    content = content or plain(row.get("summary"))
                    explicit_url = safe_url(row.get("url"))
                    return Article(
                        str(identity),
                        title,
                        content,
                        # Cited news references in row["sources"] are never the Seerist
                        # document URL; construct the official v2 web-app permalink when absent.
                        explicit_url or seerist_content_url(identity),
                        known_date(row.get("publishedAt")),
                        content_kind=content_kind,
                        source=seerist_source_label(row.get("provider")),
                        url_generated=explicit_url is None,
                    )

                articles.extend(self.pages(page, extract, limit=limit))
            return deduplicate(articles)[:limit]
        except SourceFailure as exc:
            raise SourceFailure(exc.code, deduplicate([*articles, *exc.partial])[:limit]) from exc
