"""Article quality/identity normalization and explicit search settings."""

import hashlib
import html
import re
from dataclasses import dataclass
from datetime import date
from urllib.parse import urlsplit, urlunsplit


def lucene(terms):
    escaped = []
    for term in terms:
        cleaned = re.sub(r"\s+", " ", term.strip()).replace('"', '\\"')
        if not cleaned:
            continue
        value = '"' + cleaned + '"' if re.search(r"[\s:/-]", cleaned) else cleaned
        if value not in escaped:
            escaped.append(value)
    return "(" + " OR ".join(escaped) + ")" if len(escaped) > 1 else next(iter(escaped), "")


def plain(value):
    if isinstance(value, dict):
        value = value.get("en") or next((v for v in value.values() if v), "")
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ValueError("Text must be a string or a localized string")
    value = re.sub(r"(?is)<(script|style)\b[^>]*>.*?</\1>", " ", value)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", value))).strip()


def known_date(value):
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def safe_url(value):
    if not isinstance(value, str) or not value:
        return None
    url = urlsplit(value.strip())
    if (
        url.scheme not in {"https", "http"}
        or not url.netloc
        or url.username
        or url.password
        or any(c.isspace() or ord(c) < 32 for c in value.strip())
    ):
        return None
    return value.strip()


@dataclass(frozen=True)
class Article:
    document_id: str
    title: str
    content: str = ""
    url: str | None = None
    published_date: date | None = None
    event_start: date | None = None
    event_end: date | None = None
    content_kind: str = "body"

    @property
    def material_key(self):
        if self.url:
            url = urlsplit(self.url)
            key = urlunsplit((url.scheme.lower(), url.netloc.lower(), url.path, url.query, ""))
        elif self.content:
            key = "text:" + self.content
        else:
            key = "metadata:" + self.document_id
        return hashlib.sha256(key.encode("utf-8")).hexdigest()


class SourceFailure(RuntimeError):
    def __init__(self, code, partial=()):
        self.code, self.partial = code, tuple(partial)
        super().__init__(code)


def deduplicate(articles):
    # First result wins within a provider, in query/page order. Across providers
    # retain both identities and expose a common material key as provenance.
    result, ids, materials = [], set(), set()
    for article in articles:
        if article.document_id in ids or article.material_key in materials:
            continue
        ids.add(article.document_id)
        materials.add(article.material_key)
        result.append(article)
    return result


@dataclass(frozen=True)
class SearchPolicy:
    reliefweb_query: str
    seerist_queries: tuple[tuple[str, ...], ...]
    maximum_records: int
    limit_error: str
    user_agent: str
