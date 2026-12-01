"""Article quality/identity normalization and explicit search settings."""

import hashlib
import html
import re
from dataclasses import dataclass
from datetime import date
from urllib.parse import quote, urlsplit, urlunsplit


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


def reliefweb_source_label(sources) -> str:
    names: list[str] = []
    items = sources if isinstance(sources, (list, tuple)) else [sources] if sources else []
    for item in items:
        if isinstance(item, dict):
            candidate = plain(item.get("name")) or plain(item.get("shortname"))
        elif isinstance(item, str):
            candidate = plain(item)
        else:
            candidate = ""
        if candidate and candidate not in names:
            names.append(candidate)
    return (", ".join(names)[:1000]) if names else "ReliefWeb"


def seerist_source_label(provider) -> str:
    if isinstance(provider, (str, dict)) or provider is None:
        name = plain(provider)
    else:
        name = plain(str(provider))
    if not name or name.casefold() == "seerist":
        return "Seerist"
    if name.casefold().startswith(("seerist /", "seerist/")):
        rest = name.split("/", 1)[1].strip()
        return f"Seerist / {rest}"[:1000] if rest else "Seerist"
    return f"Seerist / {name}"[:1000]


def seerist_content_url(document_id) -> str:
    raw = str(document_id or "").strip()
    if not raw:
        raise ValueError("Missing Seerist document identity")
    encoded = quote(raw, safe="-")
    return f"https://app.seerist.com/content/{encoded}"


def format_public_source_date(provider: str | None, published_date: date | str | None) -> str:
    if not published_date:
        return ""
    iso = (
        published_date.isoformat()
        if hasattr(published_date, "isoformat")
        else str(published_date).strip()[:10]
    )
    if not iso:
        return ""
    if str(provider or "").strip().lower() == "reliefweb":
        return iso[:4]
    return iso[:10]


def format_reference_line(
    label: str,
    title: str,
    source: str,
    provider: str | None,
    published_date: date | str | None,
) -> str:
    display_date = format_public_source_date(provider, published_date)
    publisher = (source or "").strip()
    prefix = f"[{label}] {title}" if label else title
    if publisher and display_date:
        return f"{prefix} — {publisher} ({display_date})"
    if publisher:
        return f"{prefix} — {publisher}"
    if display_date:
        return f"{prefix} ({display_date})"
    return prefix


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
    source: str = ""
    url_generated: bool = False

    @property
    def canonical_url(self) -> str | None:
        if not self.url or self.url_generated:
            return None
        url = urlsplit(self.url)
        return urlunsplit((url.scheme.lower(), url.netloc.lower(), url.path, url.query, ""))

    @property
    def material_key(self):
        if self.content:
            key = "text:" + self.content
        elif self.canonical_url:
            key = self.canonical_url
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
    result, ids, materials, urls = [], set(), set(), set()
    for article in articles:
        canonical = article.canonical_url
        if (
            article.document_id in ids
            or article.material_key in materials
            or (canonical is not None and canonical in urls)
        ):
            continue
        ids.add(article.document_id)
        materials.add(article.material_key)
        if canonical is not None:
            urls.add(canonical)
        result.append(article)
    return result


@dataclass(frozen=True)
class SearchPolicy:
    reliefweb_query: str
    seerist_queries: tuple[tuple[str, ...], ...]
    maximum_records: int
    limit_error: str
    user_agent: str
