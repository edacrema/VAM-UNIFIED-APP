"""Context documents for a report, as the Market Monitor drafter gathers them.

gather_context fetches ReliefWeb reports and Seerist v2 analyses for a period, deduplicates them by
content hash and canonical non-generated URL, assigns opaque source_id and S# citation labels, and
exposes strictly sanitized public source metadata for live previews and report references.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urlsplit, urlunsplit
from uuid import NAMESPACE_URL, uuid5

from app.shared.context.articles.models import (
    known_date,
    safe_url,
    seerist_content_url,
    seerist_source_label,
)
from app.shared.runs.live_outputs import build_document_live_output, build_public_document_items

PUBLIC_SOURCE_FIELDS = (
    "source_id",
    "label",
    "provider",
    "title",
    "source",
    "published_date",
    "url",
)


def _infer_provider(document: Mapping[str, Any], default: str = "reliefweb") -> str:
    explicit = str(document.get("provider") or "").strip().lower()
    if explicit in {"reliefweb", "seerist"}:
        return explicit
    source = str(document.get("source") or "").strip().lower()
    doc_id = str(document.get("doc_id") or "").strip().lower()
    if source.startswith("seerist") or doc_id.startswith("seerist"):
        return "seerist"
    return default


def _canonical_non_generated_url(url: Optional[str], *, generated: bool) -> Optional[str]:
    if not url or generated:
        return None
    parsed = urlsplit(url)
    return urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path, parsed.query, ""))


def normalize_public_reference(
    document: Mapping[str, Any], *, index: int = 1
) -> Dict[str, Any]:
    provider = _infer_provider(document)
    raw_id = str(
        document.get("source_id")
        or document.get("provider_document_id")
        or document.get("doc_id")
        or document.get("url")
        or document.get("title")
        or index
    ).strip()
    try:
        from uuid import UUID

        source_id = str(UUID(raw_id))
    except ValueError:
        source_id = str(uuid5(NAMESPACE_URL, f"vam-source:{provider}:{raw_id}"))
    raw_label = str(document.get("label") or "").strip()
    label = raw_label if raw_label.startswith("S") and raw_label[1:].isdigit() else f"S{index}"
    title = str(document.get("title") or document.get("doc_title") or label).strip()
    raw_source = str(document.get("source") or "").strip()
    if provider == "seerist":
        source = seerist_source_label(raw_source)
    else:
        source = raw_source or "ReliefWeb"
    parsed_date = known_date(document.get("published_date") or document.get("date"))
    published_date = parsed_date.isoformat() if parsed_date else None
    url = safe_url(document.get("url"))
    if provider == "seerist" and url is None:
        provider_doc_id = str(
            document.get("provider_document_id")
            or str(document.get("doc_id") or "").removeprefix("seerist_")
        ).strip()
        if provider_doc_id:
            url = seerist_content_url(provider_doc_id)
    return {
        "source_id": source_id,
        "label": label,
        "provider": provider,
        "title": title,
        "source": source,
        "published_date": published_date,
        "url": url,
    }


@dataclass(frozen=True)
class ContextDocuments:
    """What one retrieval found: each source's documents, the merged list and each retriever's trace."""

    reliefweb: List[Dict[str, Any]]
    seerist: List[Dict[str, Any]]
    documents: List[Dict[str, Any]]
    source_traces: Mapping[str, Dict[str, Any]]

    @property
    def traces(self) -> List[Dict[str, Any]]:
        """The retrievers' traces, ReliefWeb first; a retriever that left none is skipped."""
        return [trace for trace in self.source_traces.values() if trace]

    def references(self) -> List[Dict[str, Any]]:
        return [
            {key: document.get(key) for key in PUBLIC_SOURCE_FIELDS}
            for document in self.documents
        ]

    def counts(self) -> Dict[str, int]:
        seerist_count = sum(1 for doc in self.documents if _infer_provider(doc) == "seerist")
        reliefweb_count = sum(1 for doc in self.documents if _infer_provider(doc) == "reliefweb")
        return {
            "Seerist": seerist_count,
            "ReliefWeb": reliefweb_count,
            "total": len(self.documents),
        }

    def error(self, source: str) -> Optional[Any]:
        return self.source_traces[source].get("error")

    def status(self, source: str) -> str:
        documents = self.reliefweb if source == "ReliefWeb" else self.seerist
        return "failed" if self.error(source) else "completed" if documents else "no_results"


def gather_context(
    reliefweb: Any,
    seerist: Any,
    *,
    country: str,
    start_date: str,
    end_date: str,
    reliefweb_terms: Sequence[str],
    seerist_terms: Sequence[str],
    seerist_focus: Sequence[str],
    limit: int,
) -> ContextDocuments:
    """Fetch up to `limit` documents from each source and merge them cleanly."""
    reliefweb_raw = reliefweb.fetch(
        country=country,
        start_date=start_date,
        end_date=end_date,
        max_records=limit,
        query=reliefweb.build_economy_query(extra_terms=reliefweb_terms),
    )
    query_builder = getattr(seerist, "build_keyword_or_query", None) or seerist.build_lucene_or_query
    queries = [
        query_builder(list(seerist.DEFAULT_ECON_TERMS) + list(seerist_terms)),
        query_builder(list(seerist_focus)),
        "",
    ]
    seerist_raw = seerist.fetch_batch(
        queries=queries,
        start_date=start_date,
        end_date=end_date,
        country=country,
        max_per_query=limit,
    )[:limit]

    documents: List[Dict[str, Any]] = []
    reliefweb_accepted: List[Dict[str, Any]] = []
    seerist_accepted: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()
    seen_materials: set[str] = set()

    for default_provider, raw_list in (("reliefweb", reliefweb_raw), ("seerist", seerist_raw)):
        for raw_doc in raw_list:
            if not isinstance(raw_doc, Mapping):
                continue
            provider = _infer_provider(raw_doc, default=default_provider)
            raw_identity = str(
                raw_doc.get("provider_document_id")
                or raw_doc.get("doc_id")
                or ""
            ).strip()
            url = safe_url(raw_doc.get("url"))
            url_generated = bool(raw_doc.get("url_generated"))
            if provider == "seerist" and url is None and raw_identity:
                clean_id = raw_identity.removeprefix("seerist_")
                if clean_id:
                    url = seerist_content_url(clean_id)
                    url_generated = True
            if url and url.startswith("https://app.seerist.com/content/"):
                url_generated = True

            canonical_url = _canonical_non_generated_url(url, generated=url_generated)
            identity_key = f"{provider}:{raw_identity}" if raw_identity else canonical_url
            if not identity_key:
                continue

            raw_content = str(raw_doc.get("content") or "").strip()
            raw_content_kind = str(raw_doc.get("content_kind") or "").strip().lower()
            content_kind = (
                raw_content_kind
                if raw_content_kind in {"body", "summary", "none"}
                else ("body" if raw_content else "none")
            )
            quality = "full_text" if raw_content else "metadata_only"
            material_key = (
                hashlib.sha256(("text:" + raw_content).encode("utf-8")).hexdigest()
                if raw_content
                else (
                    hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()
                    if canonical_url
                    else None
                )
            )
            if (
                identity_key in seen_ids
                or (canonical_url is not None and canonical_url in seen_urls)
                or (material_key is not None and material_key in seen_materials)
            ):
                continue
            seen_ids.add(identity_key)
            if canonical_url is not None:
                seen_urls.add(canonical_url)
            if material_key is not None:
                seen_materials.add(material_key)

            index = len(documents) + 1
            public_meta = normalize_public_reference(
                {**dict(raw_doc), "provider": provider, "url": url},
                index=index,
            )
            stable_material_key = material_key or hashlib.sha256(
                ("metadata:" + identity_key).encode("utf-8")
            ).hexdigest()
            merged_doc = {
                **public_meta,
                "date": public_meta["published_date"] or "",
                "content": raw_content,
                "content_kind": content_kind,
                "quality": quality,
                "material_key": stable_material_key,
                "content_truncated": bool(raw_doc.get("content_truncated")),
            }
            documents.append(merged_doc)
            if provider == "seerist":
                seerist_accepted.append(merged_doc)
            else:
                reliefweb_accepted.append(merged_doc)

    return ContextDocuments(
        reliefweb=reliefweb_accepted,
        seerist=seerist_accepted,
        documents=documents,
        source_traces={
            "ReliefWeb": getattr(reliefweb, "last_trace", None) or {},
            "Seerist": getattr(seerist, "last_trace", None) or {},
        },
    )


@dataclass(frozen=True)
class SourceLabels:
    """The words of the live document sections; {count}, {source} and {error} are filled in."""

    seerist_title: str = "Seerist Documents"
    reliefweb_title: str = "ReliefWeb Documents"
    summary: str = "{count} {source} documents retrieved."
    unavailable: str = "{source} retrieval unavailable: {error}"


def _trace_error(traces: List[Dict[str, Any]], retriever_name: str) -> Optional[str]:
    for trace in traces:
        if not isinstance(trace, dict):
            continue
        if str(trace.get("retriever") or "") != retriever_name:
            continue
        error = trace.get("error")
        if error:
            return str(error)
    return None


def live_document_sections(
    state: Mapping[str, Any],
    *,
    run_id: str = "",
    service_slug: str = "",
    labels: SourceLabels = SourceLabels(),
) -> Dict[str, Any]:
    """Sanitized live previews of retrieved context sources (metadata and external link only)."""
    _ = (run_id, service_slug)
    traces = state.get("retriever_traces")
    traces = traces if isinstance(traces, list) else []
    sections: Dict[str, Any] = {}
    label_counter = 0
    for key, source, title in (
        ("reliefweb", "ReliefWeb", labels.reliefweb_title),
        ("seerist", "Seerist", labels.seerist_title),
    ):
        documents = state.get(f"{key}_documents") or []
        if not isinstance(documents, list):
            continue
        normalized_docs: List[Dict[str, Any]] = []
        for item in documents:
            if not isinstance(item, Mapping):
                continue
            label_counter += 1
            normalized_docs.append(
                normalize_public_reference(
                    {**dict(item), "provider": key},
                    index=label_counter,
                )
            )
        error = _trace_error(traces, source)
        previews = build_public_document_items(normalized_docs)
        sections[key] = build_document_live_output(
            title=title,
            summary=(
                labels.unavailable.format(source=source, error=error)
                if error
                else labels.summary.format(count=len(previews), source=source)
            ),
            documents=previews,
            status="failed" if error else "completed",
        )
    return sections
