"""Seerist v2 and ReliefWeb clients: the context documents of the Market Monitor reports.

They read SEERIST_API_KEY and RELIEFWEB_APPNAME from the environment, which the entry points load.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

import requests

from app.shared.context.articles.models import (
    known_date,
    plain,
    reliefweb_source_label,
    safe_url,
    seerist_content_url,
    seerist_source_label,
)
from app.shared.countries import resolve_country

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SeeristCountryContext:
    """Provider-specific country resolution without changing report identity."""

    canonical_country: Optional[str]
    canonical_iso3: Optional[str]
    query_country: Optional[str]
    query_iso3: Optional[str]
    aoi_id: Optional[str]
    override_code: Optional[str] = None
    error: Optional[str] = None


class SeeristRetriever:
    BASE_URL = "https://api.platform.seerist.com/content/analysis/search"
    MAX_RETRIES = 3
    REQUEST_DELAY = 0.5
    DEFAULT_PAGE_SIZE = 50
    DEFAULT_MAX_CONTENT_CHARS = 12_000
    DEFAULT_ECON_TERMS: Sequence[str] = (
        "market",
        "prices",
        "food prices",
        "food price",
        "inflation",
        "currency",
        "exchange rate",
        "trade",
        "livelihood",
        "fuel price",
        "wage",
    )
    ISO3_TO_AOI_ID: Dict[str, str] = {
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
    COUNTRY_OVERRIDES: Dict[str, tuple[str, str, str, str]] = {
        "Gaza Strip": (
            "Palestine, State of",
            "PSE",
            "PS",
            "gaza_to_palestine_aoi",
        )
    }
    UNMAPPED_CANONICAL_COUNTRIES = {"West Bank"}

    def __init__(
        self,
        verbose: bool = False,
        api_key: Optional[str] = None,
        session: Optional[requests.Session] = None,
    ):
        self.verbose = verbose
        self.api_key = (
            api_key if api_key is not None else os.getenv("SEERIST_API_KEY") or ""
        ).strip()
        self.session = session or requests.Session()
        self.last_request_time = 0.0
        self.last_trace: Dict[str, Any] = {}

    def _enforce_rate_limit(self) -> None:
        elapsed = time.time() - self.last_request_time
        if elapsed < self.REQUEST_DELAY:
            time.sleep(self.REQUEST_DELAY - elapsed)
        self.last_request_time = time.time()

    @staticmethod
    def _format_datetime(date_str: str, *, end_of_day: bool = False) -> str:
        raw = (date_str or "").strip()
        if not raw:
            raise ValueError("date_str is required")
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            if len(raw) <= 10:
                dt = dt.replace(
                    hour=23 if end_of_day else 0,
                    minute=59 if end_of_day else 0,
                    second=59 if end_of_day else 0,
                    microsecond=999000 if end_of_day else 0,
                )
        except ValueError:
            dt = datetime.strptime(raw[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
            dt = dt.replace(
                hour=23 if end_of_day else 0,
                minute=59 if end_of_day else 0,
                second=59 if end_of_day else 0,
                microsecond=999000 if end_of_day else 0,
            )
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    @classmethod
    def build_keyword_or_query(cls, terms: Sequence[str]) -> str:
        unique_terms: List[str] = []
        seen = set()
        for term in terms:
            cleaned = re.sub(r"\s+", " ", str(term or "").strip()).replace('"', "")
            if not cleaned or cleaned.casefold() in seen:
                continue
            seen.add(cleaned.casefold())
            unique_terms.append(f'"{cleaned}"')
        return " ".join(unique_terms)

    @classmethod
    def build_lucene_or_query(cls, terms: Sequence[str]) -> str:
        """Retained alias returning Seerist v2 OR keyword expressions."""
        return cls.build_keyword_or_query(terms)

    def _resolve_country_context(self, country: str) -> SeeristCountryContext:
        try:
            canonical_country, iso3 = resolve_country(country)
        except ValueError as exc:
            return SeeristCountryContext(
                canonical_country=None,
                canonical_iso3=None,
                query_country=None,
                query_iso3=None,
                aoi_id=None,
                error=str(exc),
            )

        override = self.COUNTRY_OVERRIDES.get(canonical_country)
        if override is not None:
            query_country, query_iso3, aoi_id, override_code = override
            return SeeristCountryContext(
                canonical_country=canonical_country,
                canonical_iso3=iso3,
                query_country=query_country,
                query_iso3=query_iso3,
                aoi_id=aoi_id,
                override_code=override_code,
            )

        if canonical_country in self.UNMAPPED_CANONICAL_COUNTRIES:
            return SeeristCountryContext(
                canonical_country=canonical_country,
                canonical_iso3=iso3,
                query_country=canonical_country,
                query_iso3=iso3,
                aoi_id=None,
                error=(
                    f"Country '{canonical_country}' does not have a Seerist "
                    "country code mapping."
                ),
            )

        aoi_id = self.ISO3_TO_AOI_ID.get(iso3)
        if not aoi_id:
            return SeeristCountryContext(
                canonical_country=canonical_country,
                canonical_iso3=iso3,
                query_country=canonical_country,
                query_iso3=iso3,
                aoi_id=None,
                error=(
                    f"Country '{canonical_country}' ({iso3}) does not have a "
                    "Seerist country code mapping."
                ),
            )
        return SeeristCountryContext(
            canonical_country=canonical_country,
            canonical_iso3=iso3,
            query_country=canonical_country,
            query_iso3=iso3,
            aoi_id=aoi_id,
        )

    @classmethod
    def _map_row_to_document(
        cls, row: Dict[str, Any], *, max_content_chars: Optional[int] = None
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(row, dict):
            return None
        if row.get("type") not in (None, "Analysis"):
            return None
        identity = str(row.get("id") or "").strip()
        title = plain(row.get("title"))
        if not identity or not title:
            return None
        limit_chars = max_content_chars or cls.DEFAULT_MAX_CONTENT_CHARS
        body_text = plain(row.get("body"))
        summary_text = plain(row.get("summary"))
        if body_text:
            raw_content = body_text
            content_kind = "body"
        elif summary_text:
            raw_content = summary_text
            content_kind = "summary"
        else:
            raw_content = ""
            content_kind = "none"
        content = raw_content[:limit_chars]
        published = known_date(row.get("publishedAt"))
        date_str = published.isoformat() if published else ""
        # Cited news links in row["sources"] are never the Seerist document URL.
        explicit_url = safe_url(row.get("url"))
        url = explicit_url or seerist_content_url(identity)
        return {
            "provider": "seerist",
            "provider_document_id": identity,
            "title": title,
            "url": url,
            "url_generated": explicit_url is None,
            "source": seerist_source_label(row.get("provider")),
            "published_date": date_str or None,
            "date": date_str,
            "content": content,
            "content_kind": content_kind,
            "quality": "full_text" if content else "metadata_only",
            "content_truncated": len(raw_content) > limit_chars,
        }

    def _query_documents(
        self,
        *,
        search_query: str,
        start_iso: str,
        end_iso: str,
        aoi_id: str,
        max_records: int,
    ) -> tuple[List[Dict[str, Any]], Dict[str, Any]]:
        per_page = min(max(int(max_records), 1), self.DEFAULT_PAGE_SIZE)
        query_trace: Dict[str, Any] = {
            "query": search_query,
            "country_code": aoi_id,
            "status_code": None,
            "max_records": max_records,
            "num_documents": 0,
            "total_available": None,
            "error": None,
        }
        params: Dict[str, Any] = {
            "format": "full",
            "page": 1,
            "perPage": per_page,
            "sortBy": "publishedAt",
            "sortOrder": "desc",
        }
        body_payload: Dict[str, Any] = {
            "locations": {"countries": [aoi_id]},
            "publishedAt": {
                "from": start_iso,
                "to": end_iso,
            },
        }
        q = (search_query or "").strip()
        if q:
            body_payload["keywords"] = q
            body_payload["keywordOperator"] = "OR"

        for attempt in range(self.MAX_RETRIES):
            try:
                response = self.session.post(
                    self.BASE_URL,
                    params=params,
                    json=body_payload,
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    timeout=30,
                )
                query_trace["status_code"] = response.status_code

                if response.status_code == 429 and attempt < self.MAX_RETRIES - 1:
                    time.sleep(2**attempt)
                    continue

                if response.status_code >= 400:
                    query_trace["error"] = f"HTTP {response.status_code}"
                    return [], query_trace

                try:
                    payload = response.json() if response.text.strip() else {}
                except Exception as exc:
                    query_trace["error"] = f"Failed to parse JSON response: {exc}"
                    return [], query_trace

                rows = payload.get("data", []) if isinstance(payload, dict) else []
                meta = payload.get("meta", {}) if isinstance(payload, dict) else {}
                if not isinstance(rows, list):
                    query_trace["error"] = "Malformed Seerist v2 response"
                    return [], query_trace
                query_trace["total_available"] = (
                    meta.get("total") if isinstance(meta, dict) else None
                )

                documents: List[Dict[str, Any]] = []
                for row in rows[:max_records]:
                    document = self._map_row_to_document(row)
                    if document is not None:
                        documents.append(document)

                query_trace["num_documents"] = len(documents)
                return documents, query_trace
            except requests.exceptions.RequestException as exc:
                if attempt < self.MAX_RETRIES - 1:
                    time.sleep((attempt + 1) * 2)
                    continue
                query_trace["error"] = type(exc).__name__
                return [], query_trace

        query_trace["error"] = "Seerist query failed"
        return [], query_trace

    def fetch(
        self,
        *,
        search_query: str,
        start_date: str,
        end_date: str,
        country: str,
        max_records: int = 50,
    ) -> List[Dict[str, Any]]:
        return self.fetch_batch(
            queries=[search_query],
            start_date=start_date,
            end_date=end_date,
            country=country,
            max_per_query=max_records,
        )

    def fetch_batch(
        self,
        *,
        queries: Sequence[str],
        start_date: str,
        end_date: str,
        country: str,
        max_per_query: int = 20,
    ) -> List[Dict[str, Any]]:
        started = time.time()
        country_context = self._resolve_country_context(country)
        unique_queries: List[str] = []
        seen_queries = set()
        for query in queries:
            normalized_query = str(query or "").strip()
            if normalized_query in seen_queries:
                continue
            seen_queries.add(normalized_query)
            unique_queries.append(normalized_query)

        trace: Dict[str, Any] = {
            "retriever": "Seerist",
            "country": country,
            "canonical_country": country_context.canonical_country,
            "country_iso3": country_context.canonical_iso3,
            "seerist_query_country": country_context.query_country,
            "seerist_query_iso3": country_context.query_iso3,
            "aoi_id": country_context.aoi_id,
            "country_override": country_context.override_code,
            "start_date": start_date,
            "end_date": end_date,
            "queries": unique_queries,
            "max_per_query": max_per_query,
            "num_documents": 0,
            "query_traces": [],
            "error": None,
            "duration_ms": None,
        }

        if not self.api_key:
            trace["error"] = "Missing SEERIST_API_KEY."
            trace["duration_ms"] = int((time.time() - started) * 1000)
            self.last_trace = trace
            if self.verbose:
                logger.info(json.dumps({"seerist_trace": trace}, ensure_ascii=False))
            return []

        if country_context.error:
            trace["error"] = country_context.error
            trace["duration_ms"] = int((time.time() - started) * 1000)
            self.last_trace = trace
            if self.verbose:
                logger.info(json.dumps({"seerist_trace": trace}, ensure_ascii=False))
            return []

        try:
            start_iso = self._format_datetime(start_date, end_of_day=False)
            end_iso = self._format_datetime(end_date, end_of_day=True)
        except ValueError as exc:
            trace["error"] = str(exc)
            trace["duration_ms"] = int((time.time() - started) * 1000)
            self.last_trace = trace
            if self.verbose:
                logger.info(json.dumps({"seerist_trace": trace}, ensure_ascii=False))
            return []

        all_documents: List[Dict[str, Any]] = []
        seen_ids = set()
        seen_materials = set()
        query_errors: List[str] = []

        for query in unique_queries:
            self._enforce_rate_limit()
            documents, query_trace = self._query_documents(
                search_query=query,
                start_iso=start_iso,
                end_iso=end_iso,
                aoi_id=country_context.aoi_id or "",
                max_records=max_per_query,
            )
            trace["query_traces"].append(query_trace)
            if query_trace.get("error"):
                query_errors.append(str(query_trace["error"]))
            for document in documents:
                doc_identity = str(document.get("provider_document_id") or "")
                content_text = str(document.get("content") or "").strip()
                material = (
                    hashlib.sha256(("text:" + content_text).encode("utf-8")).hexdigest()
                    if content_text
                    else None
                )
                if not doc_identity or doc_identity in seen_ids:
                    continue
                if material and material in seen_materials:
                    continue
                seen_ids.add(doc_identity)
                if material:
                    seen_materials.add(material)
                all_documents.append(document)

        trace["num_documents"] = len(all_documents)
        if not all_documents and query_errors:
            trace["error"] = "; ".join(dict.fromkeys(query_errors))
        trace["duration_ms"] = int((time.time() - started) * 1000)
        self.last_trace = trace
        if self.verbose:
            logger.info(json.dumps({"seerist_trace": trace}, ensure_ascii=False))
        return all_documents


class ReliefWebRetriever:
    BASE_URL = "https://api.reliefweb.int/v2/reports"
    DEFAULT_MAX_CONTENT_CHARS = 12_000
    DEFAULT_ECON_TERMS: Sequence[str] = (
        "market",
        "prices",
        "food prices",
        "food price",
        "inflation",
        "currency",
        "exchange rate",
        "trade",
        "livelihood*",
        "fuel price",
        "wage",
    )

    def __init__(self, verbose: bool = False, session: Optional[requests.Session] = None):
        self.verbose = verbose
        self.session = session or requests.Session()
        self.last_trace: Dict[str, Any] = {}

    @classmethod
    def build_economy_query(cls, extra_terms: Optional[Sequence[str]] = None) -> str:
        merged_terms = list(cls.DEFAULT_ECON_TERMS)
        if extra_terms:
            merged_terms.extend(list(extra_terms))

        cleaned: List[str] = []
        for t in merged_terms:
            t = (t or "").strip()
            if not t:
                continue
            safe = t.replace('"', '\\"')
            if re.search(r"\s", safe):
                cleaned.append(f'"{safe}"')
            else:
                cleaned.append(safe)

        if not cleaned:
            return ""
        if len(cleaned) == 1:
            return cleaned[0]
        return "(" + " OR ".join(cleaned) + ")"

    def fetch(
        self,
        country: str,
        start_date: str,
        end_date: str,
        max_records: int = 10,
        query: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        started = time.time()
        trace: Dict[str, Any] = {
            "retriever": "ReliefWeb",
            "country": country,
            "start_date": start_date,
            "end_date": end_date,
            "max_records": max_records,
            "status_code": None,
            "num_documents": 0,
            "error": None,
            "duration_ms": None,
        }

        appname = (os.getenv("RELIEFWEB_APPNAME") or "").strip()
        if not appname:
            trace["error"] = "Missing RELIEFWEB_APPNAME (ReliefWeb API requires appname in URL)"
            trace["duration_ms"] = int((time.time() - started) * 1000)
            self.last_trace = trace
            if self.verbose:
                logger.info(json.dumps({"reliefweb_trace": trace}, ensure_ascii=False))
            return []

        start_iso = f"{start_date[:10]}T00:00:00+00:00"
        end_iso = f"{end_date[:10]}T23:59:59+00:00"
        payload: Dict[str, Any] = {
            "filter": {
                "operator": "AND",
                "conditions": [
                    {"field": "country", "value": country},
                    {"field": "date.created", "value": {"from": start_iso, "to": end_iso}},
                ],
            },
            "limit": max_records,
            "fields": {
                "include": [
                    "title",
                    "url",
                    "source",
                    "date.created",
                    "date.original",
                    "body",
                ]
            },
            "sort": ["date.created:desc"],
        }
        q = (query or "").strip()
        if q:
            payload["query"] = {
                "value": q,
                "operator": "OR",
                "fields": ["title", "body"],
            }
        try:
            resp = self.session.post(
                self.BASE_URL,
                params={"appname": appname},
                json=payload,
                timeout=30,
                headers={"User-Agent": f"{appname} (python requests)"},
            )

            trace["status_code"] = resp.status_code

            if resp.status_code >= 400:
                trace["error"] = f"HTTP {resp.status_code}"
                trace["duration_ms"] = int((time.time() - started) * 1000)
                self.last_trace = trace
                if self.verbose:
                    logger.info(json.dumps({"reliefweb_trace": trace}, ensure_ascii=False))
                return []

            try:
                parsed = resp.json() if resp.text.strip() else {}
            except Exception as exc:
                trace["error"] = f"Failed to parse JSON response: {exc}"
                trace["duration_ms"] = int((time.time() - started) * 1000)
                self.last_trace = trace
                if self.verbose:
                    logger.info(json.dumps({"reliefweb_trace": trace}, ensure_ascii=False))
                return []

            data = parsed.get("data", []) if isinstance(parsed, dict) else []
            documents: List[Dict[str, Any]] = []
            for item in data:
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("id") or "").strip()
                fields = item.get("fields", {})
                if not isinstance(fields, dict):
                    continue
                title = plain(fields.get("title"))
                if not item_id or not title:
                    continue
                dates = fields.get("date") if isinstance(fields.get("date"), dict) else {}
                published = known_date(
                    dates.get("original")
                    or dates.get("created")
                    or fields.get("date.original")
                    or fields.get("date.created")
                )
                date_str = published.isoformat() if published else ""
                body_raw = fields.get("body", "")
                body_text = (
                    plain(body_raw)
                    if isinstance(body_raw, (str, dict)) or body_raw is None
                    else plain(json.dumps(body_raw, ensure_ascii=False))
                )
                content = body_text[: self.DEFAULT_MAX_CONTENT_CHARS]
                documents.append(
                    {
                        "provider": "reliefweb",
                        "provider_document_id": item_id,
                        "title": title,
                        "url": safe_url(fields.get("url")) or "",
                        "url_generated": False,
                        "source": reliefweb_source_label(fields.get("source")),
                        "published_date": date_str or None,
                        "date": date_str,
                        "content": content,
                        "content_kind": "body" if content else "none",
                        "quality": "full_text" if content else "metadata_only",
                        "content_truncated": len(body_text) > self.DEFAULT_MAX_CONTENT_CHARS,
                    }
                )

            trace["num_documents"] = len(documents)
            trace["duration_ms"] = int((time.time() - started) * 1000)
            self.last_trace = trace
            if self.verbose:
                logger.info(json.dumps({"reliefweb_trace": trace}, ensure_ascii=False))
            return documents
        except Exception as exc:
            trace["error"] = type(exc).__name__
            trace["duration_ms"] = int((time.time() - started) * 1000)
            self.last_trace = trace
            if self.verbose:
                logger.info(json.dumps({"reliefweb_trace": trace}, ensure_ascii=False))
            return []
