"""Retained Market Bulletin external context search policy and deterministic 2-month retrieval window."""

from __future__ import annotations

import calendar
import re
from datetime import date, timedelta

from app.shared.context.articles.models import SearchPolicy, lucene

_TIME_PERIOD_RE = re.compile(r"^(?P<year>\d{4})-(?P<month>0[1-9]|1[0-2])$")

ECONOMY: tuple[str, ...] = (
    "food prices",
    "food price",
    "food basket",
    "cost of living",
    "prices",
    "inflation",
    "currency",
    "exchange rate",
    "fuel",
    "fuel price",
    "wage",
    "trade",
)
TOPICS: tuple[str, ...] = (
    "market",
    "supply",
    "shortage",
    "subsidy",
    "availability",
    "access",
    "food security",
)
FOCUS: tuple[str, ...] = (
    "food prices",
    "food basket",
    "inflation",
    "currency",
    "food security",
)

PROVIDERS: tuple[str, ...] = ("reliefweb", "seerist")
RETAINED_LIMIT = 8
QUERY_POLICY_VERSION = "retained-mb-v1"

SOURCE_POLICY = SearchPolicy(
    reliefweb_query=lucene([*ECONOMY, "livelihood*", *TOPICS]),
    seerist_queries=((*ECONOMY, *TOPICS), FOCUS, ()),
    maximum_records=RETAINED_LIMIT,
    limit_error="Market Bulletin retained provider limit is 8",
    user_agent="MarketBulletin-Drafter/2.0",
)


def retrieval_window_for_period(time_period: str) -> tuple[date, date]:
    """Compute the deterministic 2-month retrieval window `[prev_month_start, report_month_end]`.

    Matches legacy Market Monitor's `news_retrieval.py` 2-month window (`YYYY-MM` report
    month plus immediately preceding month) with zero wall-clock dependency.
    """
    cleaned = str(time_period or "").strip()
    match = _TIME_PERIOD_RE.fullmatch(cleaned)
    if not match:
        raise ValueError(f"Invalid Market Bulletin time_period {time_period!r}; expected YYYY-MM")
    year = int(match.group("year"))
    month = int(match.group("month"))
    report_month_start = date(year, month, 1)
    prev_month_start = (report_month_start - timedelta(days=1)).replace(day=1)
    _, last_day = calendar.monthrange(year, month)
    report_month_end = date(year, month, last_day)
    return prev_month_start, report_month_end
