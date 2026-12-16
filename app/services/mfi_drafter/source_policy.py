"""Retained MFI source topics, query order and bounded selection policy."""

from datetime import date, timedelta

from app.shared.context.articles.models import SearchPolicy, lucene

ECONOMY = (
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
TOPICS = ("market functionality", "food security", "supply", "availability", "access")
FOCUS = ("market functionality", "market", "availability", "access", "food security")
PROVIDERS = ("reliefweb", "seerist")
RETAINED_LIMIT = 8
LOOKBACK_DAYS = 30
QUERY_POLICY_VERSION = "retained-mfi-v1"


def retrieval_window(start_date: str | date, end_date: str | date) -> tuple[str, str]:
    """Return the effective MFI context-retrieval window `[StartDate - 30 days, EndDate]` (MFI-6.4)."""
    start_dt = date.fromisoformat(start_date) if isinstance(start_date, str) else start_date
    end_dt = date.fromisoformat(end_date) if isinstance(end_date, str) else end_date
    return (start_dt - timedelta(days=LOOKBACK_DAYS)).isoformat(), end_dt.isoformat()
SOURCE_POLICY = SearchPolicy(
    reliefweb_query=lucene([*ECONOMY[:8], "livelihood*", *ECONOMY[9:], *TOPICS]),
    seerist_queries=((*ECONOMY, *TOPICS), FOCUS, ()),
    maximum_records=RETAINED_LIMIT,
    limit_error="MFI retained provider limit is 8",
    user_agent="MFI-Drafter/2.0",
)
