"""Retained MFI source topics, query order and bounded selection policy."""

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
QUERY_POLICY_VERSION = "retained-mfi-v1"
SOURCE_POLICY = SearchPolicy(
    reliefweb_query=lucene([*ECONOMY[:8], "livelihood*", *ECONOMY[9:], *TOPICS]),
    seerist_queries=((*ECONOMY, *TOPICS), FOCUS, ()),
    maximum_records=RETAINED_LIMIT,
    limit_error="MFI retained provider limit is 8",
    user_agent="MFI-Drafter/2.0",
)
