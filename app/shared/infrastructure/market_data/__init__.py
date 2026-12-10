"""Sanctioned non-platform-neutral market-data adapters (PriceCache, Baskets, FX fallback).

Inert on import: no database engines, HTTP clients, or filesystem directories are
initialized at module load time.
"""

from app.shared.infrastructure.market_data.basket_adapter import (
    BasketAdapterValidationError,
    SqlBasketStoreAdapter,
)
from app.shared.infrastructure.market_data.price_cache_adapter import (
    PriceCacheDataAdapter,
)
from app.shared.infrastructure.market_data.tradingeconomics_adapter import (
    TradingEconomicsFxAdapter,
)

__all__ = [
    "BasketAdapterValidationError",
    "PriceCacheDataAdapter",
    "SqlBasketStoreAdapter",
    "TradingEconomicsFxAdapter",
]
