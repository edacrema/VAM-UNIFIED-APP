"""Bounded `httpx`-based `FxFallbackPort` implementation for TradingEconomics FX."""

from __future__ import annotations

import math
import os
import re
import time
from collections.abc import Callable, Mapping
from datetime import date, datetime
from typing import Any

import httpx

TE_DEFAULT_BASE_URL = "https://api.tradingeconomics.com"
DEFAULT_TIMEOUT_SECONDS = 20.0

CURRENCY_SYMBOLS: dict[str, str] = {
    "SDG": "USDSDG:CUR",
    "MMK": "USDMMK:CUR",
    "YER": "USDYER:CUR",
    "SYP": "USDSYP:CUR",
    "AFN": "USDAFN:CUR",
    "ETB": "USDETB:CUR",
    "NGN": "USDNGN:CUR",
    "PKR": "USDPKR:CUR",
    "BDT": "USDBDT:CUR",
    "KES": "USDKES:CUR",
    "UGX": "USDUGX:CUR",
    "TZS": "USDTZS:CUR",
    "ZMW": "USDZMW:CUR",
    "MWK": "USDMWK:CUR",
    "HTG": "USDHTG:CUR",
    "CDF": "USDCDF:CUR",
    "SOS": "USDSOS:CUR",
    "SSP": "USDSSP:CUR",
}


def symbol_for_currency(currency_code: str) -> str:
    code = str(currency_code or "").strip().upper()
    return CURRENCY_SYMBOLS.get(code, f"USD{code}:CUR")


def _parse_date(value: Any) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None


def _redact_secret(message: str, api_key: str) -> str:
    redacted = str(message or "").strip()
    if api_key:
        redacted = redacted.replace(api_key, "<redacted>")
    redacted = re.sub(r"([?&]c=)[^&\s]+", r"\1<redacted>", redacted)
    if len(redacted) > 400:
        redacted = redacted[:397] + "..."
    return redacted


class TradingEconomicsFxAdapter:
    """Bounded `httpx` client fetching historical `USD{CODE}:CUR` FX close series."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        environment: Mapping[str, str] | None = None,
        base_url: str = TE_DEFAULT_BASE_URL,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._explicit_api_key = api_key
        self._environment = environment
        self._base_url = str(base_url or TE_DEFAULT_BASE_URL).rstrip("/")
        self._timeout_seconds = float(timeout_seconds)
        self._client = client
        self._transport = transport
        self._clock = clock

    def _resolve_api_key(self) -> str:
        if self._explicit_api_key is not None:
            return self._explicit_api_key.strip()
        env = os.environ if self._environment is None else self._environment
        return str(env.get("TE_API_KEY") or "").strip()

    def close(self) -> None:
        if self._client is not None:
            self._client.close()

    def fetch_historical_fx(
        self,
        currency_code: str,
        start_date: date | str,
        end_date: date | str,
        *,
        budget_deadline: float | None = None,
    ) -> dict[str, Any]:
        code = str(currency_code or "").strip().upper()
        symbol = symbol_for_currency(code)
        api_key = self._resolve_api_key()
        if not code or code == "USD":
            return {
                "available": False,
                "configured": bool(api_key),
                "symbol": symbol,
                "source": "TradingEconomics fallback",
                "rows": [],
                "error": "No non-USD currency pair requested.",
                "timed_out": False,
            }
        if not api_key:
            return {
                "available": False,
                "configured": False,
                "symbol": symbol,
                "source": "TradingEconomics fallback",
                "rows": [],
                "error": "TE_API_KEY is not configured for TradingEconomics fallback.",
                "timed_out": False,
            }

        start_bound = _parse_date(start_date)
        end_bound = _parse_date(end_date)
        if start_bound is None or end_bound is None or end_bound < start_bound:
            raise ValueError(
                f"Invalid FX historical window: {start_date!r} .. {end_date!r}"
            )

        timeout = self._timeout_seconds
        if budget_deadline is not None:
            remaining = float(budget_deadline) - self._clock()
            if remaining <= 0:
                return {
                    "available": False,
                    "configured": True,
                    "symbol": symbol,
                    "source": "TradingEconomics fallback",
                    "rows": [],
                    "error": "TradingEconomics FX request budget exhausted.",
                    "timed_out": True,
                }
            timeout = max(0.05, min(timeout, remaining))

        url = f"{self._base_url}/markets/historical/{symbol}"
        params = {
            "c": api_key,
            "d1": start_bound.isoformat(),
            "d2": end_bound.isoformat(),
            "f": "json",
        }
        try:
            response = self._perform_get(url, params=params, timeout=timeout)
            response.raise_for_status()
            payload = response.json()
        except httpx.TimeoutException as exc:
            return {
                "available": False,
                "configured": True,
                "symbol": symbol,
                "source": "TradingEconomics fallback",
                "rows": [],
                "error": _redact_secret(
                    f"TradingEconomics FX request timed out: {exc}", api_key
                ),
                "timed_out": True,
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "available": False,
                "configured": True,
                "symbol": symbol,
                "source": "TradingEconomics fallback",
                "rows": [],
                "error": _redact_secret(
                    f"TradingEconomics FX fallback failed: {exc}", api_key
                ),
                "timed_out": False,
            }

        if not isinstance(payload, list) or not payload:
            return {
                "available": False,
                "configured": True,
                "symbol": symbol,
                "source": "TradingEconomics fallback",
                "rows": [],
                "error": f"TradingEconomics returned no historical data for symbol '{symbol}'.",
                "timed_out": False,
            }

        by_date: dict[date, float] = {}
        for item in payload:
            if not isinstance(item, Mapping):
                continue
            row_date = _parse_date(item.get("Date") or item.get("DateTime"))
            raw_close = item.get("Close")
            try:
                close_val = float(raw_close) if raw_close is not None else float("nan")
            except (TypeError, ValueError):
                continue
            if row_date is None or not math.isfinite(close_val) or close_val <= 0:
                continue
            if row_date < start_bound or row_date > end_bound:
                continue
            by_date[row_date] = round(close_val, 6)

        if not by_date:
            return {
                "available": False,
                "configured": True,
                "symbol": symbol,
                "source": "TradingEconomics fallback",
                "rows": [],
                "error": f"TradingEconomics returned no usable Close rows for symbol '{symbol}'.",
                "timed_out": False,
            }

        rows = [
            {"date": dt.isoformat(), "close": by_date[dt]}
            for dt in sorted(by_date)
        ]
        return {
            "available": True,
            "configured": True,
            "symbol": symbol,
            "source": "TradingEconomics fallback",
            "rows": rows,
            "error": None,
            "timed_out": False,
        }

    def _perform_get(
        self, url: str, *, params: Mapping[str, str], timeout: float
    ) -> httpx.Response:
        req_timeout = httpx.Timeout(timeout)
        if self._client is not None:
            return self._client.get(url, params=params, timeout=req_timeout)
        with httpx.Client(transport=self._transport, timeout=req_timeout) as client:
            return client.get(url, params=params)
