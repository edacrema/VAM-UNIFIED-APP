from __future__ import annotations

import pytest
from pydantic import BaseModel

from app.services.market_monitor.features import (
    SECOND_BASKET_FEATURE_ENV,
    SecondBasketFeatureDisabled,
    market_monitor_second_basket_enabled,
    normalize_secondary_request,
    second_basket_feature_metadata,
)


class _BasketRequest(BaseModel):
    include_secondary_basket: bool = True
    secondary_basket_version_id: str | None = None
    use_mock_data: bool = False


def test_second_basket_flag_is_default_on_and_accepts_existing_false_values(monkeypatch):
    monkeypatch.delenv(SECOND_BASKET_FEATURE_ENV, raising=False)
    assert market_monitor_second_basket_enabled() is True
    assert second_basket_feature_metadata() == {"second_food_basket_enabled": True}
    for value in ("0", "false", "FALSE", " no ", "off"):
        monkeypatch.setenv(SECOND_BASKET_FEATURE_ENV, value)
        assert market_monitor_second_basket_enabled() is False
        assert second_basket_feature_metadata() == {"second_food_basket_enabled": False}
    monkeypatch.setenv(SECOND_BASKET_FEATURE_ENV, "unexpected")
    assert market_monitor_second_basket_enabled() is True


def test_disabled_generation_normalizes_omitted_fields_but_rejects_explicit_use(monkeypatch):
    monkeypatch.setenv(SECOND_BASKET_FEATURE_ENV, "false")
    omitted = _BasketRequest()
    assert normalize_secondary_request(omitted) == (False, None)

    explicit = _BasketRequest(include_secondary_basket=True)
    with pytest.raises(SecondBasketFeatureDisabled) as exc_info:
        normalize_secondary_request(explicit)
    assert exc_info.value.status_code == 503
    assert exc_info.value.to_dict()["code"] == "second_basket_disabled"

    explicit_id = _BasketRequest(secondary_basket_version_id="sec-v1")
    with pytest.raises(SecondBasketFeatureDisabled):
        normalize_secondary_request(explicit_id)

    excluded = _BasketRequest(
        include_secondary_basket=False,
        secondary_basket_version_id="stale-secondary",
    )
    assert normalize_secondary_request(excluded) == (False, "stale-secondary")

    mock = _BasketRequest(include_secondary_basket=True, use_mock_data=True)
    assert normalize_secondary_request(mock) == (False, None)


def test_enabled_generation_preserves_secondary_selection(monkeypatch):
    monkeypatch.delenv(SECOND_BASKET_FEATURE_ENV, raising=False)
    assert normalize_secondary_request(
        {"include_secondary_basket": True, "secondary_basket_version_id": " sec-v2 "}
    ) == (True, "sec-v2")
    assert normalize_secondary_request(
        {"include_secondary_basket": False, "secondary_basket_version_id": ""}
    ) == (False, None)
