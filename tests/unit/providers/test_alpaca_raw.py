import json
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import cast

import pytest

from stock_market_platform.providers.alpaca.exceptions import AlpacaMessageError
from stock_market_platform.providers.alpaca.mapper import map_alpaca_message
from stock_market_platform.providers.alpaca.raw import (
    RawProviderMessage,
    deserialize_raw_message,
    serialize_raw_message,
)

EVENT_TIME = "2026-01-02T15:30:00.123456Z"
RECEIVED_AT = datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc)


def test_raw_codec_preserves_provider_fields_and_json_numeric_types() -> None:
    payload: dict[str, object] = {
        "T": "t",
        "S": "aapl",
        "t": EVENT_TIME,
        "i": 123456,
        "x": "D",
        "p": 150.25,
        "s": 10,
        "provider_extension": {"sequence": 3, "flags": [1, 2]},
    }
    message = map_alpaca_message(
        payload,
        handler_kind="trade",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    encoded = serialize_raw_message(message)
    encoded_data = json.loads(encoded)
    decoded = deserialize_raw_message(encoded)

    assert encoded_data["payload"] == payload
    assert isinstance(encoded_data["payload"]["p"], float)
    assert isinstance(encoded_data["payload"]["i"], int)
    assert decoded == message
    assert decoded.payload["provider_extension"] == {"sequence": 3, "flags": [1, 2]}


def test_raw_codec_rejects_malformed_and_non_object_json() -> None:
    with pytest.raises(ValueError, match="Invalid raw provider message JSON"):
        deserialize_raw_message(b"{")
    with pytest.raises(ValueError, match="Invalid raw provider message JSON"):
        deserialize_raw_message(b'{"payload":{"price":NaN}}')
    with pytest.raises(ValueError, match="must be an object"):
        deserialize_raw_message(b"[]")


def test_raw_envelope_requires_timezone_aware_timestamps() -> None:
    with pytest.raises(ValueError):
        RawProviderMessage.model_validate(
            {
                "provider": "alpaca",
                "feed": "iex",
                "message_type": "trade",
                "symbol": "AAPL",
                "provider_event_time": "2026-01-02T15:30:00",
                "received_at": "2026-01-02T15:30:01Z",
                "payload": {"T": "t"},
            }
        )


def test_mapper_rejects_non_string_original_field_names() -> None:
    # Model malformed, untyped input so the runtime key validation is exercised.
    invalid_payload = cast(
        Mapping[str, object],
        {
            "T": "t",
            "S": "AAPL",
            "t": EVENT_TIME,
            "i": 1,
            "x": "D",
            "p": 10,
            "s": 2,
            7: "unexpected",
        },
    )

    with pytest.raises(AlpacaMessageError, match="non-string field name"):
        map_alpaca_message(
            invalid_payload,
            handler_kind="trade",
            feed="iex",
            received_at=RECEIVED_AT,
        )
