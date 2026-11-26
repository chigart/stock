import asyncio
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock

import msgpack
import pytest
from alpaca.data.live import StockDataStream

from stock_market_platform.providers.alpaca.client import (
    AlpacaClient,
    _ManagedStockDataStream,
)
from stock_market_platform.providers.alpaca.config import AlpacaSettings
from stock_market_platform.providers.alpaca.exceptions import (
    AlpacaAuthenticationError,
    AlpacaConnectionError,
    AlpacaFeedError,
    AlpacaIngestionError,
    AlpacaMessageError,
    AlpacaSubscriptionError,
)
from stock_market_platform.providers.alpaca.handlers import AlpacaMessageHandlers
from stock_market_platform.providers.alpaca.mapper import (
    AlpacaHandlerKind,
    AlpacaProviderMessage,
    map_alpaca_message,
)

EVENT_TIME = "2026-01-02T15:30:00.123456Z"
RECEIVED_AT = datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc)


def _settings() -> AlpacaSettings:
    return AlpacaSettings(api_key="test-key", secret_key="test-secret")


@pytest.mark.parametrize(
    ("handler_kind", "payload", "message_type"),
    [
        (
            "trade",
            {"T": "t", "S": "AAPL", "t": EVENT_TIME, "i": 1, "x": "D", "p": 10, "s": 2},
            "trade",
        ),
        (
            "quote",
            {
                "T": "q",
                "S": "AAPL",
                "t": EVENT_TIME,
                "bx": "D",
                "bp": 10,
                "bs": 2,
                "ax": "D",
                "ap": 11,
                "as": 3,
            },
            "quote",
        ),
        (
            "minute_bar",
            {"T": "b", "S": "AAPL", "t": EVENT_TIME, "o": 10, "h": 12, "l": 9, "c": 11, "v": 20},
            "minute_bar",
        ),
        (
            "updated_bar",
            {"T": "u", "S": "AAPL", "t": EVENT_TIME, "o": 10, "h": 12, "l": 9, "c": 11, "v": 20},
            "updated_bar",
        ),
        (
            "trade_correction",
            {"T": "c", "S": "AAPL", "t": EVENT_TIME, "oi": 1, "ci": 2},
            "trade_correction",
        ),
        (
            "trade_cancel",
            {"T": "x", "S": "AAPL", "t": EVENT_TIME, "i": 1, "a": "C"},
            "trade_cancellation",
        ),
        (
            "trade_cancel",
            {"T": "x", "S": "AAPL", "t": EVENT_TIME, "i": 1, "a": "E"},
            "trade_cancel_error",
        ),
    ],
)
def test_mapper_preserves_provider_fields_and_separates_receipt_time(
    handler_kind: AlpacaHandlerKind,
    payload: dict[str, object],
    message_type: str,
) -> None:
    message = map_alpaca_message(
        payload,
        handler_kind=handler_kind,
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert message.provider == "alpaca"
    assert message.feed == "iex"
    assert message.message_type == message_type
    assert message.symbol == "AAPL"
    assert message.provider_event_time == datetime.fromisoformat(EVENT_TIME.replace("Z", "+00:00"))
    assert message.received_at == RECEIVED_AT
    assert message.payload == payload
    assert message.payload is not payload


def test_mapper_rejects_mismatched_or_incomplete_provider_messages() -> None:
    with pytest.raises(AlpacaMessageError, match="Expected Alpaca trade"):
        map_alpaca_message(
            {"T": "q"},
            handler_kind="trade",
            feed="iex",
            received_at=RECEIVED_AT,
        )
    with pytest.raises(AlpacaMessageError, match="missing required fields"):
        map_alpaca_message(
            {"T": "t", "S": "AAPL", "t": EVENT_TIME},
            handler_kind="trade",
            feed="iex",
            received_at=RECEIVED_AT,
        )
    with pytest.raises(AlpacaMessageError, match="valid timestamp"):
        map_alpaca_message(
            {"T": "t", "S": "AAPL", "t": "not-a-time", "i": 1, "x": "D", "p": 10, "s": 2},
            handler_kind="trade",
            feed="iex",
            received_at=RECEIVED_AT,
        )


def test_mapper_accepts_msgpack_datetime_timestamps() -> None:
    event_time = datetime(2026, 1, 2, 15, 30, tzinfo=timezone.utc)
    message = map_alpaca_message(
        {
            "T": "t",
            "S": "AAPL",
            "t": event_time,
            "i": 1,
            "x": "D",
            "p": 10,
            "s": 2,
        },
        handler_kind="trade",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert message.provider_event_time == event_time
    assert message.payload["t"] == event_time


def test_mapper_accepts_msgpack_timestamp_extension() -> None:
    timestamp = msgpack.unpackb(
        msgpack.packb(msgpack.Timestamp(1767367800, 123456789))
    )
    message = map_alpaca_message(
        {
            "T": "t",
            "S": "AAPL",
            "t": timestamp,
            "i": 1,
            "x": "D",
            "p": 10,
            "s": 2,
        },
        handler_kind="trade",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert message.provider_event_time == timestamp.to_datetime()
    assert message.payload["t"] == timestamp


def test_mapper_rejects_naive_datetime_timestamps() -> None:
    with pytest.raises(AlpacaMessageError, match="must include a timezone"):
        map_alpaca_message(
            {
                "T": "t",
                "S": "AAPL",
                "t": datetime(2026, 1, 2, 15, 30),
                "i": 1,
                "x": "D",
                "p": 10,
                "s": 2,
            },
            handler_kind="trade",
            feed="iex",
            received_at=RECEIVED_AT,
        )


def test_handlers_forward_valid_messages_and_fail_closed_on_invalid_data() -> None:
    forwarded: list[AlpacaProviderMessage] = []
    failures: list[Exception] = []

    async def sink(message: AlpacaProviderMessage) -> None:
        forwarded.append(message)

    handlers = AlpacaMessageHandlers(
        "iex", sink, failures.append, clock=lambda: RECEIVED_AT
    )
    trade = {
        "T": "t",
        "S": "AAPL",
        "t": EVENT_TIME,
        "i": 1,
        "x": "D",
        "p": 10,
        "s": 2,
        "provider_extension": "kept",
    }

    asyncio.run(handlers.on_trade(trade))
    asyncio.run(handlers.on_trade({"T": "t", "S": "AAPL"}))

    assert len(forwarded) == 1
    assert forwarded[0].payload["provider_extension"] == "kept"
    assert len(failures) == 1
    assert isinstance(failures[0], AlpacaMessageError)


def test_handler_failure_is_reported_to_the_stream() -> None:
    failures: list[Exception] = []

    async def fail_sink(_message: AlpacaProviderMessage) -> None:
        assert isinstance(_message, AlpacaProviderMessage)
        raise OSError("downstream unavailable")

    handlers = AlpacaMessageHandlers(
        "iex", fail_sink, failures.append, clock=lambda: RECEIVED_AT
    )
    trade = {
        "T": "t",
        "S": "AAPL",
        "t": EVENT_TIME,
        "i": 1,
        "x": "D",
        "p": 10,
        "s": 2,
    }

    asyncio.run(handlers.on_trade(trade))

    assert len(failures) == 1
    assert isinstance(failures[0], AlpacaIngestionError)
    assert "downstream unavailable" in str(failures[0])


def test_client_reports_message_validation_errors() -> None:
    errors: list[AlpacaMessageError] = []

    async def sink(_message: AlpacaProviderMessage) -> None:
        raise AssertionError("Invalid input must not reach the sink")

    client = AlpacaClient(
        _settings(),
        sink,
        on_validation_error=errors.append,
    )

    asyncio.run(client._handlers.on_trade({"T": "t", "S": "AAPL"}))

    assert len(errors) == 1
    assert isinstance(errors[0], AlpacaMessageError)


def test_client_subscribes_all_channels_on_one_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeStream:
        def __init__(self, settings: AlpacaSettings, **_kwargs: object) -> None:
            assert settings.api_key == "test-key"
            self.calls: list[tuple[str, tuple[Any, ...]]] = []
            streams.append(self)

        def subscribe_trades(self, handler: object, *symbols: str) -> None:
            self.calls.append(("trades", (handler, *symbols)))

        def subscribe_quotes(self, handler: object, *symbols: str) -> None:
            self.calls.append(("quotes", (handler, *symbols)))

        def subscribe_bars(self, handler: object, *symbols: str) -> None:
            self.calls.append(("bars", (handler, *symbols)))

        def subscribe_updated_bars(self, handler: object, *symbols: str) -> None:
            self.calls.append(("updatedBars", (handler, *symbols)))

        def register_trade_corrections(self, handler: object) -> None:
            self.calls.append(("corrections", (handler,)))

        def register_trade_cancels(self, handler: object) -> None:
            self.calls.append(("cancelErrors", (handler,)))

        def run(self) -> None:
            self.calls.append(("run", ()))

        def set_unknown_message_handler(self, handler: object) -> None:
            self.unknown_handler = handler

        def stop(self) -> None:
            self.calls.append(("stop", ()))

        def fail(self, error: Exception) -> None:
            self.calls.append(("fail", (type(error).__name__,)))

    streams: list[FakeStream] = []

    monkeypatch.setattr(
        "stock_market_platform.providers.alpaca.client._ManagedStockDataStream",
        FakeStream,
    )
    async def sink(_message: AlpacaProviderMessage) -> None:
        assert isinstance(_message, AlpacaProviderMessage)

    settings = _settings().model_copy(
        update={"symbols": ("AAPL", "MSFT")}
    )
    client = AlpacaClient(settings, sink)

    client.run()
    client.stop()

    assert [name for name, _ in streams[0].calls] == [
        "trades",
        "quotes",
        "bars",
        "updatedBars",
        "corrections",
        "cancelErrors",
        "run",
        "stop",
    ]
    assert streams[0].calls[0][1][1:] == ("AAPL", "MSFT")

    test_settings = AlpacaSettings(
        api_key="test-key",
        secret_key="test-secret",
        symbols=("FAKEPACA",),
        stream_mode="test",
    )
    AlpacaClient(test_settings, sink)

    assert [name for name, _ in streams[1].calls] == [
        "trades",
        "quotes",
        "bars",
    ]


def test_client_subscribes_only_selected_channels() -> None:
    client = AlpacaClient(
        _settings().model_copy(update={"channels": ("quotes",)}),
        AsyncMock(),
    )

    assert client._stream._expected_subscriptions == {
        "trades": set(),
        "quotes": {"AAPL", "MSFT", "NVDA"},
        "bars": set(),
        "updatedBars": set(),
        "corrections": set(),
        "cancelErrors": set(),
    }


def test_unknown_market_messages_are_forwarded_to_ingestion() -> None:
    forwarded: list[AlpacaProviderMessage] = []

    async def sink(message: AlpacaProviderMessage) -> None:
        forwarded.append(message)

    client = AlpacaClient(_settings(), sink, clock=lambda: RECEIVED_AT)
    asyncio.run(
        client._stream._dispatch(
            {
                "T": "future",
                "S": "AAPL",
                "t": msgpack.unpackb(
                    msgpack.packb(
                        datetime.fromisoformat(EVENT_TIME.replace("Z", "+00:00")),
                        datetime=True,
                    )
                ),
                "future_field": "preserved",
            }
        )
    )

    assert len(forwarded) == 1
    assert forwarded[0].message_type == "unknown:future"
    assert forwarded[0].payload["future_field"] == "preserved"
    assert client._stream.provider_failure is None


def test_unrecognized_control_messages_are_logged_without_raw_ingestion(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stream = _ManagedStockDataStream(_settings())

    with caplog.at_level("WARNING"):
        asyncio.run(stream._dispatch({"T": "future-control", "msg": "control"}))

    assert "unrecognized Alpaca WebSocket control message" in caplog.text
    assert stream.provider_failure is None


@pytest.mark.parametrize(
    ("code", "error_type"),
    [
        (405, AlpacaSubscriptionError),
        (406, AlpacaConnectionError),
        (409, AlpacaFeedError),
    ],
)
def test_stream_control_errors_are_classified_and_stop_the_stream(
    code: int, error_type: type[Exception]
) -> None:
    stream = _ManagedStockDataStream(_settings())

    asyncio.run(
        stream._dispatch({"T": "error", "code": code, "msg": "provider error"})
    )

    assert isinstance(stream.provider_failure, error_type)


def test_stream_uses_raw_data_and_stock_feed_endpoint() -> None:
    stream = _ManagedStockDataStream(_settings())

    assert stream._raw_data
    assert stream._endpoint.endswith("/v2/iex")
    assert stream._websocket_params == {"open_timeout": 10}


def test_test_stream_uses_documented_alpaca_test_endpoint() -> None:
    settings = AlpacaSettings(
        api_key="test-key",
        secret_key="test-secret",
        symbols=("FAKEPACA",),
        stream_mode="test",
    )

    stream = _ManagedStockDataStream(settings)

    assert stream._endpoint == "wss://stream.data.alpaca.markets/v2/test"


def test_stream_accepts_complete_subscription_acknowledgement() -> None:
    stream = _ManagedStockDataStream(_settings())
    symbols = ["AAPL", "MSFT", "NVDA"]

    asyncio.run(
        stream._dispatch(
            {
                "T": "subscription",
                "trades": symbols,
                "quotes": symbols,
                "bars": symbols,
                "updatedBars": symbols,
                "corrections": symbols,
                "cancelErrors": symbols,
            }
        )
    )

    assert stream.provider_failure is None


def test_test_stream_accepts_ack_without_live_only_channels() -> None:
    settings = AlpacaSettings(
        api_key="test-key",
        secret_key="test-secret",
        symbols=("FAKEPACA",),
        stream_mode="test",
    )
    stream = _ManagedStockDataStream(settings)

    asyncio.run(
        stream._dispatch(
            {
                "T": "subscription",
                "trades": ["FAKEPACA"],
                "quotes": ["FAKEPACA"],
                "bars": ["FAKEPACA"],
            }
        )
    )

    assert stream.provider_failure is None


def test_live_stream_fails_when_requested_channel_is_missing() -> None:
    settings = AlpacaSettings(
        api_key="test-key",
        secret_key="test-secret",
        symbols=("AAPL",),
    )
    stream = _ManagedStockDataStream(settings)

    asyncio.run(
        stream._dispatch(
            {
                "T": "subscription",
                "quotes": ["AAPL"],
                "bars": ["AAPL"],
                "updatedBars": ["AAPL"],
                "corrections": ["AAPL"],
                "cancelErrors": ["AAPL"],
            }
        )
    )

    assert isinstance(stream.provider_failure, AlpacaSubscriptionError)
    assert "omitted subscription channel trades" in str(stream.provider_failure)


def test_stream_classifies_rejected_connection_handshake(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def reject_connection(_self: StockDataStream) -> None:
        assert isinstance(_self, StockDataStream)
        raise ValueError("connected message not received")

    monkeypatch.setattr(StockDataStream, "_connect", reject_connection)
    stream = _ManagedStockDataStream(_settings())

    with pytest.raises(ValueError, match="connected message not received"):
        asyncio.run(stream._connect())

    assert isinstance(stream.provider_failure, AlpacaConnectionError)


def test_stream_rejects_subscription_acknowledgements_that_omit_symbols() -> None:
    settings = _settings().model_copy(update={"symbols": ("AAPL",)})
    stream = _ManagedStockDataStream(settings)
    acknowledgement = {
        "T": "subscription",
        "trades": ["AAPL"],
        "quotes": ["AAPL"],
        "bars": ["AAPL"],
        "updatedBars": ["AAPL"],
        "corrections": ["AAPL"],
        "cancelErrors": [],
    }

    asyncio.run(stream._dispatch(acknowledgement))

    assert isinstance(stream.provider_failure, AlpacaSubscriptionError)
    assert "cancelErrors" in str(stream.provider_failure)


def test_stream_classifies_authentication_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        StockDataStream,
        "_auth",
        AsyncMock(side_effect=ValueError("auth failed")),
    )
    stream = _ManagedStockDataStream(_settings())

    with pytest.raises(ValueError, match="auth failed"):
        asyncio.run(stream._auth())

    assert isinstance(stream.provider_failure, AlpacaAuthenticationError)


def test_stream_reports_disconnect_and_sdk_reconnection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    async def connect(_self: StockDataStream) -> None:
        return None

    async def authenticate(_self: StockDataStream) -> None:
        return None

    async def close(_self: StockDataStream) -> None:
        return None

    monkeypatch.setattr(StockDataStream, "_connect", connect)
    monkeypatch.setattr(StockDataStream, "_auth", authenticate)
    monkeypatch.setattr(StockDataStream, "close", close)
    stream = _ManagedStockDataStream(
        _settings(),
        clock=lambda: RECEIVED_AT,
        on_disconnect=lambda _time: events.append("disconnected"),
        on_reconnect_attempt=lambda _time: events.append("reconnect_attempt"),
        on_reconnected=lambda _time: events.append("reconnected"),
    )

    asyncio.run(stream._connect())
    asyncio.run(stream._auth())
    asyncio.run(stream.close())
    asyncio.run(stream._connect())
    asyncio.run(stream._auth())

    assert events == ["disconnected", "reconnect_attempt", "reconnected"]
