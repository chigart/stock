import asyncio
from datetime import datetime, timedelta, timezone

import msgpack
import pytest
from prometheus_client import REGISTRY, generate_latest

from stock_market_platform.events import MarketEvent
from stock_market_platform.ingestion.pipeline import KafkaIngestionPipeline
from stock_market_platform.providers.alpaca.exceptions import AlpacaMessageError
from stock_market_platform.providers.alpaca.handlers import AlpacaMessageHandlers
from stock_market_platform.providers.alpaca.mapper import (
    map_alpaca_message,
    map_unknown_alpaca_message,
)
from stock_market_platform.providers.alpaca.normalizer import (
    normalize_alpaca_message,
)
from stock_market_platform.providers.alpaca.raw import (
    RawProviderMessage,
    deserialize_raw_message,
    serialize_raw_message,
)

EVENT_TIME = "2026-01-02T15:30:00.123456Z"
RECEIVED_AT = datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc)


class FakePublisher:
    def __init__(self) -> None:
        self.operations: list[str] = []
        self.raw_records: list[tuple[str, bytes, bytes]] = []
        self.canonical_events: list[MarketEvent] = []
        self.raw_error: Exception | None = None
        self.canonical_error: Exception | None = None

    def publish_bytes_and_wait(
        self, topic: str, key: bytes, value: bytes, timeout: float = 10
    ) -> None:
        assert timeout == 10
        self.operations.append("raw")
        self.raw_records.append((topic, key, value))
        if self.raw_error is not None:
            raise self.raw_error

    def publish_and_wait(self, event: MarketEvent, timeout: float = 10) -> None:
        assert timeout == 10
        self.operations.append("canonical")
        self.canonical_events.append(event)
        if self.canonical_error is not None:
            raise self.canonical_error


def _trade() -> RawProviderMessage:
    return map_alpaca_message(
        {
            "T": "t",
            "S": "AAPL",
            "t": EVENT_TIME,
            "i": 123,
            "x": "D",
            "p": 10.25,
            "s": 2,
            "extension": {"kept": True},
        },
        handler_kind="trade",
        feed="iex",
        received_at=RECEIVED_AT,
    )


def _pipeline(
    publisher: FakePublisher,
    normalize=normalize_alpaca_message,
) -> KafkaIngestionPipeline[RawProviderMessage]:
    return KafkaIngestionPipeline(
        publisher,
        raw_topic="market.raw.alpaca",
        serialize_raw=serialize_raw_message,
        normalize=normalize,
    )


def test_ingestion_publishes_raw_before_canonical_and_preserves_envelope() -> None:
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)

    assert asyncio.run(pipeline.ingest(_trade())) is None

    assert publisher.operations == ["raw", "canonical"]
    topic, key, value = publisher.raw_records[0]
    assert topic == "market.raw.alpaca"
    assert key == b"AAPL"
    assert b'"extension":{"kept":true}' in value
    assert len(publisher.canonical_events) == 1
    assert publisher.canonical_events[0].event_type == "trade"
    assert pipeline.statistics.raw_published == 1
    assert pipeline.statistics.normalized_published == 1
    assert pipeline.statistics.received_by_type == {"trade": 1}
    metrics = generate_latest(REGISTRY).decode()
    assert 'stock_ingestion_messages_total{message_type="trade",outcome="received"}' in metrics
    assert (
        'stock_ingestion_messages_total{message_type="trade",'
        'outcome="normalized_published"}'
    ) in metrics


def test_test_stream_records_are_marked_raw_only() -> None:
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)
    test_message = _trade().model_copy(update={"stream_mode": "test"})

    asyncio.run(pipeline.ingest(test_message))

    assert publisher.operations == ["raw"]
    stored_message = deserialize_raw_message(publisher.raw_records[0][2])
    assert stored_message.stream_mode == "test"
    assert publisher.canonical_events == []


def test_msgpack_timestamps_are_serializable_in_raw_records() -> None:
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)
    timestamp = msgpack.unpackb(
        msgpack.packb(msgpack.Timestamp(1767367800, 123456789))
    )
    message = map_alpaca_message(
        {
            "T": "t",
            "S": "AAPL",
            "t": timestamp,
            "i": 123,
            "x": "D",
            "p": 10.25,
            "s": 2,
            "extension": {"provider_timestamp": timestamp},
        },
        handler_kind="trade",
        feed="iex",
        received_at=RECEIVED_AT,
    )

    asyncio.run(pipeline.ingest(message))

    stored_message = deserialize_raw_message(publisher.raw_records[0][2])
    assert stored_message.provider_event_time == timestamp.to_datetime()
    assert stored_message.payload["t"] == "2026-01-02T15:30:00.123456789Z"
    assert stored_message.payload["extension"] == {
        "provider_timestamp": "2026-01-02T15:30:00.123456789Z"
    }
    assert publisher.operations == ["raw", "canonical"]


def test_pipeline_can_be_used_directly_as_alpaca_message_sink() -> None:
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)
    failures: list[Exception] = []
    handlers = AlpacaMessageHandlers(
        "iex", pipeline.ingest, failures.append, clock=lambda: RECEIVED_AT
    )

    asyncio.run(
        handlers.on_trade(
            {
                "T": "t",
                "S": "AAPL",
                "t": EVENT_TIME,
                "i": 123,
                "x": "D",
                "p": 10.25,
                "s": 2,
            }
        )
    )

    assert publisher.operations == ["raw", "canonical"]
    assert failures == []


def test_raw_delivery_failure_prevents_normalization_and_canonical_publish() -> None:
    publisher = FakePublisher()
    publisher.raw_error = RuntimeError("raw delivery failed")
    normalized: list[RawProviderMessage] = []

    def normalize(message: RawProviderMessage) -> MarketEvent | None:
        normalized.append(message)
        return normalize_alpaca_message(message)

    pipeline = _pipeline(publisher, normalize)

    with pytest.raises(RuntimeError, match="raw delivery failed"):
        asyncio.run(pipeline.ingest(_trade()))

    assert normalized == []
    assert publisher.operations == ["raw"]
    assert publisher.canonical_events == []
    assert pipeline.statistics.producer_errors == 1


def test_normalization_failure_leaves_raw_record_and_skips_canonical_publish() -> None:
    publisher = FakePublisher()

    def normalize(_: RawProviderMessage) -> MarketEvent | None:
        raise AlpacaMessageError("invalid event")

    pipeline = _pipeline(publisher, normalize)

    with pytest.raises(AlpacaMessageError, match="invalid event"):
        asyncio.run(pipeline.ingest(_trade()))

    assert publisher.operations == ["raw"]
    assert pipeline.statistics.raw_published == 1
    assert pipeline.statistics.normalization_errors == 1
    assert publisher.canonical_events == []


def test_canonical_delivery_failure_is_reported_after_raw_delivery() -> None:
    publisher = FakePublisher()
    publisher.canonical_error = RuntimeError("canonical delivery failed")
    pipeline = _pipeline(publisher)

    with pytest.raises(RuntimeError, match="canonical delivery failed"):
        asyncio.run(pipeline.ingest(_trade()))

    assert publisher.operations == ["raw", "canonical"]
    assert pipeline.statistics.raw_published == 1
    assert pipeline.statistics.normalized_published == 0
    assert pipeline.statistics.producer_errors == 1


@pytest.mark.parametrize(
    ("kind", "payload", "message_type"),
    [
        (
            "updated_bar",
            {
                "T": "u",
                "S": "AAPL",
                "t": EVENT_TIME,
                "o": 10,
                "h": 12,
                "l": 9,
                "c": 11,
                "v": 20,
            },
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
    ],
)
def test_raw_only_provider_events_are_counted(
    kind: str, payload: dict[str, object], message_type: str
) -> None:
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)
    message = map_alpaca_message(
        payload,
        handler_kind=kind,  # type: ignore[arg-type]
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert asyncio.run(pipeline.ingest(message)) is None
    assert publisher.operations == ["raw"]
    assert pipeline.statistics.received_by_type == {message_type: 1}
    assert pipeline.statistics.raw_only_by_type == {message_type: 1}
    if kind == "updated_bar":
        assert pipeline.statistics.received_updates == 1
    elif kind == "trade_correction":
        assert pipeline.statistics.received_corrections == 1
    else:
        assert pipeline.statistics.received_cancellations == 1


def test_unknown_market_message_is_preserved_and_counted_without_normalization() -> (
    None
):
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)
    message = map_unknown_alpaca_message(
        {"T": "future", "S": "AAPL", "t": EVENT_TIME, "extension": "kept"},
        feed="iex",
        received_at=RECEIVED_AT,
    )

    assert asyncio.run(pipeline.ingest(message)) is None
    assert publisher.operations == ["raw"]
    assert pipeline.statistics.received_by_type == {"unknown:future": 1}
    assert pipeline.statistics.raw_only_by_type == {"unknown:future": 1}


def test_pipeline_tracks_latency_and_reconnection_gap() -> None:
    publisher = FakePublisher()
    pipeline = _pipeline(publisher)
    disconnected_at = datetime(2026, 1, 2, 15, 31, tzinfo=timezone.utc)
    reconnected_at = datetime(2026, 1, 2, 15, 31, 3, tzinfo=timezone.utc)
    pipeline.record_disconnect(disconnected_at)
    pipeline.record_reconnect_attempt(disconnected_at + timedelta(seconds=1))
    pipeline.record_reconnected(reconnected_at)

    asyncio.run(pipeline.ingest(_trade()))

    statistics = pipeline.statistics
    assert statistics.received_trades == 1
    assert statistics.last_event_time == datetime(
        2026, 1, 2, 15, 30, 0, 123456, tzinfo=timezone.utc
    )
    assert statistics.last_received_at == RECEIVED_AT
    assert statistics.last_ingestion_latency == timedelta(microseconds=876544)
    assert statistics.disconnect_time == disconnected_at
    assert statistics.reconnection_time == reconnected_at
    assert statistics.interruption_duration == timedelta(seconds=3)
    assert statistics.reconnects == 1
