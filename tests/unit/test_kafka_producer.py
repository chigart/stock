from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import patch

import pytest
from confluent_kafka import KafkaError

from stock_market_platform.config import KafkaSettings
from stock_market_platform.events import (
    BarEvent,
    QuoteEvent,
    TradeEvent,
    deserialize_event,
)
from stock_market_platform.kafka.producer import KafkaDeliveryError, KafkaEventProducer

EVENT_TIME = datetime(2026, 1, 2, 15, 30, tzinfo=timezone.utc)


class FakeMessage:
    def __init__(self, topic: str, partition: int = 2, offset: int = 17) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


class FakeProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes, bytes, Any]] = []
        self.pending = 0
        self.auto_deliver_on_flush = False
        self.delivery_error: KafkaError | None = None
        self.buffer_full_attempts = 0

    def produce(
        self,
        topic: str,
        *,
        key: bytes,
        value: bytes,
        on_delivery: Any,
    ) -> None:
        if self.buffer_full_attempts:
            self.buffer_full_attempts -= 1
            raise BufferError("producer queue is full")
        self.messages.append((topic, key, value, on_delivery))

    def poll(self, timeout: float) -> int:
        assert timeout >= 0
        return 0

    def flush(self, timeout: float) -> int:
        assert timeout >= 0
        if self.auto_deliver_on_flush:
            for topic, _, _, callback in self.messages:
                callback(self.delivery_error, FakeMessage(topic))
        return self.pending


def _events() -> tuple[TradeEvent, QuoteEvent, BarEvent]:
    return (
        TradeEvent(
            event_time=EVENT_TIME,
            symbol=" aapl ",
            trade_id="trade-1",
            price=Decimal("100"),
            quantity=Decimal("2"),
            exchange="XNAS",
            currency="USD",
        ),
        QuoteEvent(
            event_time=EVENT_TIME,
            symbol="aapl",
            bid_price=Decimal("99"),
            ask_price=Decimal("101"),
            bid_size=Decimal("2"),
            ask_size=Decimal("3"),
            bid_exchange="XNAS",
            ask_exchange="XNYS",
            currency="USD",
        ),
        BarEvent(
            event_time=EVENT_TIME,
            symbol="AAPL",
            interval="1m",
            window_start=EVENT_TIME.replace(minute=29),
            window_end=EVENT_TIME,
            open=Decimal("100"),
            high=Decimal("102"),
            low=Decimal("98"),
            close=Decimal("101"),
            volume=Decimal("10"),
        ),
    )


def _make_producer() -> tuple[KafkaEventProducer, FakeProducer]:
    fake = FakeProducer()
    with patch("stock_market_platform.kafka.producer.Producer", return_value=fake):
        producer = KafkaEventProducer(KafkaSettings())
    return producer, fake


@pytest.mark.parametrize(
    ("event_index", "expected_topic"),
    [(0, "market.trades"), (1, "market.quotes"), (2, "market.bars")],
)
def test_publish_routes_serialized_events_with_normalized_symbol_keys(
    event_index: int, expected_topic: str
) -> None:
    producer, fake = _make_producer()
    event = _events()[event_index]

    producer.publish(event)

    topic, key, value, callback = fake.messages[0]
    assert topic == expected_topic
    assert key == b"AAPL"
    assert deserialize_event(value) == event
    assert callable(callback)


def test_unsupported_event_is_rejected_before_produce() -> None:
    producer, fake = _make_producer()

    with pytest.raises(ValueError, match="Unsupported market event type"):
        producer.publish(object())  # type: ignore[arg-type]

    assert fake.messages == []


def test_delivery_callback_tracks_success_and_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    producer, fake = _make_producer()
    producer.publish(_events()[0])
    producer.publish(_events()[1])
    success_callback = fake.messages[0][3]
    failure_callback = fake.messages[1][3]
    caplog.set_level("INFO")

    success_callback(None, FakeMessage("market.trades"))
    failure_callback(
        KafkaError(KafkaError._ALL_BROKERS_DOWN),
        FakeMessage("market.quotes"),
    )

    assert producer.delivery_summary.submitted == 2
    assert producer.delivery_summary.delivered == 1
    assert producer.delivery_summary.failed == 1
    assert "Kafka event delivered" in caplog.text
    assert "Kafka event delivery failed" in caplog.text


def test_flush_reports_messages_still_pending(caplog: pytest.LogCaptureFixture) -> None:
    producer, fake = _make_producer()
    fake.pending = 2

    assert producer.flush(timeout=1) == 2
    assert "flush left messages undelivered: 2" in caplog.text


def test_delivery_callback_identifies_event_ids() -> None:
    producer, fake = _make_producer()
    event = _events()[0]
    producer.publish(event)

    with patch("stock_market_platform.kafka.producer.logger") as logger:
        fake.messages[0][3](None, FakeMessage("market.trades"))

    assert logger.info.call_args.args[4] == event.symbol.strip().upper()
    assert logger.info.call_args.args[5] == str(event.event_id)


def test_publish_bytes_waits_for_delivery_confirmation() -> None:
    producer, fake = _make_producer()
    fake.auto_deliver_on_flush = True

    producer.publish_bytes_and_wait(
        "market.raw.alpaca", b"AAPL", b'{"message_type":"trade"}'
    )

    assert fake.messages[0][:3] == (
        "market.raw.alpaca",
        b"AAPL",
        b'{"message_type":"trade"}',
    )
    assert producer.delivery_summary.submitted == 1
    assert producer.delivery_summary.delivered == 1


def test_publish_bytes_raises_on_delivery_failure() -> None:
    producer, fake = _make_producer()
    fake.auto_deliver_on_flush = True
    fake.delivery_error = KafkaError(KafkaError._ALL_BROKERS_DOWN)

    with pytest.raises(KafkaDeliveryError, match="market.raw.alpaca"):
        producer.publish_bytes_and_wait("market.raw.alpaca", b"AAPL", b"raw")

    assert producer.delivery_summary.failed == 1


def test_publish_bytes_raises_when_delivery_is_not_confirmed() -> None:
    producer, fake = _make_producer()
    fake.pending = 1

    with pytest.raises(KafkaDeliveryError, match="Timed out"):
        producer.publish_bytes_and_wait("market.raw.alpaca", b"AAPL", b"raw")


def test_publish_retries_bounded_queue_saturation() -> None:
    producer, fake = _make_producer()
    fake.buffer_full_attempts = 1

    producer.publish(_events()[0])

    assert len(fake.messages) == 1
    assert producer.delivery_summary.submitted == 1


def test_publish_fails_when_queue_remains_saturated() -> None:
    producer, fake = _make_producer()
    fake.buffer_full_attempts = 1

    with pytest.raises(KafkaDeliveryError, match="queue remained full"):
        producer.publish_and_wait(_events()[0], timeout=0)

    assert fake.messages == []
    assert producer.delivery_summary.submitted == 0


def test_publish_and_wait_confirms_canonical_delivery() -> None:
    producer, fake = _make_producer()
    fake.auto_deliver_on_flush = True
    event = _events()[0]

    producer.publish_and_wait(event)

    assert fake.messages[0][0] == "market.trades"
    assert producer.delivery_summary.delivered == 1
