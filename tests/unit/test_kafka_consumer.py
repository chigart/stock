from datetime import datetime, timezone
from decimal import Decimal
from typing import cast
from unittest.mock import patch

import pytest
from confluent_kafka import Consumer, KafkaError, TopicPartition

from stock_market_platform.config import KafkaSettings
from stock_market_platform.events import TradeEvent, serialize_event
from stock_market_platform.kafka.consumer import KafkaEventConsumer


class FakeMessage:
    def __init__(
        self,
        topic: str = "market.trades",
        partition: int = 1,
        offset: int = 7,
        value: bytes = b"{}",
        key: bytes = b"AAPL",
        error: KafkaError | None = None,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value
        self._key = key
        self._error = error

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value

    def key(self) -> bytes:
        return self._key

    def error(self) -> KafkaError | None:
        return self._error


class FakeConsumer:
    def __init__(self, messages: list[FakeMessage]) -> None:
        self.messages = messages
        self.subscribed: list[str] = []
        self.callbacks: dict[str, object] = {}
        self.assigned: list[TopicPartition] = []
        self.unassigned = False
        self.stored = []
        self.commits = 0
        self.closed = False

    def subscribe(self, topics: list[str], **callbacks: object) -> None:
        self.subscribed = topics
        self.callbacks = callbacks

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assigned = partitions

    def unassign(self) -> None:
        self.unassigned = True

    def poll(self, timeout: float) -> FakeMessage | None:
        assert timeout == 0
        if self.messages:
            return self.messages.pop(0)
        return None

    def store_offsets(self, offsets: list[object]) -> None:
        self.stored.extend(offsets)

    def commit(self, asynchronous: bool) -> None:
        assert asynchronous is False
        self.commits += 1

    def close(self) -> None:
        self.closed = True


def make_event() -> TradeEvent:
    return TradeEvent(
        event_time=datetime(2026, 1, 2, 15, 30, tzinfo=timezone.utc),
        symbol="AAPL",
        trade_id="trade-1",
        price=Decimal("100"),
        quantity=Decimal("2"),
        exchange="XNAS",
        currency="USD",
    )


def make_consumer(
    messages: list[FakeMessage], processor: object | None = None
) -> tuple[KafkaEventConsumer, FakeConsumer]:
    fake = FakeConsumer(messages)
    kwargs = {}
    if processor is not None:
        kwargs["processor"] = processor
    with patch("stock_market_platform.kafka.consumer.Consumer", return_value=fake):
        consumer = KafkaEventConsumer(
            KafkaSettings(), ["market.trades"], max_messages=1, **kwargs
        )
    return consumer, fake


def test_successful_processing_stores_and_commits_offset(
    caplog: pytest.LogCaptureFixture,
) -> None:
    event = make_event()
    processed = []
    consumer, fake = make_consumer(
        [FakeMessage(value=serialize_event(event))], processed.append
    )
    caplog.set_level("INFO")

    assert consumer.run(timeout=0) == 0
    assert processed == [event]
    assert consumer.processed_count == 1
    assert fake.commits == 1
    assert len(fake.stored) == 1
    assert fake.stored[0].offset == 8
    assert (
        "Kafka event consumed: group_id=stock-market-platform "
        "topic=market.trades partition=1 offset=7 key=AAPL"
    ) in caplog.text


def test_invalid_message_stops_without_storing_or_committing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer, fake = make_consumer([FakeMessage(value=b"{")])
    caplog.set_level("INFO")

    assert consumer.run(timeout=0) == 1

    assert consumer.last_error is not None
    assert consumer.processed_count == 0
    assert fake.stored == []
    assert fake.commits == 0
    assert "Kafka event consumption stopped" in caplog.text


def test_processor_failure_does_not_store_or_commit() -> None:
    event = make_event()

    def fail(processed_event: object) -> None:
        assert processed_event == event
        raise RuntimeError("database unavailable")

    consumer, fake = make_consumer(
        [FakeMessage(value=serialize_event(event))], fail
    )

    assert consumer.run(timeout=0) == 1
    assert isinstance(consumer.last_error, RuntimeError)
    assert fake.stored == []
    assert fake.commits == 0


def test_simulated_termination_after_processing_does_not_commit_offset() -> None:
    event = make_event()
    processed = []
    fake = FakeConsumer([FakeMessage(value=serialize_event(event))])
    with patch("stock_market_platform.kafka.consumer.Consumer", return_value=fake):
        consumer = KafkaEventConsumer(
            KafkaSettings(),
            ["market.trades"],
            processor=processed.append,
            simulate_crash_before_commit=True,
        )

    assert consumer.run(timeout=0) == 1

    assert processed == [event]
    assert consumer.processed_count == 0
    assert isinstance(consumer.last_error, RuntimeError)
    assert "simulated termination before offset commit" in str(consumer.last_error)
    assert fake.stored == []
    assert fake.commits == 0


def test_consumer_configuration_disables_automatic_offsets() -> None:
    config = KafkaSettings(group_id="unit-group").consumer_config()

    assert config["group.id"] == "unit-group"
    assert config["enable.auto.commit"] is False
    assert config["enable.auto.offset.store"] is False
    assert config["auto.offset.reset"] == "earliest"


def test_consumer_logs_and_applies_partition_rebalances(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer, fake = make_consumer([])
    partitions = [
        TopicPartition("market.trades", 2),
        TopicPartition("market.trades", 0),
    ]
    caplog.set_level("INFO")

    assert fake.callbacks == {
        "on_assign": consumer._on_assign,
        "on_revoke": consumer._on_revoke,
    }

    consumer._on_assign(cast(Consumer, fake), partitions)
    assert fake.assigned == partitions
    assert "group_id=stock-market-platform" in caplog.text
    assert "partitions=market.trades[0],market.trades[2]" in caplog.text

    consumer._on_revoke(cast(Consumer, fake), partitions)
    assert fake.unassigned
    assert "Kafka partitions revoked" in caplog.text
