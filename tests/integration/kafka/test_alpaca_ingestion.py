import asyncio
import time
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from confluent_kafka import Consumer
from pytest import FixtureRequest

from stock_market_platform.config import KafkaSettings
from stock_market_platform.events import (
    BarEvent,
    MarketEvent,
    QuoteEvent,
    TradeEvent,
    deserialize_event,
)
from stock_market_platform.ingestion.pipeline import KafkaIngestionPipeline
from stock_market_platform.kafka import producer as kafka_producer_module
from stock_market_platform.kafka.admin import KafkaAdmin
from stock_market_platform.kafka.producer import KafkaEventProducer
from stock_market_platform.providers.alpaca.exceptions import AlpacaProviderError
from stock_market_platform.providers.alpaca.handlers import AlpacaMessageHandlers
from stock_market_platform.providers.alpaca.mapper import AlpacaProviderMessage
from stock_market_platform.providers.alpaca.normalizer import (
    normalize_alpaca_message,
)
from stock_market_platform.providers.alpaca.raw import (
    deserialize_raw_message,
    serialize_raw_message,
)
from tests.infrastructure.config import IntegrationSettings

pytestmark = pytest.mark.integration
RECEIVED_AT = datetime(2026, 1, 2, 15, 30, 1, tzinfo=timezone.utc)


def test_mocked_alpaca_callbacks_ingest_to_temporary_kafka_topics(
    request: FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    kafka_settings: KafkaSettings,
    integration_settings: IntegrationSettings,
    temporary_topics: tuple[str, ...],
) -> None:
    del integration_settings
    raw_topic, trade_topic, quote_topic, bar_topic = temporary_topics
    for topic in temporary_topics:
        assert KafkaAdmin(kafka_settings).create_topic(
            topic, partitions=1, replication_factor=1, config={}
        )

    monkeypatch.setitem(kafka_producer_module._EVENT_TOPICS, TradeEvent, trade_topic)
    monkeypatch.setitem(kafka_producer_module._EVENT_TOPICS, QuoteEvent, quote_topic)
    monkeypatch.setitem(kafka_producer_module._EVENT_TOPICS, BarEvent, bar_topic)

    producer = KafkaEventProducer(kafka_settings)
    pipeline = KafkaIngestionPipeline[AlpacaProviderMessage](
        producer,
        raw_topic=raw_topic,
        serialize_raw=serialize_raw_message,
        normalize=normalize_alpaca_message,
    )
    failures: list[AlpacaProviderError] = []
    handlers = AlpacaMessageHandlers(
        "iex", pipeline.ingest, failures.append, clock=lambda: RECEIVED_AT
    )

    async def deliver_callbacks() -> None:
        await handlers.on_trade(request.getfixturevalue("alpaca_trade_payload"))
        await handlers.on_quote(request.getfixturevalue("alpaca_quote_payload"))
        await handlers.on_minute_bar(
            request.getfixturevalue("alpaca_minute_bar_payload")
        )
        await handlers.on_updated_bar(
            request.getfixturevalue("alpaca_updated_bar_payload")
        )
        await handlers.on_trade_correction(
            request.getfixturevalue("alpaca_trade_correction_payload")
        )
        await handlers.on_trade_cancel(
            request.getfixturevalue("alpaca_trade_cancellation_payload")
        )
        await handlers.on_unknown_market_message(
            request.getfixturevalue("alpaca_unknown_message")
        )

    asyncio.run(deliver_callbacks())

    assert failures == []
    assert producer.delivery_summary.submitted == 10
    assert producer.delivery_summary.delivered == 10
    assert pipeline.statistics.raw_published == 7
    assert pipeline.statistics.normalized_published == 3
    assert pipeline.statistics.raw_only_by_type == {
        "updated_bar": 1,
        "trade_correction": 1,
        "trade_cancellation": 1,
        "unknown:future": 1,
    }

    consumer = Consumer(
        {
            "bootstrap.servers": kafka_settings.bootstrap_servers,
            "group.id": f"phase9-ingestion-consumer-{uuid4().hex}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    records: dict[str, list[tuple[bytes | None, bytes | None]]] = {}
    consumer.subscribe(list(temporary_topics))
    try:
        deadline = time.monotonic() + 20
        while sum(map(len, records.values())) < 10 and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error() is not None:
                raise AssertionError(f"Kafka consumer error: {message.error()}")
            topic = message.topic()
            if topic is None:
                raise AssertionError("Kafka message has no topic")
            records.setdefault(topic, []).append((message.key(), message.value()))
    finally:
        consumer.close()

    assert sum(map(len, records.values())) == 10
    raw_messages = [
        deserialize_raw_message(value)
        for _, value in records[raw_topic]
        if value is not None
    ]
    assert len(raw_messages) == 7
    assert all(key == b"AAPL" for key, _ in records[raw_topic])
    assert all(message.provider == "alpaca" for message in raw_messages)
    assert all(message.feed == "iex" for message in raw_messages)
    assert all(message.received_at == RECEIVED_AT for message in raw_messages)
    assert {
        message.message_type
        for message in raw_messages
        if message.message_type.startswith("unknown:")
    } == {"unknown:future"}

    canonical_topics = {
        trade_topic: "trade",
        quote_topic: "quote",
        bar_topic: "bar",
    }
    canonical_events: list[MarketEvent] = []
    for topic, expected_type in canonical_topics.items():
        topic_records = records[topic]
        assert len(topic_records) == 1
        key, value = topic_records[0]
        assert key == b"AAPL"
        assert value is not None
        event = deserialize_event(value)
        assert event.event_type == expected_type
        assert event.source == "alpaca"
        assert event.provider_feed == "iex"
        assert event.symbol == "AAPL"
        canonical_events.append(event)

    assert {event.event_type for event in canonical_events} == {
        "trade",
        "quote",
        "bar",
    }
