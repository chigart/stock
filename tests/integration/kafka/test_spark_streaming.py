from __future__ import annotations

import json
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from uuid import NAMESPACE_URL, uuid5

import pytest

pytest.importorskip("pyspark")

from confluent_kafka import Consumer, Producer
from pyspark.sql import SparkSession

from stock_market_platform.config import KafkaSettings, SparkSettings
from stock_market_platform.events import serialize_event
from stock_market_platform.kafka.admin import KafkaAdmin
from stock_market_platform.spark.aggregation import aggregate_trades
from stock_market_platform.spark.deduplication import deduplicate_market_events
from stock_market_platform.spark.quality import (
    serialize_dead_letters_for_kafka,
    validate_market_events,
)
from stock_market_platform.spark.session import create_spark_session
from stock_market_platform.spark.sinks import (
    serialize_events_for_kafka,
    write_kafka_stream,
)
from stock_market_platform.spark.sources import TOPIC_EVENT_TYPES, read_market_topic
from stock_market_platform.synthetic import SyntheticMarketDataGenerator
from tests.infrastructure.availability import require_any_tcp_endpoint
from tests.infrastructure.config import IntegrationSettings

pytestmark = pytest.mark.integration


@pytest.fixture
def spark_settings(
    kafka_settings: KafkaSettings,
    tmp_path,
) -> SparkSettings:
    return SparkSettings(
        master="local[1]",
        app_name="spark-kafka-integration-tests",
        kafka_bootstrap_servers=kafka_settings.bootstrap_servers,
        checkpoint_dir=tmp_path / "checkpoints",
        driver_memory="1g",
        shuffle_partitions=1,
        watermark_delay="1 minute",
        trigger_interval="1 second",
    )


@pytest.fixture
def spark(spark_settings: SparkSettings) -> Iterator[SparkSession]:
    session = create_spark_session(spark_settings)
    yield session
    for query in session.streams.active:
        query.stop()
    session.stop()


def test_kafka_spark_processing_dlq_aggregation_and_checkpoint_recovery(
    monkeypatch: pytest.MonkeyPatch,
    kafka_settings: KafkaSettings,
    integration_settings: IntegrationSettings,
    temporary_topics: tuple[str, ...],
    spark_settings: SparkSettings,
    spark: SparkSession,
) -> None:
    require_any_tcp_endpoint(
        "Kafka", integration_settings.kafka_bootstrap_servers
    )
    input_topic, processed_topic, dlq_topic, aggregation_topic = temporary_topics
    admin = KafkaAdmin(kafka_settings)
    for topic in temporary_topics:
        assert admin.create_topic(topic, partitions=1, replication_factor=1, config={})

    generator = SyntheticMarketDataGenerator(seed=42)
    first_trade = generator.generate_trade(
        "AAPL", datetime(2026, 1, 2, 15, 30, 10, tzinfo=timezone.utc)
    )
    second_trade = generator.generate_trade(
        "AAPL", datetime(2026, 1, 2, 15, 30, 20, tzinfo=timezone.utc)
    )

    monkeypatch.setitem(TOPIC_EVENT_TYPES, input_topic, "trade")
    source = read_market_topic(spark, spark_settings, input_topic)
    valid, invalid = validate_market_events(source, "trade")
    deduplicated = deduplicate_market_events(valid, "trade", spark_settings)
    processed = write_kafka_stream(
        serialize_events_for_kafka(deduplicated),
        spark_settings,
        topic=processed_topic,
        query_name="integration-processed-trades",
    )
    dead_letters = write_kafka_stream(
        serialize_dead_letters_for_kafka(invalid),
        spark_settings,
        topic=dlq_topic,
        query_name="integration-dead-letters",
    )
    aggregation_source = read_market_topic(spark, spark_settings, input_topic)
    aggregation_valid, _ = validate_market_events(aggregation_source, "trade")
    aggregation_trades = deduplicate_market_events(
        aggregation_valid, "trade", spark_settings, preserve_event_time=True
    )
    aggregation_records = serialize_events_for_kafka(
        aggregate_trades(aggregation_trades)
    )
    aggregation = write_kafka_stream(
        aggregation_records,
        spark_settings,
        topic=aggregation_topic,
        query_name="integration-trade-aggregation",
    )

    try:
        _produce(
            kafka_settings,
            input_topic,
            [
                serialize_event(first_trade),
                serialize_event(first_trade),
                serialize_event(second_trade),
                _trade("invalid-trade", "2026-01-02T15:30:30Z", "-1", "1"),
            ],
        )
        processed.processAllAvailable()
        dead_letters.processAllAvailable()
        aggregation.processAllAvailable()

        _produce(
            kafka_settings,
            input_topic,
            [_trade("watermark-advance", "2026-01-02T15:35:00Z", "1.00", "1")],
        )
        processed.processAllAvailable()
        dead_letters.processAllAvailable()
        aggregation.processAllAvailable()

        processed.stop()
        _produce(
            kafka_settings,
            input_topic,
            [_trade("after-restart", "2026-01-02T15:36:00Z", "8.00", "1")],
        )
        source = read_market_topic(spark, spark_settings, input_topic)
        valid, _ = validate_market_events(source, "trade")
        deduplicated = deduplicate_market_events(
            valid, "trade", spark_settings
        )
        processed = write_kafka_stream(
            serialize_events_for_kafka(deduplicated),
            spark_settings,
            topic=processed_topic,
            query_name="integration-processed-trades",
        )
        processed.processAllAvailable()
    finally:
        processed.stop()
        dead_letters.stop()
        aggregation.stop()

    processed_events = _consume_json(kafka_settings, processed_topic, expected=4)
    dead_letter_events = _consume_json(kafka_settings, dlq_topic, expected=1)
    aggregate_events = _consume_json(kafka_settings, aggregation_topic, expected=1)
    expected_volume = first_trade.quantity + second_trade.quantity
    expected_vwap = (
        (first_trade.price * first_trade.quantity + second_trade.price * second_trade.quantity)
        / expected_volume
    ).quantize(Decimal("0.0000000001"), rounding=ROUND_HALF_UP)

    assert len({event["trade_id"] for event in processed_events}) == 4
    assert {event["trade_id"] for event in processed_events} == {
        first_trade.trade_id,
        second_trade.trade_id,
        "watermark-advance",
        "after-restart",
    }
    assert len(dead_letter_events) == 1
    validation_errors = dead_letter_events[0]["validation_errors"]
    assert isinstance(validation_errors, list)
    assert any(
        isinstance(error, str) and error == "price must be finite and positive"
        for error in validation_errors
    )
    assert len(aggregate_events) == 1
    assert aggregate_events[0]["trade_count"] == 2
    assert aggregate_events[0]["total_volume"] == f"{expected_volume:.10f}"
    assert aggregate_events[0]["vwap"] == f"{expected_vwap:.10f}"


def _trade(
    event_id: str,
    event_time: str,
    price: str,
    quantity: str,
    trade_id: str | None = None,
) -> bytes:
    event = {
        "event_id": str(uuid5(NAMESPACE_URL, f"spark-integration:{event_id}")),
        "event_type": "trade",
        "schema_version": 2,
        "source": "synthetic",
        "event_time": event_time,
        "symbol": "AAPL",
        "trade_id": trade_id or event_id,
        "price": price,
        "quantity": quantity,
        "exchange": "D",
    }
    return json.dumps(event).encode("utf-8")


def _produce(
    settings: KafkaSettings, topic: str, values: list[bytes]
) -> None:
    producer = Producer(settings.producer_config)
    for value in values:
        producer.produce(topic, key=b"AAPL", value=value)
    assert producer.flush(timeout=10) == 0


def _consume_json(
    settings: KafkaSettings, topic: str, *, expected: int
) -> list[dict[str, object]]:
    consumer = Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": f"spark-integration-reader-{topic}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    results: list[dict[str, object]] = []
    idle_after_expected = 0.5
    deadline = time.monotonic() + 30
    try:
        consumer.subscribe([topic])
        while time.monotonic() < deadline:
            message = consumer.poll(0.25)
            if message is None:
                if len(results) >= expected:
                    idle_after_expected -= 0.25
                    if idle_after_expected <= 0:
                        break
                continue
            if message.error() is not None:
                raise AssertionError(f"Kafka read failed: {message.error()}")
            value = message.value()
            assert value is not None
            results.append(json.loads(value))
    finally:
        consumer.close()

    assert len(results) == expected
    return results
