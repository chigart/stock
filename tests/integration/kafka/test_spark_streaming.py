from __future__ import annotations

import json
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest

pytest.importorskip("pyspark")

from confluent_kafka import Consumer, Producer
from pyspark.sql import DataFrame, SparkSession

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import (
    ClickHouseSettings,
    KafkaSettings,
    SparkSettings,
)
from stock_market_platform.events import serialize_event
from stock_market_platform.kafka.admin import KafkaAdmin
from stock_market_platform.spark import sources as spark_sources
from stock_market_platform.spark.aggregation import aggregate_trades
from stock_market_platform.spark.clickhouse_sink import (
    ClickHouseDataset,
    write_clickhouse_stream,
)
from stock_market_platform.spark.deduplication import deduplicate_market_events
from stock_market_platform.spark.quality import (
    serialize_dead_letters_for_kafka,
    validate_market_events,
)
from stock_market_platform.spark.schemas import MarketEventType
from stock_market_platform.spark.session import create_spark_session
from stock_market_platform.spark.sinks import (
    serialize_events_for_kafka,
    write_kafka_stream,
)
from stock_market_platform.spark.sources import (
    TOPIC_EVENT_TYPES,
    read_market_topic,
    read_processed_market_topic,
    read_trade_aggregation_topic,
)
from stock_market_platform.synthetic import SyntheticMarketDataGenerator
from tests.infrastructure.availability import (
    require_any_tcp_endpoint,
    require_tcp_service,
)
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
    require_any_tcp_endpoint("Kafka", integration_settings.kafka_bootstrap_servers)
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
        deduplicated = deduplicate_market_events(valid, "trade", spark_settings)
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
        (
            first_trade.price * first_trade.quantity
            + second_trade.price * second_trade.quantity
        )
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


def test_spark_persists_processed_kafka_datasets_to_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
    kafka_settings: KafkaSettings,
    integration_settings: IntegrationSettings,
    temporary_topics: tuple[str, ...],
    spark_settings: SparkSettings,
    spark: SparkSession,
) -> None:
    require_any_tcp_endpoint("Kafka", integration_settings.kafka_bootstrap_servers)
    require_tcp_service(
        "ClickHouse",
        integration_settings.clickhouse_host,
        integration_settings.clickhouse_port,
    )
    topics = temporary_topics
    admin = KafkaAdmin(kafka_settings)
    for topic in topics:
        assert admin.create_topic(topic, partitions=1, replication_factor=1, config={})

    monkeypatch.setattr(
        spark_sources,
        "_PROCESSED_TOPICS",
        {"trade": topics[0], "quote": topics[1], "bar": topics[2]},
    )
    clickhouse_settings = ClickHouseSettings(
        host=integration_settings.clickhouse_host,
        http_port=integration_settings.clickhouse_port,
        database=integration_settings.clickhouse_database,
        username=integration_settings.clickhouse_user,
        password=integration_settings.clickhouse_password,
        insert_batch_size=1,
    )
    client = ClickHouseClient(clickhouse_settings)
    client.initialize_schema()
    queries = []
    event_datasets: tuple[tuple[MarketEventType, ClickHouseDataset], ...] = (
        ("trade", "trade"),
        ("quote", "quote"),
        ("bar", "bar"),
    )
    dataset_streams: list[tuple[DataFrame, ClickHouseDataset, str]] = [
        (
            read_processed_market_topic(spark, spark_settings, event_type),
            dataset,
            f"integration-clickhouse-{dataset}",
        )
        for event_type, dataset in event_datasets
    ]
    dataset_streams.append(
        (
            read_trade_aggregation_topic(spark, spark_settings, topics[3]),
            "trade_aggregate",
            "integration-clickhouse-trade-aggregate",
        )
    )

    trade_event_id = str(uuid4())
    quote_event_id = str(uuid4())
    bar_event_id = str(uuid4())
    recovered_trade_id = str(uuid4())
    aggregation_id = f"TESTAGG|{uuid4()}"
    events = [
        {
            "event_id": trade_event_id,
            "event_type": "trade",
            "schema_version": 2,
            "source": "synthetic",
            "event_time": "2026-01-02T20:30:10.123456Z",
            "symbol": "TESTTRADE",
            "trade_id": "integration-trade",
            "price": "10.1234567890",
            "quantity": "2.5000000000",
            "exchange": "D",
        },
        {
            "event_id": quote_event_id,
            "event_type": "quote",
            "schema_version": 2,
            "source": "synthetic",
            "event_time": "2026-01-02T20:30:11.123456Z",
            "symbol": "TESTQUOTE",
            "bid_price": "10.0000000000",
            "ask_price": "11.0000000000",
            "bid_size": "2.0000000000",
            "ask_size": "3.0000000000",
            "bid_exchange": "D",
            "ask_exchange": "Q",
        },
        {
            "event_id": bar_event_id,
            "event_type": "bar",
            "schema_version": 2,
            "source": "synthetic",
            "event_time": "2026-01-02T20:31:00Z",
            "symbol": "TESTBAR",
            "interval": "1m",
            "window_start": "2026-01-02T20:30:00Z",
            "window_end": "2026-01-02T20:31:00Z",
            "open": "10.0000000000",
            "high": "11.0000000000",
            "low": "9.0000000000",
            "close": "10.5000000000",
            "volume": "50.0000000000",
            "trade_count": 5,
        },
        {
            "event_type": "trade_1m",
            "schema_version": 1,
            "aggregation_id": aggregation_id,
            "symbol": "TESTAGG",
            "window_start": "2026-01-02T20:30:00Z",
            "window_end": "2026-01-02T20:31:00Z",
            "trade_count": 2,
            "total_volume": "3.0000000000",
            "vwap": "10.5000000000",
            "min_price": "10.0000000000",
            "max_price": "11.0000000000",
            "avg_price": "10.5000000000",
        },
    ]

    try:
        for stream, dataset, query_name in dataset_streams:
            queries.append(
                write_clickhouse_stream(
                    stream,
                    spark_settings,
                    clickhouse_settings,
                    dataset=dataset,
                    query_name=query_name,
                )
            )
        for topic, event in zip(topics, events, strict=True):
            payload = json.dumps(event).encode("utf-8")
            _produce(kafka_settings, topic, [payload, payload])
        for query in queries:
            query.processAllAvailable()

        queries[0].stop()
        recovered_trade = {
            **events[0],
            "event_id": recovered_trade_id,
            "trade_id": "integration-trade-recovered",
        }
        _produce(
            kafka_settings,
            topics[0],
            [json.dumps(recovered_trade).encode("utf-8")],
        )
        recovered_trade_query = write_clickhouse_stream(
            read_processed_market_topic(spark, spark_settings, "trade"),
            spark_settings,
            clickhouse_settings,
            dataset="trade",
            query_name="integration-clickhouse-trade",
        )
        queries.append(recovered_trade_query)
        recovered_trade_query.processAllAvailable()

        trade_result = client.query(
            f"SELECT price, quantity, event_time FROM "
            f"{integration_settings.clickhouse_database}.market_trades "
            f"WHERE event_id = toUUID('{trade_event_id}')"
        ).result_set
        trade_counts = client.query(
            f"SELECT count(), countDistinct(event_id) FROM "
            f"{integration_settings.clickhouse_database}.market_trades "
            f"WHERE event_id IN (toUUID('{trade_event_id}'), "
            f"toUUID('{recovered_trade_id}'))"
        ).result_set
        recovered_trade_count = client.query(
            f"SELECT count() FROM "
            f"{integration_settings.clickhouse_database}.market_trades "
            f"WHERE event_id = toUUID('{recovered_trade_id}')"
        ).result_set
        quote_result = client.query(
            f"SELECT count(), any(bid_price), any(ask_size) FROM "
            f"{integration_settings.clickhouse_database}.market_quotes "
            f"WHERE event_id = toUUID('{quote_event_id}')"
        ).result_set
        bar_result = client.query(
            f"SELECT count(), any(close), any(volume) FROM "
            f"{integration_settings.clickhouse_database}.market_bars "
            f"WHERE event_id = toUUID('{bar_event_id}')"
        ).result_set
        aggregate_result = client.query(
            f"SELECT count(), any(trade_count), any(total_volume), any(vwap) FROM "
            f"{integration_settings.clickhouse_database}.trade_aggregates_1m "
            f"WHERE aggregation_id = '{aggregation_id}'"
        ).result_set
    finally:
        for query in queries:
            query.stop()
        client.command(
            f"ALTER TABLE `{integration_settings.clickhouse_database}`.market_trades "
            f"DELETE WHERE event_id IN (toUUID('{trade_event_id}'), "
            f"toUUID('{recovered_trade_id}')) SETTINGS mutations_sync=1"
        )
        client.command(
            f"ALTER TABLE `{integration_settings.clickhouse_database}`.market_quotes "
            f"DELETE WHERE event_id = toUUID('{quote_event_id}') "
            "SETTINGS mutations_sync=1"
        )
        client.command(
            f"ALTER TABLE `{integration_settings.clickhouse_database}`.market_bars "
            f"DELETE WHERE event_id = toUUID('{bar_event_id}') "
            "SETTINGS mutations_sync=1"
        )
        client.command(
            f"ALTER TABLE "
            f"`{integration_settings.clickhouse_database}`.trade_aggregates_1m "
            f"DELETE WHERE aggregation_id = '{aggregation_id}' "
            "SETTINGS mutations_sync=1"
        )
        client.close()

    assert len(trade_result) == 2
    assert all(row[0] == Decimal("10.1234567890") for row in trade_result)
    assert trade_result[0][1] == Decimal("2.5000000000")
    event_time = trade_result[0][2]
    assert isinstance(event_time, datetime)
    assert event_time.microsecond == 123456
    assert trade_counts == [(3, 2)]
    assert recovered_trade_count == [(1,)]
    assert quote_result == [(2, Decimal("10.0000000000"), Decimal("3.0000000000"))]
    assert bar_result == [(2, Decimal("10.5000000000"), Decimal("50.0000000000"))]
    assert aggregate_result == [
        (2, 2, Decimal("3.0000000000"), Decimal("10.5000000000"))
    ]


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


def _produce(settings: KafkaSettings, topic: str, values: list[bytes]) -> None:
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
