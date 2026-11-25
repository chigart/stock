import logging
import time
from datetime import datetime, timedelta, timezone
from threading import Thread
from uuid import uuid4

import pytest
from confluent_kafka import KafkaError, Message, Producer, TopicPartition

from stock_market_platform.config import KafkaSettings
from stock_market_platform.events import (
    MarketEvent,
    serialize_event,
)
from stock_market_platform.kafka.admin import KafkaAdmin
from stock_market_platform.kafka.consumer import KafkaEventConsumer
from stock_market_platform.synthetic import SyntheticMarketDataGenerator

pytestmark = pytest.mark.integration


def test_admin_client_topic_lifecycle(
    kafka_settings: KafkaSettings, temporary_topic: str
) -> None:
    admin = KafkaAdmin(kafka_settings)

    assert admin.create_topic(
        temporary_topic,
        partitions=1,
        replication_factor=1,
        config={"retention.ms": "3600000"},
    )
    assert not admin.create_topic(
        temporary_topic,
        partitions=1,
        replication_factor=1,
        config={"retention.ms": "3600000"},
    )

    assert temporary_topic in admin.list_topics()
    assert admin.topic_exists(temporary_topic)
    description = admin.describe_topic(temporary_topic)
    assert len(description.partitions) == 1
    assert len(admin.get_partition_information(temporary_topic)) == 1
    assert admin.get_topic_config(temporary_topic)["retention.ms"] == "3600000"


def test_generated_event_round_trips_with_delivery_and_offset_metadata(
    caplog: pytest.LogCaptureFixture,
    kafka_settings: KafkaSettings,
    temporary_topic: str,
) -> None:
    event_time = datetime.now(timezone.utc)
    event = SyntheticMarketDataGenerator(seed=73).generate_trade("AAPL", event_time)
    assert KafkaAdmin(kafka_settings).create_topic(temporary_topic, 1, 1, {})

    delivery = _publish(kafka_settings, temporary_topic, event)
    processed: list[MarketEvent] = []
    group_id = f"phase10-roundtrip-{uuid4().hex}"
    consumer = KafkaEventConsumer(
        kafka_settings,
        [temporary_topic],
        group_id=group_id,
        processor=processed.append,
        max_messages=1,
    )
    caplog.set_level(logging.INFO)
    try:
        assert _run_consumer(consumer, processed, expected_count=1) == 0
        assert processed == [event]
        assert processed[0].event_id == event.event_id
        assert processed[0].symbol == "AAPL"
        assert processed[0].event_time == event_time

        partition = delivery.partition()
        offset = delivery.offset()
        assert partition is not None
        assert offset is not None
        committed = consumer.consumer.committed(
            [TopicPartition(temporary_topic, partition)], timeout=10
        )
        assert committed[0].offset == offset + 1
        assert (
            f"topic={temporary_topic} partition={partition} offset={offset} key=AAPL"
        ) in caplog.text
    finally:
        consumer.close()


def test_failed_processing_does_not_commit_offset(
    kafka_settings: KafkaSettings,
    temporary_topic: str,
) -> None:
    event = _generate_events(1)[0]
    assert KafkaAdmin(kafka_settings).create_topic(temporary_topic, 1, 1, {})
    delivery = _publish(kafka_settings, temporary_topic, event)

    def fail_processing(_: MarketEvent) -> None:
        raise RuntimeError("simulated processing failure")

    consumer = KafkaEventConsumer(
        kafka_settings,
        [temporary_topic],
        group_id=f"phase10-failure-{uuid4().hex}",
        processor=fail_processing,
        max_messages=1,
    )
    try:
        assert _run_consumer(consumer, [], expected_count=1) == 1
        assert isinstance(consumer.last_error, RuntimeError)
        partition = delivery.partition()
        assert partition is not None
        committed = consumer.consumer.committed(
            [TopicPartition(temporary_topic, partition)], timeout=10
        )
        assert committed[0].offset < 0
    finally:
        consumer.close()


def test_consumer_restart_resumes_after_committed_position(
    kafka_settings: KafkaSettings,
    temporary_topic: str,
) -> None:
    first_event, second_event = _generate_events(2)
    assert KafkaAdmin(kafka_settings).create_topic(temporary_topic, 1, 1, {})
    first_delivery = _publish(kafka_settings, temporary_topic, first_event)
    second_delivery = _publish(kafka_settings, temporary_topic, second_event)
    first_partition = first_delivery.partition()
    first_offset = first_delivery.offset()
    second_offset = second_delivery.offset()
    assert first_partition is not None
    assert first_offset is not None
    assert second_offset is not None
    assert second_offset == first_offset + 1
    group_id = f"phase10-restart-{uuid4().hex}"

    first_processed: list[MarketEvent] = []
    first_consumer = KafkaEventConsumer(
        kafka_settings,
        [temporary_topic],
        group_id=group_id,
        processor=first_processed.append,
        max_messages=1,
    )
    try:
        assert _run_consumer(first_consumer, first_processed, expected_count=1) == 0
        assert first_processed == [first_event]
        committed = first_consumer.consumer.committed(
            [TopicPartition(temporary_topic, first_partition)], timeout=10
        )
        assert committed[0].offset == first_offset + 1
    finally:
        first_consumer.close()

    second_processed: list[MarketEvent] = []
    second_consumer = KafkaEventConsumer(
        kafka_settings,
        [temporary_topic],
        group_id=group_id,
        processor=second_processed.append,
        max_messages=1,
    )
    try:
        assert _run_consumer(second_consumer, second_processed, expected_count=1) == 0
        assert second_processed == [second_event]
    finally:
        second_consumer.close()


def _generate_events(count: int) -> list[MarketEvent]:
    return list(
        SyntheticMarketDataGenerator(seed=91).generate_events(
            datetime.now(timezone.utc), count, timedelta(seconds=1)
        )
    )


def _publish(settings: KafkaSettings, topic: str, event: MarketEvent) -> Message:
    producer = Producer(settings.producer_config)
    deliveries: list[tuple[KafkaError | None, Message]] = []

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        deliveries.append((error, message))

    producer.produce(
        topic,
        key=event.symbol.encode("utf-8"),
        value=serialize_event(event),
        on_delivery=on_delivery,
    )
    assert producer.flush(timeout=10) == 0
    assert len(deliveries) == 1
    error, message = deliveries[0]
    assert error is None
    return message


def _run_consumer(
    consumer: KafkaEventConsumer,
    processed: list[MarketEvent],
    expected_count: int,
) -> int:
    results: list[int] = []
    failures: list[Exception] = []

    def run() -> None:
        try:
            results.append(consumer.run(timeout=0.25))
        except Exception as exc:
            failures.append(exc)

    thread = Thread(target=run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 20
    while thread.is_alive() and len(processed) < expected_count:
        thread.join(timeout=0.05)

        if time.monotonic() >= deadline:
            break

    if thread.is_alive():
        consumer.stop()
        thread.join(timeout=5)

    assert not thread.is_alive(), "Kafka consumer did not stop before the timeout"
    assert not failures, f"Kafka consumer raised unexpectedly: {failures!r}"
    assert results, "Kafka consumer returned no status"
    return results[0]
