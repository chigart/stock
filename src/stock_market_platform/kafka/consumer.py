"""Reliable Kafka consumption for validated market events."""

import logging
from collections.abc import Callable, Iterable, Sequence
from typing import Any

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)
from pydantic import ValidationError

from stock_market_platform.config import KafkaSettings
from stock_market_platform.events import MarketEvent, deserialize_event

logger = logging.getLogger(__name__)

EventProcessor = Callable[[MarketEvent], None]


def process_event(event: MarketEvent) -> None:
    """Log a validated market event and leave storage for later phases."""
    logger.info(
        "Kafka market event processed",
        extra={
            "event_id": str(event.event_id),
            "event_type": event.event_type,
            "symbol": event.symbol,
            "event_time": event.event_time.isoformat(),
            "processing_status": "success",
        },
    )


class KafkaEventConsumer:
    """Consume, validate, process, and manually commit market events."""

    def __init__(
        self,
        settings: KafkaSettings,
        topics: Iterable[str] | None = None,
        group_id: str | None = None,
        processor: EventProcessor = process_event,
        max_messages: int | None = None,
        simulate_crash_before_commit: bool = False,
    ) -> None:
        self._consumer = Consumer(settings.consumer_config(group_id))
        self._processor = processor
        self._topics = tuple(topics or ())
        self._group_id = group_id or settings.group_id
        self._max_messages = max_messages
        self._simulate_crash_before_commit = simulate_crash_before_commit
        self._processed_count = 0
        self._stopped = False
        self._last_error: Exception | None = None
        if self._topics:
            self.subscribe(self._topics)

    @property
    def processed_count(self) -> int:
        return self._processed_count

    @property
    def last_error(self) -> Exception | None:
        return self._last_error

    @property
    def consumer(self) -> Consumer:
        return self._consumer

    def subscribe(self, topics: Iterable[str]) -> None:
        selected = tuple(topics)
        if not selected:
            raise ValueError("At least one Kafka topic is required")
        self._topics = selected
        logger.info(
            "Kafka consumer joining: group_id=%s topics=%s",
            self._group_id,
            ",".join(selected),
        )
        self._consumer.subscribe(
            list(selected),
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )

    def _on_assign(
        self, consumer: Consumer, partitions: Sequence[TopicPartition]
    ) -> None:
        assignment = ",".join(
            f"{partition.topic}[{partition.partition}]"
            for partition in sorted(
                partitions, key=lambda item: (item.topic, item.partition)
            )
        )
        logger.info(
            "Kafka partitions assigned: group_id=%s partitions=%s",
            self._group_id,
            assignment or "(none)",
        )
        consumer.assign(list(partitions))

    def _on_revoke(
        self, consumer: Consumer, partitions: Sequence[TopicPartition]
    ) -> None:
        assignment = ",".join(
            f"{partition.topic}[{partition.partition}]"
            for partition in sorted(
                partitions, key=lambda item: (item.topic, item.partition)
            )
        )
        logger.info(
            "Kafka partitions revoked: group_id=%s partitions=%s",
            self._group_id,
            assignment or "(none)",
        )
        consumer.unassign()

    def poll(self, timeout: float = 1.0) -> Message:
        message = self._consumer.poll(timeout)
        if message is None:
            raise TimeoutError("Kafka consumer poll timed out")
        return message

    def list_topics(self, topic: str | None = None, timeout: float = 10.0) -> Any:
        return self._consumer.list_topics(topic=topic, timeout=timeout)

    def stop(self) -> None:
        self._stopped = True

    def _record_error(
        self, error: Exception, topic: str, partition: int, offset: int
    ) -> None:
        self._last_error = error
        self._stopped = True
        logger.error(
            "Kafka event consumption stopped",
            extra={
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "error": str(error),
            },
        )

    def close(self) -> None:
        self._consumer.close()

    def store_offsets(self, message: Message) -> None:
        topic = message.topic() or ""
        partition_number = message.partition()
        offset = message.offset()
        if partition_number is None or offset is None:
            raise ValueError("Kafka message has no partition or offset")
        partition = TopicPartition(topic, partition_number, offset + 1)
        self._consumer.store_offsets(offsets=[partition])

    def commit(self) -> None:
        self._consumer.commit(asynchronous=False)

    def run(self, timeout: float = 1.0) -> int:
        while not self._stopped:
            if (
                self._max_messages is not None
                and self._processed_count >= self._max_messages
            ):
                return 0

            message = self._consumer.poll(timeout)
            if message is None:
                continue

            topic = message.topic() or ""
            partition_number = message.partition()
            offset_number = message.offset()
            partition = partition_number if partition_number is not None else -1
            offset = offset_number if offset_number is not None else -1

            error = message.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    continue
                self._record_error(KafkaException(error), topic, partition, offset)
                return 1

            payload = message.value()
            raw_key = message.key()
            key = raw_key.decode("utf-8") if raw_key is not None else None
            try:
                event = deserialize_event(payload if payload is not None else b"")
            except (ValueError, ValidationError, UnicodeDecodeError) as exc:
                self._record_error(exc, topic, partition, offset)
                return 1

            try:
                self._processor(event)
                logger.info(
                    "Kafka event processed",
                    extra={
                        "event_id": str(event.event_id),
                        "event_type": event.event_type,
                        "symbol": event.symbol,
                        "event_time": event.event_time.isoformat(),
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,
                        "key": key,
                        "processing_status": "success",
                    },
                )
            except Exception as exc:
                self._record_error(exc, topic, partition, offset)
                return 1

            if self._simulate_crash_before_commit:
                error = RuntimeError("simulated termination before offset commit")
                self._record_error(error, topic, partition, offset)
                return 1

            try:
                self.store_offsets(message)
                self.commit()
            except Exception as exc:
                self._record_error(exc, topic, partition, offset)
                return 1

            logger.info(
                "Kafka event consumed: group_id=%s topic=%s partition=%s "
                "offset=%s key=%s event_id=%s",
                self._group_id,
                topic,
                partition,
                offset,
                key,
                event.event_id,
            )
            self._processed_count += 1

        return 0
