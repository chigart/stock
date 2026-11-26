"""Reliable Kafka publishing for validated market events."""

import logging
import threading
import time
from dataclasses import dataclass

from confluent_kafka import KafkaError, Message, Producer

from stock_market_platform.config import KafkaSettings
from stock_market_platform.events import (
    BarEvent,
    MarketEvent,
    QuoteEvent,
    TradeEvent,
    serialize_event,
)

logger = logging.getLogger(__name__)

_EVENT_TOPICS = {
    TradeEvent: "market.trades",
    QuoteEvent: "market.quotes",
    BarEvent: "market.bars",
}


@dataclass(frozen=True)
class DeliverySummary:
    submitted: int
    delivered: int
    failed: int


class KafkaDeliveryError(RuntimeError):
    """Raised when a Kafka record is not confirmed delivered."""


class KafkaEventProducer:
    """Serialize and publish validated events to their market topics."""

    def __init__(self, settings: KafkaSettings) -> None:
        self._producer = Producer(settings.producer_config)
        self._submitted = 0
        self._delivered = 0
        self._failed = 0
        self._summary_lock = threading.Lock()

    @property
    def delivery_summary(self) -> DeliverySummary:
        with self._summary_lock:
            return DeliverySummary(self._submitted, self._delivered, self._failed)

    def publish(self, event: MarketEvent) -> None:
        topic, key, value, event_id = self._event_record(event)
        self._produce(topic, key, value, event_id)

    def publish_and_wait(self, event: MarketEvent, timeout: float = 10) -> None:
        topic, key, value, event_id = self._event_record(event)
        self._produce(
            topic, key, value, event_id, wait_for_delivery=True, timeout=timeout
        )

    def publish_bytes_and_wait(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        timeout: float = 10,
    ) -> None:
        if not topic:
            raise ValueError("Kafka topic must not be empty")
        if not isinstance(key, bytes) or not isinstance(value, bytes):
            raise TypeError("Kafka key and value must be bytes")

        self._produce(
            topic,
            key,
            value,
            f"{topic}:{key.decode('utf-8', errors='replace')}",
            wait_for_delivery=True,
            timeout=timeout,
        )

    @staticmethod
    def _event_record(event: MarketEvent) -> tuple[str, bytes, bytes, str]:
        event_class = type(event)
        topic = _EVENT_TOPICS.get(event_class)
        if topic is None:
            raise ValueError(f"Unsupported market event type: {event_class.__name__}")

        payload = serialize_event(event)
        symbol = event.symbol.strip().upper()
        return topic, symbol.encode("utf-8"), payload, str(event.event_id)

    def _produce(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        message_id: str,
        *,
        wait_for_delivery: bool = False,
        timeout: float = 10,
    ) -> None:
        delivery_complete = threading.Event() if wait_for_delivery else None
        delivery_errors: list[KafkaError | None] = []

        def on_delivery(error: KafkaError | None, message: Message) -> None:
            try:
                self._on_delivery(
                    error,
                    message,
                    message_id,
                    topic,
                    key.decode("utf-8", errors="replace"),
                )
            finally:
                if delivery_complete is not None:
                    delivery_errors.append(error)
                    delivery_complete.set()

        deadline = time.monotonic() + timeout
        while True:
            try:
                self._producer.produce(
                    topic,
                    key=key,
                    value=value,
                    on_delivery=on_delivery,
                )
                break
            except BufferError as error:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    logger.error(
                        "Kafka producer queue remained full",
                        extra={"topic": topic, "message_id": message_id},
                    )
                    raise KafkaDeliveryError(
                        f"Kafka producer queue remained full for topic {topic!r}"
                    ) from error
                logger.warning(
                    "Kafka producer queue is full; polling for available capacity",
                    extra={"topic": topic, "message_id": message_id},
                )
                self._producer.poll(min(0.1, remaining))
        with self._summary_lock:
            self._submitted += 1

        if delivery_complete is None:
            return

        self._producer.flush(timeout)
        if not delivery_complete.is_set():
            raise KafkaDeliveryError(
                f"Timed out waiting for Kafka delivery to topic {topic!r}"
            )
        error = delivery_errors[0]
        if error is not None:
            raise KafkaDeliveryError(
                f"Kafka delivery to topic {topic!r} failed: {error}"
            )

    def poll(self, timeout: float = 0) -> int:
        return self._producer.poll(timeout)

    def flush(self, timeout: float = 10) -> int:
        pending = self._producer.flush(timeout)
        if pending:
            logger.error("Kafka producer flush left messages undelivered: %s", pending)
        return pending

    def _on_delivery(
        self,
        error: KafkaError | None,
        message: Message,
        event_id: str,
        topic: str,
        key: str,
    ) -> None:
        if error is not None:
            with self._summary_lock:
                self._failed += 1
            logger.error(
                "Kafka event delivery failed",
                extra={
                    "event_id": event_id,
                    "topic": topic,
                    "partition": message.partition(),
                    "offset": message.offset(),
                    "delivery_error": str(error),
                },
            )
            return

        with self._summary_lock:
            self._delivered += 1
        logger.info(
            "Kafka event delivered: topic=%s partition=%s offset=%s key=%s event_id=%s",
            message.topic(),
            message.partition(),
            message.offset(),
            key,
            event_id,
        )
