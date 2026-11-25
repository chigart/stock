"""Reliable Kafka publishing for validated market events."""

import logging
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


class KafkaEventProducer:
    """Serialize and publish validated events to their market topics."""

    def __init__(self, settings: KafkaSettings) -> None:
        self._producer = Producer(settings.producer_config)
        self._submitted = 0
        self._delivered = 0
        self._failed = 0

    @property
    def delivery_summary(self) -> DeliverySummary:
        return DeliverySummary(
            submitted=self._submitted,
            delivered=self._delivered,
            failed=self._failed,
        )

    def publish(self, event: MarketEvent) -> None:
        event_class = type(event)
        topic = _EVENT_TOPICS.get(event_class)
        if topic is None:
            raise ValueError(f"Unsupported market event type: {event_class.__name__}")

        payload = serialize_event(event)
        key = event.symbol.strip().upper().encode("utf-8")
        self._producer.produce(
            topic,
            key=key,
            value=payload,
            on_delivery=lambda error, message: self._on_delivery(
                error,
                message,
                str(event.event_id),
                topic,
                event.symbol.strip().upper(),
            ),
        )
        self._submitted += 1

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

        self._delivered += 1
        logger.info(
            "Kafka event delivered: topic=%s partition=%s offset=%s key=%s "
            "event_id=%s",
            message.topic(),
            message.partition(),
            message.offset(),
            key,
            event_id,
        )
