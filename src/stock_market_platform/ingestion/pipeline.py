"""Provider-agnostic raw-first Kafka ingestion."""

import asyncio
import logging
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Generic, Protocol, TypeVar

from stock_market_platform.events import MarketEvent

logger = logging.getLogger(__name__)


class RawIngestionMessage(Protocol):
    symbol: str
    message_type: str


class KafkaIngestionPublisher(Protocol):
    def publish_bytes_and_wait(
        self, topic: str, key: bytes, value: bytes, timeout: float = 10
    ) -> None: ...

    def publish_and_wait(self, event: MarketEvent, timeout: float = 10) -> None: ...


RawMessageT = TypeVar("RawMessageT", bound=RawIngestionMessage)


@dataclass(frozen=True)
class IngestionStatistics:
    received_by_type: Mapping[str, int]
    raw_published: int
    raw_only_by_type: Mapping[str, int]
    normalized_published: int
    normalization_errors: int
    producer_errors: int


class KafkaIngestionPipeline(Generic[RawMessageT]):
    """Publish each raw provider record before its optional canonical event."""

    def __init__(
        self,
        producer: KafkaIngestionPublisher,
        *,
        raw_topic: str,
        serialize_raw: Callable[[RawMessageT], bytes],
        normalize: Callable[[RawMessageT], MarketEvent | None],
    ) -> None:
        self._producer = producer
        self._raw_topic = raw_topic
        self._serialize_raw = serialize_raw
        self._normalize = normalize
        self._received_by_type: Counter[str] = Counter()
        self._raw_only_by_type: Counter[str] = Counter()
        self._raw_published = 0
        self._normalized_published = 0
        self._normalization_errors = 0
        self._producer_errors = 0

    @property
    def statistics(self) -> IngestionStatistics:
        return IngestionStatistics(
            received_by_type=dict(self._received_by_type),
            raw_published=self._raw_published,
            raw_only_by_type=dict(self._raw_only_by_type),
            normalized_published=self._normalized_published,
            normalization_errors=self._normalization_errors,
            producer_errors=self._producer_errors,
        )

    async def ingest(self, message: RawMessageT) -> None:
        message_type = message.message_type
        symbol = message.symbol.strip().upper()
        self._received_by_type[message_type] += 1
        if not symbol:
            raise ValueError("Provider message symbol must not be empty")

        try:
            raw_payload = self._serialize_raw(message)
        except Exception:
            logger.exception(
                "Could not serialize raw provider message",
                extra={"message_type": message_type, "symbol": symbol},
            )
            raise

        try:
            await asyncio.to_thread(
                self._producer.publish_bytes_and_wait,
                self._raw_topic,
                symbol.encode("utf-8"),
                raw_payload,
            )
        except Exception:
            self._producer_errors += 1
            logger.exception(
                "Raw provider message delivery failed",
                extra={
                    "topic": self._raw_topic,
                    "message_type": message_type,
                    "symbol": symbol,
                },
            )
            raise
        self._raw_published += 1

        try:
            event = self._normalize(message)
        except Exception:
            self._normalization_errors += 1
            logger.exception(
                "Provider message normalization failed",
                extra={"message_type": message_type, "symbol": symbol},
            )
            raise

        if event is None:
            self._raw_only_by_type[message_type] += 1
            logger.info(
                "Provider message retained without canonical publishing",
                extra={"message_type": message_type, "symbol": symbol},
            )
            return

        try:
            await asyncio.to_thread(self._producer.publish_and_wait, event)
        except Exception:
            self._producer_errors += 1
            logger.exception(
                "Canonical market event delivery failed",
                extra={
                    "event_type": event.event_type,
                    "symbol": event.symbol,
                },
            )
            raise
        self._normalized_published += 1
