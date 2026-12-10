"""Provider-agnostic raw-first Kafka ingestion."""

import asyncio
import logging
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Generic, Protocol, TypeVar

from stock_market_platform.events import MarketEvent
from stock_market_platform.observability import (
    INGESTION_CONNECTION_EVENTS,
    INGESTION_ERRORS,
    INGESTION_EVENT_LATENCY,
    INGESTION_LAST_EVENT,
    INGESTION_MESSAGES,
)

logger = logging.getLogger(__name__)
_METRIC_MESSAGE_TYPES = frozenset(
    {
        "trade",
        "quote",
        "minute_bar",
        "updated_bar",
        "trade_correction",
        "trade_cancellation",
        "trade_cancel_error",
    }
)


def _metric_message_type(message_type: str) -> str:
    return message_type if message_type in _METRIC_MESSAGE_TYPES else "other"


class RawIngestionMessage(Protocol):
    symbol: str
    message_type: str
    provider_event_time: datetime
    received_at: datetime


class KafkaIngestionPublisher(Protocol):
    def publish_bytes_and_wait(
        self, topic: str, key: bytes, value: bytes, timeout: float = 10
    ) -> None: ...

    def publish_and_wait(self, event: MarketEvent, timeout: float = 10) -> None: ...


RawMessageT = TypeVar("RawMessageT", bound=RawIngestionMessage)


@dataclass(frozen=True)
class IngestionStatistics:
    received_by_type: Mapping[str, int]
    received_trades: int
    received_quotes: int
    received_bars: int
    received_updates: int
    received_corrections: int
    received_cancellations: int
    raw_published: int
    raw_only_by_type: Mapping[str, int]
    normalized_published: int
    validation_errors: int
    normalization_errors: int
    producer_errors: int
    reconnects: int
    last_event_time: datetime | None
    last_received_at: datetime | None
    last_ingestion_latency: timedelta | None
    disconnect_time: datetime | None
    reconnection_time: datetime | None
    interruption_duration: timedelta | None


class KafkaIngestionPipeline(Generic[RawMessageT]):
    """Publish each raw provider record before its optional canonical event."""

    def __init__(
        self,
        producer: KafkaIngestionPublisher,
        *,
        raw_topic: str,
        serialize_raw: Callable[[RawMessageT], bytes],
        normalize: Callable[[RawMessageT], MarketEvent | None],
        summary_interval_seconds: float = 60,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if summary_interval_seconds <= 0:
            raise ValueError("summary_interval_seconds must be greater than zero")
        self._producer = producer
        self._raw_topic = raw_topic
        self._serialize_raw = serialize_raw
        self._normalize = normalize
        self._summary_interval_seconds = summary_interval_seconds
        self._monotonic = monotonic
        self._last_summary_at = monotonic()
        self._statistics_lock = threading.Lock()
        self._received_by_type: Counter[str] = Counter()
        self._raw_only_by_type: Counter[str] = Counter()
        self._raw_published = 0
        self._normalized_published = 0
        self._normalization_errors = 0
        self._validation_errors = 0
        self._producer_errors = 0
        self._reconnects = 0
        self._last_event_time: datetime | None = None
        self._last_received_at: datetime | None = None
        self._last_ingestion_latency: timedelta | None = None
        self._disconnect_time: datetime | None = None
        self._reconnection_time: datetime | None = None
        self._interruption_duration: timedelta | None = None

    @property
    def statistics(self) -> IngestionStatistics:
        with self._statistics_lock:
            return IngestionStatistics(
                received_by_type=dict(self._received_by_type),
                received_trades=self._received_by_type["trade"],
                received_quotes=self._received_by_type["quote"],
                received_bars=self._received_by_type["minute_bar"],
                received_updates=self._received_by_type["updated_bar"],
                received_corrections=self._received_by_type["trade_correction"],
                received_cancellations=(
                    self._received_by_type["trade_cancellation"]
                    + self._received_by_type["trade_cancel_error"]
                ),
                raw_published=self._raw_published,
                raw_only_by_type=dict(self._raw_only_by_type),
                normalized_published=self._normalized_published,
                validation_errors=self._validation_errors,
                normalization_errors=self._normalization_errors,
                producer_errors=self._producer_errors,
                reconnects=self._reconnects,
                last_event_time=self._last_event_time,
                last_received_at=self._last_received_at,
                last_ingestion_latency=self._last_ingestion_latency,
                disconnect_time=self._disconnect_time,
                reconnection_time=self._reconnection_time,
                interruption_duration=self._interruption_duration,
            )

    def record_validation_error(self, error: Exception) -> None:
        with self._statistics_lock:
            self._validation_errors += 1
        INGESTION_ERRORS.labels(error_type="validation").inc()
        logger.warning("Invalid Alpaca market-data message: %s", error)

    def record_disconnect(self, disconnected_at: datetime) -> None:
        disconnected_at = self._utc(disconnected_at)
        INGESTION_CONNECTION_EVENTS.labels(event="disconnect").inc()
        with self._statistics_lock:
            self._disconnect_time = disconnected_at
            last_event_time = self._last_event_time
            last_received_at = self._last_received_at
        logger.warning(
            "Alpaca stream disconnected; messages may have been missed",
            extra={
                "disconnect_time": disconnected_at.isoformat(),
                "last_event_time": (
                    last_event_time.isoformat() if last_event_time else None
                ),
                "last_received_at": (
                    last_received_at.isoformat() if last_received_at else None
                ),
            },
        )

    def record_reconnect_attempt(self, attempted_at: datetime) -> None:
        INGESTION_CONNECTION_EVENTS.labels(event="reconnect_attempt").inc()
        with self._statistics_lock:
            self._reconnects += 1
            reconnect_number = self._reconnects
        logger.info(
            "Attempting Alpaca stream reconnection",
            extra={
                "reconnect": reconnect_number,
                "attempted_at": self._utc(attempted_at).isoformat(),
            },
        )

    def record_reconnected(self, reconnected_at: datetime) -> None:
        reconnected_at = self._utc(reconnected_at)
        INGESTION_CONNECTION_EVENTS.labels(event="reconnected").inc()
        with self._statistics_lock:
            self._reconnection_time = reconnected_at
            disconnected_at = self._disconnect_time
            if disconnected_at is not None:
                self._interruption_duration = reconnected_at - disconnected_at
            interruption_duration = self._interruption_duration
        if disconnected_at is not None and interruption_duration is not None:
            logger.warning(
                "Alpaca stream reconnected; historical recovery is not guaranteed",
                extra={
                    "reconnection_time": reconnected_at.isoformat(),
                    "interruption_seconds": interruption_duration.total_seconds(),
                },
            )

    async def ingest(self, message: RawMessageT) -> None:
        message_type = message.message_type
        symbol = message.symbol.strip().upper()
        event_time = self._utc(message.provider_event_time)
        received_at = self._utc(message.received_at)
        latency = received_at - event_time
        metric_type = _metric_message_type(message_type)
        INGESTION_MESSAGES.labels(metric_type, "received").inc()
        INGESTION_EVENT_LATENCY.set(latency.total_seconds())
        INGESTION_LAST_EVENT.set(event_time.timestamp())
        with self._statistics_lock:
            self._received_by_type[message_type] += 1
            self._last_event_time = event_time
            self._last_received_at = received_at
            self._last_ingestion_latency = latency
        self._log_periodic_summary()
        if latency < timedelta(0):
            logger.warning(
                "Provider event timestamp is later than local receipt time",
                extra={
                    "message_type": message_type,
                    "symbol": symbol,
                    "ingestion_latency_seconds": latency.total_seconds(),
                },
            )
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
            with self._statistics_lock:
                self._producer_errors += 1
            INGESTION_ERRORS.labels(error_type="producer").inc()
            logger.exception(
                "Raw provider message delivery failed",
                extra={
                    "topic": self._raw_topic,
                    "message_type": message_type,
                    "symbol": symbol,
                },
            )
            raise
        with self._statistics_lock:
            self._raw_published += 1
        INGESTION_MESSAGES.labels(metric_type, "raw_published").inc()

        try:
            event = self._normalize(message)
        except Exception:
            with self._statistics_lock:
                self._normalization_errors += 1
                self._validation_errors += 1
            INGESTION_ERRORS.labels(error_type="normalization").inc()
            logger.exception(
                "Provider message normalization failed",
                extra={"message_type": message_type, "symbol": symbol},
            )
            raise

        if event is None:
            with self._statistics_lock:
                self._raw_only_by_type[message_type] += 1
            INGESTION_MESSAGES.labels(metric_type, "raw_only").inc()
            logger.info(
                "Provider message retained without canonical publishing",
                extra={"message_type": message_type, "symbol": symbol},
            )
            return

        try:
            await asyncio.to_thread(self._producer.publish_and_wait, event)
        except Exception:
            with self._statistics_lock:
                self._producer_errors += 1
            INGESTION_ERRORS.labels(error_type="producer").inc()
            logger.exception(
                "Canonical market event delivery failed",
                extra={
                    "event_type": event.event_type,
                    "symbol": event.symbol,
                },
            )
            raise
        with self._statistics_lock:
            self._normalized_published += 1
        INGESTION_MESSAGES.labels(metric_type, "normalized_published").inc()

    @staticmethod
    def _utc(value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Ingestion timestamps must include a timezone")
        return value.astimezone(timezone.utc)

    def _log_periodic_summary(self) -> None:
        now = self._monotonic()
        with self._statistics_lock:
            if now - self._last_summary_at < self._summary_interval_seconds:
                return
            self._last_summary_at = now
        self.log_summary()

    def log_summary(self) -> None:
        statistics = self.statistics
        logger.info(
            "Ingestion statistics: trades=%s quotes=%s bars=%s updates=%s "
            "corrections=%s cancellations=%s raw_published=%s "
            "normalized_published=%s validation_errors=%s producer_errors=%s "
            "reconnects=%s last_ingestion_latency_ms=%s",
            statistics.received_trades,
            statistics.received_quotes,
            statistics.received_bars,
            statistics.received_updates,
            statistics.received_corrections,
            statistics.received_cancellations,
            statistics.raw_published,
            statistics.normalized_published,
            statistics.validation_errors,
            statistics.producer_errors,
            statistics.reconnects,
            (
                statistics.last_ingestion_latency.total_seconds() * 1000
                if statistics.last_ingestion_latency is not None
                else None
            ),
        )
