"""Read-only access to the raw Alpaca Kafka topic."""

import logging
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from stock_market_platform.dashboard_api.integrations import IntegrationUnavailable
from stock_market_platform.dashboard_api.settings import DashboardSettings
from stock_market_platform.providers.alpaca.raw import deserialize_raw_message

logger = logging.getLogger(__name__)


class KafkaTestStreamReader:
    """Read a bounded tail of raw Alpaca records without committing offsets."""

    def __init__(self, settings: DashboardSettings) -> None:
        self._settings = settings

    def recent_test_events(self) -> list[dict[str, object]]:
        consumer: Consumer | None = None
        try:
            consumer = Consumer(
                {
                    "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                    "client.id": "stock-dashboard-test-stream-reader",
                    "group.id": f"stock-dashboard-read-{uuid4().hex}",
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "auto.offset.reset": "latest",
                }
            )
            metadata = consumer.list_topics(
                "market.raw.alpaca",
                timeout=self._settings.request_timeout_seconds,
            )
            topic = metadata.topics.get("market.raw.alpaca")
            if topic is None or topic.error is not None:
                raise IntegrationUnavailable("Alpaca raw Kafka topic is unavailable")
            assignments: list[TopicPartition] = []
            for partition in topic.partitions:
                topic_partition = TopicPartition("market.raw.alpaca", partition)
                low, high = consumer.get_watermark_offsets(
                    topic_partition,
                    timeout=self._settings.request_timeout_seconds,
                )
                start = max(low, high - self._settings.max_raw_events)
                assignments.append(TopicPartition("market.raw.alpaca", partition, start))
            consumer.assign(assignments)
            deadline = time.monotonic() + self._settings.request_timeout_seconds
            records: list[dict[str, object]] = []
            while len(records) < self._settings.max_raw_events:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                message = consumer.poll(min(0.1, remaining))
                if message is None:
                    continue
                message_error = message.error()
                if message_error is not None:
                    if message_error.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise IntegrationUnavailable("Kafka raw-topic read failed")
                message_value = message.value()
                if message_value is None:
                    logger.warning("Ignoring malformed raw Alpaca Kafka record")
                    continue
                try:
                    raw = deserialize_raw_message(message_value)
                except (TypeError, ValueError):
                    logger.warning("Ignoring malformed raw Alpaca Kafka record")
                    continue
                if raw.stream_mode != "test":
                    continue
                records.append(
                    {
                        "message_type": raw.message_type,
                        "symbol": raw.symbol,
                        "provider_event_time": raw.provider_event_time.isoformat(),
                        "received_at": raw.received_at.isoformat(),
                        "stream_mode": raw.stream_mode,
                        "raw_only": True,
                    }
                )
        except IntegrationUnavailable:
            raise
        except (KafkaException, OSError, TimeoutError) as error:
            logger.warning("Kafka raw-topic read failed", exc_info=error)
            raise IntegrationUnavailable("Kafka raw-topic read failed") from error
        finally:
            if consumer is not None:
                consumer.close()
        records.sort(key=lambda record: str(record["received_at"]), reverse=True)
        return records
