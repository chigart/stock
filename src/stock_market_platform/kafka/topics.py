from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from stock_market_platform.config import KafkaSettings
from stock_market_platform.kafka.admin import (
    KafkaAdmin,
    TopicMetadata,
)

RETENTION_MS = "604800000"


@dataclass(frozen=True)
class TopicDefinition:
    name: str
    partitions: int
    replication_factor: int
    config: Mapping[str, str]


MARKET_TOPICS = (
    TopicDefinition(
        name="market.trades",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
    TopicDefinition(
        name="market.quotes",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
    TopicDefinition(
        name="market.bars",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
)

RAW_ALPACA_TOPIC = TopicDefinition(
    name="market.raw.alpaca",
    partitions=3,
    replication_factor=1,
    config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
)

OUTPUT_TOPICS = (
    TopicDefinition(
        name="market.processed.trades",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
    TopicDefinition(
        name="market.processed.quotes",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
    TopicDefinition(
        name="market.processed.bars",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
    TopicDefinition(
        name="market.analytics.trade_1m",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
    TopicDefinition(
        name="market.dlq",
        partitions=3,
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": RETENTION_MS},
    ),
)

REQUIRED_TOPICS = (*MARKET_TOPICS, RAW_ALPACA_TOPIC, *OUTPUT_TOPICS)


class TopicConfigurationError(RuntimeError):
    """Raised when an existing required topic differs from its definition."""


class TopicAdmin(Protocol):
    def topic_exists(self, name: str) -> bool: ...

    def create_topic(
        self,
        name: str,
        partitions: int,
        replication_factor: int,
        config: Mapping[str, str],
    ) -> bool: ...

    def describe_topic(self, name: str) -> TopicMetadata: ...

    def get_topic_config(self, name: str) -> Mapping[str, str]: ...


def initialize_topics(
    admin: TopicAdmin,
) -> tuple[tuple[str, bool], ...]:
    initialized: list[tuple[str, bool]] = []
    mismatches: list[str] = []

    for definition in REQUIRED_TOPICS:
        created = False
        if not admin.topic_exists(definition.name):
            created = admin.create_topic(
                definition.name,
                definition.partitions,
                definition.replication_factor,
                definition.config,
            )
        initialized.append((definition.name, created))

    for definition in REQUIRED_TOPICS:
        topic = admin.describe_topic(definition.name)
        actual_config = admin.get_topic_config(definition.name)

        actual_partitions = len(topic.partitions)
        if actual_partitions != definition.partitions:
            mismatches.append(
                f"{definition.name}: expected {definition.partitions} partitions, "
                f"found {actual_partitions}"
            )

        actual_replication_factors = {
            len(partition.replicas) for partition in topic.partitions.values()
        }
        if actual_replication_factors != {definition.replication_factor}:
            mismatches.append(
                f"{definition.name}: expected replication factor "
                f"{definition.replication_factor}, found "
                f"{sorted(actual_replication_factors)}"
            )

        for key, expected_value in definition.config.items():
            actual_value = actual_config.get(key)
            if actual_value != expected_value:
                mismatches.append(
                    f"{definition.name}: expected {key}={expected_value}, "
                    f"found {actual_value!r}"
                )

    if mismatches:
        raise TopicConfigurationError(
            "Kafka topic configuration mismatch:\n- " + "\n- ".join(mismatches)
        )
    return tuple(initialized)


def initialize_market_topics(
    settings: KafkaSettings,
) -> tuple[tuple[str, bool], ...]:
    return initialize_topics(KafkaAdmin(settings))
