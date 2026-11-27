from collections.abc import Mapping
from dataclasses import dataclass

import pytest
from confluent_kafka import KafkaError

from stock_market_platform.kafka.admin import TopicMetadata
from stock_market_platform.kafka.topics import (
    MARKET_TOPICS,
    OUTPUT_TOPICS,
    RAW_ALPACA_TOPIC,
    REQUIRED_TOPICS,
    RETENTION_MS,
    TopicAdmin,
    TopicConfigurationError,
    initialize_topics,
)


@dataclass
class FakePartition:
    _replicas: tuple[int, ...]

    @property
    def replicas(self) -> tuple[int, ...]:
        return self._replicas


class FakeTopic:
    def __init__(self, partitions: dict[int, FakePartition]) -> None:
        self._partitions = partitions
        self._error: KafkaError | None = None

    @property
    def partitions(self) -> Mapping[int, FakePartition]:
        return self._partitions

    @property
    def error(self) -> KafkaError | None:
        return self._error


class FakeKafkaAdmin:
    def __init__(self) -> None:
        self.topics: dict[str, FakeTopic] = {}
        self.configs: dict[str, dict[str, str]] = {}
        self.operations: list[str] = []

    def topic_exists(self, name: str) -> bool:
        self.operations.append(f"exists:{name}")
        return name in self.topics

    def create_topic(
        self,
        name: str,
        partitions: int,
        replication_factor: int,
        config: Mapping[str, str],
    ) -> bool:
        self.operations.append(f"create:{name}")
        if name in self.topics:
            return False
        self.topics[name] = FakeTopic(
            partitions={
                partition: FakePartition(tuple(range(replication_factor)))
                for partition in range(partitions)
            }
        )
        self.configs[name] = dict(config)
        return True

    def describe_topic(self, name: str) -> TopicMetadata:
        self.operations.append(f"describe:{name}")
        return self.topics[name]

    def get_topic_config(self, name: str) -> Mapping[str, str]:
        self.operations.append(f"config:{name}")
        return self.configs[name]


def test_market_topic_definitions_are_centralized() -> None:
    assert [topic.name for topic in MARKET_TOPICS] == [
        "market.trades",
        "market.quotes",
        "market.bars",
    ]
    assert all(topic.partitions == 3 for topic in MARKET_TOPICS)
    assert all(topic.replication_factor == 1 for topic in MARKET_TOPICS)
    assert all(
        topic.config == {"cleanup.policy": "delete", "retention.ms": RETENTION_MS}
        for topic in MARKET_TOPICS
    )


def test_raw_alpaca_topic_definition_is_centralized() -> None:
    assert RAW_ALPACA_TOPIC.name == "market.raw.alpaca"
    assert RAW_ALPACA_TOPIC.partitions == 3
    assert RAW_ALPACA_TOPIC.replication_factor == 1
    assert RAW_ALPACA_TOPIC.config == {
        "cleanup.policy": "delete",
        "retention.ms": RETENTION_MS,
    }
    assert REQUIRED_TOPICS == (*MARKET_TOPICS, RAW_ALPACA_TOPIC, *OUTPUT_TOPICS)


def test_output_topic_definitions_are_local_and_retained() -> None:
    assert [topic.name for topic in OUTPUT_TOPICS] == [
        "market.processed.trades",
        "market.processed.quotes",
        "market.processed.bars",
        "market.analytics.trade_1m",
        "market.dlq",
    ]
    assert all(topic.partitions == 3 for topic in OUTPUT_TOPICS)
    assert all(topic.replication_factor == 1 for topic in OUTPUT_TOPICS)
    assert all(
        topic.config == {"cleanup.policy": "delete", "retention.ms": RETENTION_MS}
        for topic in OUTPUT_TOPICS
    )


def test_initialize_topics_creates_then_preserves_existing_topics() -> None:
    fake_admin = FakeKafkaAdmin()
    admin: TopicAdmin = fake_admin

    first_result = initialize_topics(admin)
    second_result = initialize_topics(admin)

    assert first_result == tuple((topic.name, True) for topic in REQUIRED_TOPICS)
    assert second_result == tuple((topic.name, False) for topic in REQUIRED_TOPICS)
    assert len(fake_admin.topics) == 9
    assert set(fake_admin.topics) == {topic.name for topic in REQUIRED_TOPICS}
    first_describe = fake_admin.operations.index("describe:market.trades")
    assert all(
        fake_admin.operations.index(f"create:{topic.name}") < first_describe
        for topic in REQUIRED_TOPICS
    )


def test_initialize_topics_reports_existing_configuration_mismatch() -> None:
    admin = FakeKafkaAdmin()
    initialize_topics(admin)
    trade_topic = admin.topics["market.trades"]
    admin.topics["market.trades"] = FakeTopic(
        {
            partition: details
            for partition, details in trade_topic.partitions.items()
            if partition != 2
        }
    )
    admin.configs["market.quotes"]["retention.ms"] = "86400000"

    with pytest.raises(TopicConfigurationError) as error:
        initialize_topics(admin)

    message = str(error.value)
    assert "market.trades: expected 3 partitions, found 2" in message
    assert "market.quotes: expected retention.ms=604800000" in message


def test_initialize_topics_reports_raw_topic_configuration_mismatch() -> None:
    admin = FakeKafkaAdmin()
    initialize_topics(admin)
    admin.configs["market.raw.alpaca"]["cleanup.policy"] = "compact"

    with pytest.raises(TopicConfigurationError, match="market.raw.alpaca"):
        initialize_topics(admin)
