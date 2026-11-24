import time
from collections.abc import Mapping, Sequence
from typing import Protocol

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._config import ConfigResource
from confluent_kafka.cimpl import NewTopic

from stock_market_platform.config import KafkaSettings


class PartitionMetadata(Protocol):
    @property
    def replicas(self) -> Sequence[int]: ...


class TopicMetadata(Protocol):
    @property
    def error(self) -> KafkaError | None: ...

    @property
    def partitions(self) -> Mapping[int, PartitionMetadata]: ...


class ClusterMetadata(Protocol):
    topics: Mapping[str, TopicMetadata]


class BrokerInfo(Protocol):
    @property
    def host(self) -> object: ...

    @property
    def port(self) -> object: ...


class BrokerMetadata(Protocol):
    @property
    def brokers(self) -> Mapping[int, BrokerInfo]: ...


class KafkaAdmin:
    def __init__(self, settings: KafkaSettings) -> None:
        self._client = AdminClient(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "client.id": settings.client_id,
            }
        )

    def list_topics(self) -> Mapping[str, TopicMetadata]:
        metadata = self._client.list_topics(timeout=10)
        if metadata is None:
            raise KafkaException("Broker returned no topic metadata")
        return metadata.topics

    def describe_topic(self, name: str) -> TopicMetadata:
        metadata = self._client.list_topics(topic=name, timeout=10)
        if metadata is None:
            raise KafkaException(f"Broker returned no metadata for topic {name!r}")
        topic = metadata.topics.get(name)
        if topic is None:
            raise KafkaException(f"Topic {name!r} does not exist")
        if topic.error is not None:
            raise KafkaException(f"Failed to describe topic {name!r}: {topic.error}")
        return topic

    def topic_exists(self, name: str) -> bool:
        topic = self.list_topics().get(name)
        return topic is not None and topic.error is None

    def get_partition_information(self, name: str) -> Mapping[int, PartitionMetadata]:
        return self.describe_topic(name).partitions

    def get_topic_config(self, name: str) -> Mapping[str, str]:
        resource = ConfigResource("TOPIC", name)
        futures = self._client.describe_configs([resource], request_timeout=10)
        try:
            future = futures.get(resource)
            if future is None:
                raise KafkaException(
                    f"Broker returned no configuration result for topic {name!r}"
                )
            entries = future.result(timeout=10)
        except (KafkaException, TimeoutError) as exc:
            raise KafkaException(
                f"Failed to retrieve configuration for topic {name!r}: {exc}"
            ) from exc
        return {
            key: entry.value or ""
            for key, entry in entries.items()
            if entry.value is not None
        }

    def create_topic(
        self,
        name: str,
        partitions: int,
        replication_factor: int,
        config: Mapping[str, str],
    ) -> bool:
        result = self._client.create_topics(
            [
                NewTopic(
                    name,
                    num_partitions=partitions,
                    replication_factor=replication_factor,
                    config=dict(config),
                )
            ],
            request_timeout=10,
        )
        try:
            future = result.get(name)
            if future is None:
                raise KafkaException(
                    f"Broker returned no creation result for topic {name!r}"
                )
            future.result(timeout=10)
        except KafkaException as exc:
            error = exc.args[0] if exc.args else None
            if (
                isinstance(error, KafkaError)
                and error.code() == KafkaError.TOPIC_ALREADY_EXISTS
            ):
                return False
            raise KafkaException(f"Failed to create topic {name!r}: {exc}") from exc
        except TimeoutError as exc:
            raise TimeoutError(f"Timed out creating topic {name!r}") from exc
        self._wait_for_topic(name)
        return True

    def _wait_for_topic(self, name: str) -> None:
        deadline = time.monotonic() + 10
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Timed out waiting for topic {name!r} metadata")

            metadata = self._client.list_topics(timeout=min(10, remaining))
            if metadata is None:
                raise KafkaException(f"Broker returned no metadata for topic {name!r}")

            topic = metadata.topics.get(name)
            if topic is not None:
                if topic.error is None:
                    return
                if topic.error.code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                    raise KafkaException(
                        f"Failed to retrieve metadata for topic {name!r}: {topic.error}"
                    )

            time.sleep(min(0.1, remaining))


def get_broker_metadata(settings: KafkaSettings) -> BrokerMetadata:
    admin = AdminClient(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": settings.client_id,
        }
    )
    metadata = admin.list_topics(timeout=10)
    if metadata is None:
        raise KafkaException("Broker returned no metadata")
    if not metadata.brokers:
        raise KafkaException("Broker metadata contains no brokers")
    return metadata
