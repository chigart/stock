from collections.abc import Mapping
from typing import Protocol

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

from stock_market_platform.config import KafkaSettings


class BrokerInfo(Protocol):
    @property
    def host(self) -> object: ...

    @property
    def port(self) -> object: ...


class BrokerMetadata(Protocol):
    @property
    def brokers(self) -> Mapping[int, BrokerInfo]: ...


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
