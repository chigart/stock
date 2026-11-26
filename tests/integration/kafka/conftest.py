from collections.abc import Iterator
from uuid import uuid4

import pytest
from confluent_kafka.admin import AdminClient

from stock_market_platform.config import KafkaSettings
from tests.infrastructure.availability import require_any_tcp_endpoint
from tests.infrastructure.config import IntegrationSettings


@pytest.fixture
def kafka_settings(integration_settings: IntegrationSettings) -> KafkaSettings:
    return KafkaSettings(
        bootstrap_servers=",".join(integration_settings.kafka_servers_for_client),
        client_id=f"phase10-test-{uuid4().hex}",
    )


@pytest.fixture
def temporary_topic(
    kafka_settings: KafkaSettings, integration_settings: IntegrationSettings
) -> Iterator[str]:
    topic = f"phase10-integration-{uuid4().hex}"
    require_any_tcp_endpoint("Kafka", integration_settings.kafka_bootstrap_servers)
    yield topic

    client = AdminClient(
        {
            "bootstrap.servers": kafka_settings.bootstrap_servers,
            "client.id": f"{kafka_settings.client_id}-cleanup",
        }
    )
    metadata = client.list_topics(timeout=10)
    if topic in metadata.topics and metadata.topics[topic].error is None:
        futures = client.delete_topics([topic], operation_timeout=10)
        futures[topic].result(timeout=10)


@pytest.fixture
def temporary_topics(
    kafka_settings: KafkaSettings, integration_settings: IntegrationSettings
) -> Iterator[tuple[str, ...]]:
    topics = tuple(f"phase9-ingestion-{uuid4().hex}-{index}" for index in range(4))
    yield topics

    client = AdminClient(
        {
            "bootstrap.servers": kafka_settings.bootstrap_servers,
            "client.id": f"{kafka_settings.client_id}-cleanup",
        }
    )
    metadata = client.list_topics(timeout=10)
    existing = [
        topic
        for topic in topics
        if topic in metadata.topics and metadata.topics[topic].error is None
    ]
    if existing:
        futures = client.delete_topics(existing, operation_timeout=10)
        for future in futures.values():
            future.result(timeout=10)
