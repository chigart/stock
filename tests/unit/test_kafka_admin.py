from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin._config import ConfigResource

from stock_market_platform.config import KafkaSettings
from stock_market_platform.kafka.admin import KafkaAdmin, get_broker_metadata


def test_get_broker_metadata_uses_configured_client_settings() -> None:
    broker = Mock(host="localhost", port=9092)
    metadata = Mock(error=None, brokers={1: broker})
    admin = Mock()
    admin.list_topics.return_value = metadata
    settings = KafkaSettings(
        bootstrap_servers="localhost:9092", client_id="test-client"
    )

    with patch(
        "stock_market_platform.kafka.admin.AdminClient", return_value=admin
    ) as admin_client:
        result = get_broker_metadata(settings)

    admin_client.assert_called_once_with(
        {"bootstrap.servers": "localhost:9092", "client.id": "test-client"}
    )
    admin.list_topics.assert_called_once_with(timeout=10)
    assert result is metadata


def test_get_broker_metadata_fails_when_broker_returns_no_brokers() -> None:
    admin = Mock()
    admin.list_topics.return_value = Mock(brokers={})

    with (
        patch("stock_market_platform.kafka.admin.AdminClient", return_value=admin),
        pytest.raises(KafkaException, match="contains no brokers"),
    ):
        get_broker_metadata(KafkaSettings())


def test_create_topic_waits_for_admin_result() -> None:
    future = Mock()
    admin = Mock()
    admin.create_topics.return_value = {"market.trades": future}
    admin.list_topics.side_effect = [
        SimpleNamespace(
            topics={
                "market.trades": SimpleNamespace(
                    error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
                )
            }
        ),
        SimpleNamespace(topics={"market.trades": SimpleNamespace(error=None)}),
    ]

    with patch("stock_market_platform.kafka.admin.AdminClient", return_value=admin):
        kafka_admin = KafkaAdmin(KafkaSettings())

    assert kafka_admin.create_topic(
        "market.trades", 3, 1, {"retention.ms": "604800000"}
    )
    admin.create_topics.assert_called_once()
    future.result.assert_called_once_with(timeout=10)
    assert admin.list_topics.call_count == 2


def test_create_topic_leaves_existing_topic_unchanged() -> None:
    future = Mock()
    future.result.side_effect = KafkaException(
        KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)
    )
    admin = Mock()
    admin.create_topics.return_value = {"market.trades": future}

    with patch("stock_market_platform.kafka.admin.AdminClient", return_value=admin):
        kafka_admin = KafkaAdmin(KafkaSettings())

    assert not kafka_admin.create_topic("market.trades", 3, 1, {})


def test_topic_inspection_returns_metadata_and_configuration() -> None:
    partition = SimpleNamespace(replicas=[1], error=None)
    topic = SimpleNamespace(partitions={0: partition}, error=None)
    metadata = SimpleNamespace(topics={"market.trades": topic})
    config_future = Mock()
    config_future.result.return_value = {
        "cleanup.policy": SimpleNamespace(value="delete"),
        "retention.ms": SimpleNamespace(value="604800000"),
    }
    admin = Mock()
    admin.list_topics.return_value = metadata
    resource = ConfigResource("TOPIC", "market.trades")
    admin.describe_configs.return_value = {
        resource: config_future,
    }

    with patch("stock_market_platform.kafka.admin.AdminClient", return_value=admin):
        kafka_admin = KafkaAdmin(KafkaSettings())

    assert kafka_admin.list_topics() == metadata.topics
    assert kafka_admin.describe_topic("market.trades") is topic
    assert kafka_admin.topic_exists("market.trades")
    assert kafka_admin.get_partition_information("market.trades") == {0: partition}
    assert kafka_admin.get_topic_config("market.trades") == {
        "cleanup.policy": "delete",
        "retention.ms": "604800000",
    }
    config_future.result.assert_called_once_with(timeout=10)
