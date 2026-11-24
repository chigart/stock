from unittest.mock import Mock, patch

import pytest
from confluent_kafka import KafkaException

from stock_market_platform.config import KafkaSettings
from stock_market_platform.kafka.admin import get_broker_metadata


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
