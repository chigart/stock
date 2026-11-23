import time
from uuid import uuid4

import pytest
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import (
    KafkaConnectionError,
    KafkaError,
    KafkaTimeoutError,
    SaslAuthenticationFailedError,
)

from tests.infrastructure.availability import require_any_tcp_endpoint
from tests.infrastructure.config import IntegrationSettings


def test_kafka_produces_and_consumes_an_isolated_message(
    integration_settings: IntegrationSettings,
) -> None:
    settings = integration_settings
    require_any_tcp_endpoint("Kafka", settings.kafka_bootstrap_servers)
    topic = f"integration-test-{uuid4().hex}"
    admin: KafkaAdminClient | None = None
    producer: KafkaProducer | None = None
    consumer: KafkaConsumer | None = None
    topic_created = False

    try:
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=settings.kafka_servers_for_client,
                client_id=f"integration-admin-{uuid4().hex}",
                request_timeout_ms=10000,
            )
        except SaslAuthenticationFailedError as exc:
            pytest.fail(f"Authentication failure connecting to Kafka: {exc}")
        except (KafkaError, OSError) as exc:
            pytest.fail(f"Connection failure connecting to Kafka: {exc}")

        try:
            admin.create_topics(
                [NewTopic(name=topic, num_partitions=1, replication_factor=1)]
            )
            topic_created = True
            producer = KafkaProducer(
                bootstrap_servers=settings.kafka_servers_for_client,
                acks="all",
                request_timeout_ms=10000,
            )
            key = b"integration-test-key"
            value = b"integration-test-value"
            producer.send(topic, key=key, value=value).get(timeout=10)
            producer.flush(timeout=10)

            consumer = KafkaConsumer(
                bootstrap_servers=settings.kafka_servers_for_client,
                group_id=f"integration-consumer-{uuid4().hex}",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                request_timeout_ms=10000,
            )
            consumer.subscribe([topic])
            records = []
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and not records:
                records = [
                    record
                    for partition_records in consumer.poll(
                        timeout_ms=1000, max_records=1
                    ).values()
                    for record in partition_records
                ]

            assert records, (
                "Functional test failure: Kafka did not deliver the produced "
                "message before the timeout"
            )
            assert [(record.key, record.value) for record in records] == [
                (key, value)
            ], "Functional test failure: Kafka returned unexpected message contents"
        except SaslAuthenticationFailedError as exc:
            pytest.fail(f"Authentication failure during Kafka operations: {exc}")
        except (KafkaConnectionError, KafkaTimeoutError) as exc:
            pytest.fail(f"Connection failure during Kafka operations: {exc}")
        except KafkaError as exc:
            pytest.fail(f"Functional test failure during Kafka operations: {exc}")
    finally:
        if consumer is not None:
            consumer.close()
        if producer is not None:
            producer.close()
        if topic_created and admin is not None:
            admin.delete_topics([topic], timeout_ms=10000)
        if admin is not None:
            admin.close()
