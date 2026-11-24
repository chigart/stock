import argparse
import sys

from confluent_kafka import KafkaException
from pydantic import ValidationError

from stock_market_platform.config import load_settings
from stock_market_platform.kafka.admin import KafkaAdmin, get_broker_metadata
from stock_market_platform.kafka.topics import (
    TopicConfigurationError,
    initialize_topics,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stock market platform utilities.")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser(
        "check-kafka", help="check the configured Kafka broker connection"
    )
    topics_parser = commands.add_parser("topics", help="manage Kafka topics")
    topics_commands = topics_parser.add_subparsers(dest="topics_command", required=True)
    topics_commands.add_parser("init", help="create and verify required market topics")
    args = parser.parse_args(argv)

    try:
        settings = load_settings()
        if args.command == "topics":
            initialized = initialize_topics(KafkaAdmin(settings))
            for name, created in initialized:
                status = "Created" if created else "Verified existing"
                print(f"{status} topic {name}")
            return 0

        metadata = get_broker_metadata(settings)
    except (
        OSError,
        KafkaException,
        TimeoutError,
        ValidationError,
        TopicConfigurationError,
    ) as exc:
        message = (
            "Kafka topic initialization failed"
            if args.command == "topics"
            else "Kafka connection check failed"
        )
        print(f"{message}: {exc}", file=sys.stderr)
        return 1

    print("Kafka brokers:")
    for broker_id, broker in sorted(metadata.brokers.items()):
        print(f"  {broker_id}: {broker.host}:{broker.port}")
    return 0
