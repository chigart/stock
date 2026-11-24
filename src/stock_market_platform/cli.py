import argparse
import sys

from confluent_kafka import KafkaException
from pydantic import ValidationError

from stock_market_platform.config import load_settings
from stock_market_platform.kafka.admin import get_broker_metadata


def main() -> int:
    parser = argparse.ArgumentParser(description="Stock market platform utilities.")
    parser.add_argument(
        "command",
        nargs="?",
        choices=["check-kafka"],
        default="check-kafka",
        help="check the configured Kafka broker connection",
    )
    parser.parse_args()

    try:
        settings = load_settings()
        metadata = get_broker_metadata(settings)
    except (OSError, KafkaException, TimeoutError, ValidationError) as exc:
        print(f"Kafka connection check failed: {exc}", file=sys.stderr)
        return 1

    print("Kafka brokers:")
    for broker_id, broker in sorted(metadata.brokers.items()):
        print(f"  {broker_id}: {broker.host}:{broker.port}")
    return 0
