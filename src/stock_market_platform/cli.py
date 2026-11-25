import argparse
import logging
import sys
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from confluent_kafka import KafkaException
from pydantic import ValidationError

from stock_market_platform.config import load_settings
from stock_market_platform.events import MarketEvent
from stock_market_platform.kafka.admin import KafkaAdmin, get_broker_metadata
from stock_market_platform.kafka.consumer import KafkaEventConsumer
from stock_market_platform.kafka.producer import KafkaEventProducer
from stock_market_platform.kafka.topics import (
    TopicConfigurationError,
    initialize_topics,
)
from stock_market_platform.synthetic import (
    DEFAULT_INSTRUMENTS,
    SyntheticInstrument,
    SyntheticMarketDataGenerator,
)

logger = logging.getLogger(__name__)


def _non_negative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return parsed


def _positive_int(value: str) -> int:
    parsed = _non_negative_int(value)
    if parsed == 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _parse_symbols(value: str) -> tuple[str, ...]:
    symbols = tuple(symbol.strip().upper() for symbol in value.split(","))
    if not symbols or any(not symbol for symbol in symbols):
        raise argparse.ArgumentTypeError("provide a comma-separated symbol list")
    if len(set(symbols)) != len(symbols):
        raise argparse.ArgumentTypeError("symbols must be unique")
    return symbols


def _generate_events(
    generator: SyntheticMarketDataGenerator,
    event_type: str,
    count: int,
    rate: int,
) -> Iterator[MarketEvent]:
    start_time = datetime.now(timezone.utc)
    interval = timedelta(seconds=1 / rate)
    for index in range(count):
        event_time = start_time + interval * index
        symbol = generator.symbols[index % len(generator.symbols)]
        if event_type == "trade":
            event = generator.generate_trade(symbol, event_time)
        elif event_type == "quote":
            event = generator.generate_quote(symbol, event_time)
        elif event_type == "bar":
            event = generator.generate_bar(
                symbol, event_time - timedelta(minutes=1), event_time
            )
        else:
            raise ValueError(f"Unsupported event type: {event_type}")
        yield event


def _make_generator(
    seed: int, symbols: tuple[str, ...]
) -> SyntheticMarketDataGenerator:
    configured = {instrument.symbol: instrument for instrument in DEFAULT_INSTRUMENTS}
    instruments = tuple(
        configured.get(
            symbol,
            SyntheticInstrument(
                symbol=symbol,
                starting_price=Decimal("100"),
                price_bounds=(Decimal("50"), Decimal("150")),
                quantity_bounds=(Decimal("1"), Decimal("100")),
            ),
        )
        for symbol in symbols
    )
    return SyntheticMarketDataGenerator(seed=seed, instruments=instruments)


def _produce(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO)
    symbols = args.symbols or tuple(
        instrument.symbol for instrument in DEFAULT_INSTRUMENTS
    )
    producer: KafkaEventProducer | None = None
    publish_error: Exception | None = None
    flush_error: Exception | None = None
    pending = 0

    try:
        producer = KafkaEventProducer(load_settings())
        generator = _make_generator(args.seed, symbols)
        start = time.monotonic()
        for index, event in enumerate(
            _generate_events(generator, args.type, args.count, args.rate)
        ):
            producer.publish(event)
            producer.poll(0)
            next_send = start + (index + 1) / args.rate
            delay = next_send - time.monotonic()
            if delay > 0 and index + 1 < args.count:
                time.sleep(delay)
    except (
        KafkaException,
        OSError,
        TimeoutError,
        ValueError,
        ValidationError,
        BufferError,
    ) as exc:
        publish_error = exc
    finally:
        if producer is not None:
            try:
                pending = producer.flush(timeout=10)
            except (KafkaException, OSError, TimeoutError) as exc:
                flush_error = exc

    if producer is not None:
        summary = producer.delivery_summary
        print(
            "Delivery summary: "
            f"submitted={summary.submitted} delivered={summary.delivered} "
            f"failed={summary.failed} pending={pending}"
        )
    if flush_error is not None:
        print(f"Kafka producer flush failed: {flush_error}", file=sys.stderr)
        return 1
    if publish_error is not None:
        print(f"Kafka publish failed: {publish_error}", file=sys.stderr)
        return 1
    if producer is not None:
        summary = producer.delivery_summary
        return int(pending > 0 or summary.failed > 0)
    return 1


def _consume(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO)
    consumer: KafkaEventConsumer | None = None
    try:
        consumer = KafkaEventConsumer(
            load_settings(),
            topics=args.topics,
            group_id=args.group_id,
            max_messages=args.max_messages,
            simulate_crash_before_commit=args.simulate_crash_before_commit,
        )
        return consumer.run(timeout=1.0)
    except KeyboardInterrupt:
        if consumer is not None:
            consumer.stop()
        print("Kafka consumer stopped gracefully")
        return 0
    except (KafkaException, OSError, TimeoutError, ValueError) as exc:
        print(f"Kafka consumer failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception as exc:
                print(f"Kafka consumer close failed: {exc}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stock market platform utilities.")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser(
        "check-kafka", help="check the configured Kafka broker connection"
    )
    topics_parser = commands.add_parser("topics", help="manage Kafka topics")
    topics_commands = topics_parser.add_subparsers(dest="topics_command", required=True)
    topics_commands.add_parser("init", help="create and verify required market topics")
    produce_parser = commands.add_parser(
        "produce", help="publish synthetic market events to Kafka"
    )
    produce_parser.add_argument(
        "--type", choices=("trade", "quote", "bar"), required=True
    )
    produce_parser.add_argument("--count", type=_non_negative_int, default=100)
    produce_parser.add_argument("--rate", type=_positive_int, default=10)
    produce_parser.add_argument("--seed", type=int, default=0)
    produce_parser.add_argument(
        "--symbols",
        type=_parse_symbols,
        help="comma-separated instrument symbols (default: AAPL,MSFT,NVDA)",
    )
    consume_parser = commands.add_parser(
        "consume", help="consume and validate market events from Kafka"
    )
    consume_parser.add_argument("--topics", nargs="+", required=True)
    consume_parser.add_argument("--group-id")
    consume_parser.add_argument("--max-messages", type=_positive_int)
    consume_parser.add_argument(
        "--simulate-crash-before-commit",
        action="store_true",
        help="process one event, then exit before storing or committing its offset",
    )
    args = parser.parse_args(argv)

    if args.command == "produce":
        return _produce(args)
    if args.command == "consume":
        return _consume(args)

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
