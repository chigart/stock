import argparse
import logging
import signal
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import FrameType

from clickhouse_connect.driver.exceptions import ClickHouseError
from confluent_kafka import KafkaException
from pydantic import ValidationError

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import (
    load_clickhouse_settings,
    load_settings,
    load_spark_settings,
)
from stock_market_platform.events import MarketEvent
from stock_market_platform.ingestion.application import AlpacaIngestionApplication
from stock_market_platform.kafka.admin import KafkaAdmin, get_broker_metadata
from stock_market_platform.kafka.consumer import KafkaEventConsumer
from stock_market_platform.kafka.producer import (
    KafkaDeliveryError,
    KafkaEventProducer,
)
from stock_market_platform.kafka.topics import (
    TopicConfigurationError,
    initialize_topics,
)
from stock_market_platform.providers.alpaca.client import AlpacaClient
from stock_market_platform.providers.alpaca.config import (
    AlpacaConfigurationError,
    AlpacaSettings,
    load_alpaca_settings,
)
from stock_market_platform.providers.alpaca.exceptions import AlpacaProviderError
from stock_market_platform.providers.alpaca.mapper import AlpacaProviderMessage
from stock_market_platform.providers.alpaca.normalizer import (
    normalize_alpaca_message,
)
from stock_market_platform.spark.application import run_streaming_application
from stock_market_platform.stream_process import (
    StreamProcessError,
    active_stream_pid,
    run_stream_process,
    stop_stream_process,
)
from stock_market_platform.synthetic import (
    DEFAULT_INSTRUMENTS,
    SyntheticInstrument,
    SyntheticMarketDataGenerator,
)

logger = logging.getLogger(__name__)

SignalHandler = signal.Handlers | Callable[[int, FrameType | None], object] | int | None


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


def _ingestion_settings(args: argparse.Namespace) -> AlpacaSettings:
    settings = load_alpaca_settings()
    values = settings.model_dump()
    if args.symbols is not None:
        values["symbols"] = args.symbols
    if args.channels is not None:
        values["channels"] = args.channels
    if args.test_stream:
        values["stream_mode"] = "test"
        if args.symbols is None:
            values["symbols"] = ("FAKEPACA",)
    return AlpacaSettings.model_validate(values)


def _run_alpaca_dry_run(settings: AlpacaSettings) -> int:
    messages_by_type: Counter[str] = Counter()
    client: AlpacaClient | None = None
    prior_handlers: dict[signal.Signals, SignalHandler] = {}
    failure: Exception | None = None

    async def inspect_message(message: AlpacaProviderMessage) -> None:
        normalize_alpaca_message(message)
        messages_by_type[message.message_type] += 1

    def stop_stream(signum: int, _frame: FrameType | None) -> None:
        del _frame
        logger.info(
            "Dry-run shutdown signal received",
            extra={"signal": signal.Signals(signum).name},
        )
        if client is not None:
            client.stop()

    try:
        client = AlpacaClient(settings, inspect_message)
        for signum in (signal.SIGINT, signal.SIGTERM):
            prior_handlers[signum] = signal.getsignal(signum)
            signal.signal(signum, stop_stream)
        print(
            "Alpaca dry-run listening: "
            f"mode={settings.stream_mode} feed={settings.feed} "
            f"symbols={','.join(settings.symbols)} "
            f"channels={','.join(settings.channels)}"
        )
        client.run()
    except KeyboardInterrupt:
        if client is not None:
            client.stop()
    except (
        AlpacaProviderError,
        OSError,
        TimeoutError,
        ValueError,
        ValidationError,
    ) as exc:
        failure = exc
    finally:
        if client is not None:
            client.stop()
        for signum, handler in prior_handlers.items():
            signal.signal(signum, handler)

    message_count = sum(messages_by_type.values())
    counts = ", ".join(
        f"{message_type}={count}"
        for message_type, count in sorted(messages_by_type.items())
    )
    print(
        f"Dry-run summary: messages={message_count}"
        + (f" ({counts})" if counts else "")
    )
    if failure is not None:
        print(f"Alpaca dry-run failed: {failure}", file=sys.stderr)
        return 1
    return 0


def _ingest_alpaca(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO)
    try:
        alpaca_settings = _ingestion_settings(args)
    except ValidationError as exc:
        details = "; ".join(
            error["msg"] for error in exc.errors(include_input=False, include_url=False)
        )
        print(f"Alpaca configuration failed: {details}", file=sys.stderr)
        return 1
    except (AlpacaConfigurationError, ValueError) as exc:
        print(f"Alpaca configuration failed: {exc}", file=sys.stderr)
        return 1

    if args.dry_run:
        return _run_alpaca_dry_run(alpaca_settings)

    try:
        application = AlpacaIngestionApplication(
            alpaca_settings,
            load_settings(),
        )
        application.run()
    except KeyboardInterrupt:
        print("Alpaca ingestion stopped gracefully")
        return 0
    except (
        AlpacaProviderError,
        KafkaDeliveryError,
        KafkaException,
        OSError,
        TimeoutError,
        ValidationError,
        ValueError,
    ) as exc:
        print(f"Alpaca ingestion failed: {exc}", file=sys.stderr)
        return 1
    return 0


def _stream() -> int:
    logging.basicConfig(level=logging.INFO)
    try:
        initialized = initialize_topics(KafkaAdmin(load_settings()))
        for name, created in initialized:
            status = "Created" if created else "Verified existing"
            logger.info("%s Kafka topic %s", status, name)
        return run_streaming_application(load_spark_settings())
    except (
        ImportError,
        KafkaException,
        OSError,
        RuntimeError,
        TimeoutError,
        TopicConfigurationError,
        ValidationError,
        ValueError,
    ) as exc:
        print(f"Spark streaming application failed: {exc}", file=sys.stderr)
        return 1


def _initialize_clickhouse() -> int:
    logging.basicConfig(level=logging.INFO)
    client: ClickHouseClient | None = None
    try:
        client = ClickHouseClient(load_clickhouse_settings())
        client.initialize_schema()
    except (
        ClickHouseError,
        OSError,
        RuntimeError,
        TimeoutError,
        ValidationError,
        ValueError,
    ) as exc:
        print(f"ClickHouse schema initialization failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if client is not None:
            client.close()

    print("ClickHouse schema initialized")
    return 0


def _start_stream() -> int:
    try:
        return run_stream_process(_stream)
    except (OSError, StreamProcessError) as exc:
        print(f"Spark streaming process failed: {exc}", file=sys.stderr)
        return 1


def _stream_status() -> int:
    try:
        pid = active_stream_pid()
    except (OSError, StreamProcessError) as exc:
        print(f"Could not check Spark streaming status: {exc}", file=sys.stderr)
        return 1
    if pid is None:
        print("Spark streaming is not running")
        return 1
    print(f"Spark streaming process is running (PID {pid})")
    return 0


def _stop_stream() -> int:
    try:
        stopped = stop_stream_process()
    except (OSError, StreamProcessError) as exc:
        print(f"Could not stop Spark streaming: {exc}", file=sys.stderr)
        return 1
    if not stopped:
        print("Spark streaming is not running or did not stop in time")
        return 1
    print("Spark streaming stopped gracefully")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stock market platform utilities.")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser(
        "check-kafka", help="check the configured Kafka broker connection"
    )
    stream_parser = commands.add_parser(
        "stream", help="run Spark Structured Streaming market-data processing"
    )
    stream_commands = stream_parser.add_subparsers(dest="stream_command", required=True)
    stream_commands.add_parser("start", help="start Spark stream processing")
    stream_commands.add_parser("status", help="show Spark stream process status")
    stream_commands.add_parser("stop", help="stop Spark stream processing")
    clickhouse_parser = commands.add_parser("clickhouse", help="manage ClickHouse")
    clickhouse_commands = clickhouse_parser.add_subparsers(
        dest="clickhouse_command", required=True
    )
    clickhouse_commands.add_parser(
        "init", help="initialize the versioned ClickHouse schema"
    )
    topics_parser = commands.add_parser("topics", help="manage Kafka topics")
    topics_commands = topics_parser.add_subparsers(dest="topics_command", required=True)
    topics_commands.add_parser("init", help="create and verify required Kafka topics")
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
    ingest_parser = commands.add_parser("ingest", help="ingest provider market data")
    ingest_commands = ingest_parser.add_subparsers(
        dest="ingest_provider", required=True
    )
    alpaca_parser = ingest_commands.add_parser(
        "alpaca", help="ingest Alpaca stock market data"
    )
    alpaca_parser.add_argument(
        "--symbols",
        nargs="+",
        help="stock symbols (default: ALPACA_SYMBOLS or AAPL MSFT NVDA)",
    )
    alpaca_parser.add_argument(
        "--channels",
        nargs="+",
        choices=("trades", "quotes", "bars"),
        help="channels to subscribe to (default: trades quotes bars)",
    )
    alpaca_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate and summarize messages without publishing to Kafka",
    )
    alpaca_parser.add_argument(
        "--test-stream",
        action="store_true",
        help="use Alpaca's FAKEPACA test stream instead of live market data",
    )
    args = parser.parse_args(argv)

    if args.command == "produce":
        return _produce(args)
    if args.command == "consume":
        return _consume(args)
    if args.command == "ingest":
        return _ingest_alpaca(args)
    if args.command == "stream":
        if args.stream_command == "start":
            return _start_stream()
        if args.stream_command == "status":
            return _stream_status()
        if args.stream_command == "stop":
            return _stop_stream()
    if args.command == "clickhouse" and args.clickhouse_command == "init":
        return _initialize_clickhouse()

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
