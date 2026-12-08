"""Argument parser construction for the stock-market platform CLI."""

import argparse

from stock_market_platform.historical.cli import add_historical_commands
from stock_market_platform.simulator.cli import add_simulator_commands


def _non_negative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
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


def build_parser() -> argparse.ArgumentParser:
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
    historical_parser = commands.add_parser(
        "historical", help="discover, validate, and ingest historical datasets"
    )
    add_historical_commands(historical_parser)
    simulator_parser = commands.add_parser(
        "simulator", help="run deterministic historical trading simulations"
    )
    add_simulator_commands(simulator_parser)
    return parser
