"""CLI commands for local historical-dataset workflows."""

import argparse
import json
import logging
import sys
from pathlib import Path

from clickhouse_connect.driver.exceptions import ClickHouseError
from pydantic import BaseModel, ValidationError

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import load_clickhouse_settings
from stock_market_platform.historical import (
    DEFAULT_RAW_DATA_DIR,
    DatasetInventory,
    HistoricalClickHouseIngestor,
    analyze_dataset,
    discover_dataset,
    get_ingestion_status,
    write_json_report,
)

logger = logging.getLogger(__name__)


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _add_selection_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_RAW_DATA_DIR,
        help=f"raw dataset directory (default: {DEFAULT_RAW_DATA_DIR})",
    )
    parser.add_argument("--categories", nargs="+")
    parser.add_argument("--symbols", nargs="+")
    parser.add_argument(
        "--files",
        nargs="+",
        help="root-relative CSV paths to include",
    )
    parser.add_argument("--output", type=Path, help="write the JSON result to this path")


def add_historical_commands(parser: argparse.ArgumentParser) -> None:
    subcommands = parser.add_subparsers(dest="historical_command", required=True)
    for name, help_text in (
        ("discover", "inventory matching historical CSV files"),
        ("validate", "validate selected historical data"),
        ("report", "write a dataset quality report"),
        ("ingest", "ingest normalized historical bars into ClickHouse"),
        ("status", "show ClickHouse ingestion checkpoints"),
    ):
        command = subcommands.add_parser(name, help=help_text)
        _add_selection_options(command)
        if name == "ingest":
            command.add_argument(
                "--batch-size",
                type=_positive_int,
                help="rows per ClickHouse insert (default: ClickHouse setting)",
            )


def _inventory(args: argparse.Namespace) -> DatasetInventory:
    return discover_dataset(
        args.root,
        categories=args.categories,
        symbols=args.symbols,
        files=args.files,
    )


def _emit_model(report: BaseModel, output_path: Path | None) -> None:
    if output_path is None:
        print(report.model_dump_json(indent=2))
    else:
        write_json_report(report, output_path)
        print(f"Wrote JSON report to {output_path}")


def _discover(args: argparse.Namespace) -> int:
    inventory = _inventory(args)
    _emit_model(inventory, args.output)
    return 0


def _quality_report(
    args: argparse.Namespace, *, fail_on_invalid: bool
) -> int:
    report = analyze_dataset(_inventory(args))
    _emit_model(report, args.output)
    return int(fail_on_invalid and (report.invalid_rows > 0 or report.file_errors > 0))


def _ingest(args: argparse.Namespace) -> int:
    inventory = _inventory(args)
    settings = load_clickhouse_settings()
    client = ClickHouseClient(settings)
    try:
        report = HistoricalClickHouseIngestor(
            client,
            batch_size=args.batch_size or settings.insert_batch_size,
        ).ingest(inventory)
    finally:
        client.close()

    _emit_model(report, args.output)
    return int(report.invalid_rows > 0 or report.file_errors > 0)


def _status(args: argparse.Namespace) -> int:
    settings = load_clickhouse_settings()
    client = ClickHouseClient(settings)
    try:
        statuses = get_ingestion_status(
            client,
            dataset_root=str(args.root.expanduser().resolve()),
        )
    finally:
        client.close()

    serialized = json.dumps(
        [status.model_dump(mode="json") for status in statuses],
        indent=2,
    )
    if args.output is None:
        print(serialized)
    else:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(serialized + "\n", encoding="utf-8")
        print(f"Wrote JSON report to {args.output}")
    return 0


def run_historical_command(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO)
    try:
        if args.historical_command == "discover":
            return _discover(args)
        if args.historical_command == "validate":
            return _quality_report(args, fail_on_invalid=True)
        if args.historical_command == "report":
            return _quality_report(args, fail_on_invalid=False)
        if args.historical_command == "ingest":
            return _ingest(args)
        if args.historical_command == "status":
            return _status(args)
        raise ValueError(f"Unsupported historical command: {args.historical_command}")
    except (
        ClickHouseError,
        OSError,
        RuntimeError,
        TimeoutError,
        ValidationError,
        ValueError,
    ) as error:
        print(f"Historical {args.historical_command} failed: {error}", file=sys.stderr)
        logger.exception(
            "Historical dataset command failed",
            extra={"command": args.historical_command},
        )
        return 1
