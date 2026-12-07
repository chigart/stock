"""CLI commands for local historical-dataset workflows."""

import argparse
import json
import logging
import sys
from pathlib import Path

from clickhouse_connect.driver.exceptions import ClickHouseError
from pydantic import BaseModel, ValidationError

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import (
    load_clickhouse_settings,
    load_data_lake_settings,
)
from stock_market_platform.historical import (
    DEFAULT_RAW_DATA_DIR,
    BronzeParquetIngestor,
    DatasetInventory,
    HistoricalClickHouseIngestor,
    SilverParquetTransformer,
    analyze_dataset,
    discover_dataset,
    get_ingestion_status,
    load_silver_to_clickhouse,
    run_historical_pipeline,
    write_json_report,
)
from stock_market_platform.historical.marts import refresh_marts

logger = logging.getLogger(__name__)


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _sample_fraction(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            "must be a number between zero and one"
        ) from error
    if not 0 < parsed <= 1:
        raise argparse.ArgumentTypeError("must be greater than zero and at most one")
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
    parser.add_argument(
        "--output", type=Path, help="write the JSON result to this path"
    )


def _add_lake_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--lake-root",
        type=Path,
        help="data lake root (default: DATA_LAKE_ROOT or project data/)",
    )
    parser.add_argument(
        "--batch-size",
        type=_positive_int,
        default=10_000,
        help="rows per Parquet or ClickHouse batch (default: 10000)",
    )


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
    bronze_parser = subcommands.add_parser(
        "bronze", help="ingest immutable source rows into Bronze Parquet"
    )
    _add_selection_options(bronze_parser)
    _add_lake_options(bronze_parser)
    bronze_parser.add_argument(
        "--sample-fraction",
        type=_sample_fraction,
        default=1.0,
        help="deterministic fraction of source rows to ingest (default: 1.0)",
    )
    for name, help_text in (
        ("silver", "transform Bronze records into canonical Silver Parquet"),
        ("warehouse", "load Silver data into ClickHouse Core"),
    ):
        command = subcommands.add_parser(name, help=help_text)
        _add_lake_options(command)
    subcommands.add_parser("marts", help="refresh ClickHouse analytical marts")
    run_parser = subcommands.add_parser(
        "run", help="run the historical lake-to-ClickHouse marts flow"
    )
    _add_selection_options(run_parser)
    _add_lake_options(run_parser)
    run_parser.add_argument(
        "--sample-fraction",
        type=_sample_fraction,
        default=1.0,
        help="deterministic fraction of source rows to ingest (default: 1.0)",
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


def _quality_report(args: argparse.Namespace, *, fail_on_invalid: bool) -> int:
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


def _lake_root(args: argparse.Namespace) -> Path:
    return args.lake_root or load_data_lake_settings().root


def _bronze(args: argparse.Namespace) -> int:
    report = BronzeParquetIngestor(
        root=_lake_root(args),
        batch_size=args.batch_size,
    ).ingest(
        _inventory(args),
        sample_fraction=args.sample_fraction,
    )
    _emit_model(report, args.output)
    return 0


def _silver(args: argparse.Namespace) -> int:
    report = SilverParquetTransformer(
        root=_lake_root(args),
        batch_size=args.batch_size,
    ).transform()
    _emit_model(report, None)
    return int(report.invalid_rows > 0 or report.duplicate_rows > 0)


def _warehouse(args: argparse.Namespace) -> int:
    client = ClickHouseClient(load_clickhouse_settings())
    try:
        client.initialize_schema()
        report = load_silver_to_clickhouse(
            client,
            root=_lake_root(args),
            batch_size=args.batch_size,
        )
    finally:
        client.close()
    _emit_model(report, None)
    return 0


def _marts() -> int:
    logger.info("Starting historical marts refresh")
    client = ClickHouseClient(load_clickhouse_settings())
    try:
        client.initialize_schema()
        tables = refresh_marts(client)
    finally:
        client.close()
    print(json.dumps({"marts_refreshed": tables}, indent=2))
    return 0


def _run(args: argparse.Namespace) -> int:
    inventory = _inventory(args)
    client = ClickHouseClient(load_clickhouse_settings())
    try:
        client.initialize_schema()
        report = run_historical_pipeline(
            inventory,
            client,
            root=_lake_root(args),
            batch_size=args.batch_size,
            sample_fraction=args.sample_fraction,
        )
    finally:
        client.close()
    _emit_model(report, args.output)
    return int(report.silver.invalid_rows > 0 or report.silver.duplicate_rows > 0)


def run_historical_command(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO)
    sample_fraction = getattr(args, "sample_fraction", None)
    if sample_fraction is None:
        logger.info("Starting historical %s command", args.historical_command)
    else:
        logger.info(
            "Starting historical %s command (sample_fraction=%s)",
            args.historical_command,
            sample_fraction,
        )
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
        if args.historical_command == "bronze":
            return _bronze(args)
        if args.historical_command == "silver":
            return _silver(args)
        if args.historical_command == "warehouse":
            return _warehouse(args)
        if args.historical_command == "marts":
            return _marts()
        if args.historical_command == "run":
            return _run(args)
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
