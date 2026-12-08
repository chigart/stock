"""Spark-submit entry point for the historical Raw-to-Bronze batch job."""

import argparse
import json
import logging
import sys
from pathlib import Path

from pydantic import BaseModel, ConfigDict, ValidationError

from stock_market_platform.config import load_spark_settings
from stock_market_platform.historical.spark_bronze import SparkBronzeIngestor
from stock_market_platform.logging_config import configure_cli_logging
from stock_market_platform.observability import observe_pipeline_stage
from stock_market_platform.spark.session import create_batch_spark_session

logger = logging.getLogger(__name__)


class BronzeSelection(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    categories: tuple[str, ...] | None = None
    symbols: tuple[str, ...] | None = None
    files: tuple[str, ...] | None = None


def _selection(value: str) -> BronzeSelection:
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise argparse.ArgumentTypeError(
            "selection must be a JSON object"
        ) from error
    try:
        return BronzeSelection.model_validate(parsed)
    except ValidationError as error:
        raise argparse.ArgumentTypeError(
            "selection contains invalid historical filters"
        ) from error


def _arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-root", type=Path, required=True)
    parser.add_argument("--lake-root", type=Path, required=True)
    parser.add_argument("--sample-fraction", type=float, required=True)
    parser.add_argument("--selection-json", type=_selection, default=BronzeSelection())
    parser.add_argument("--batch-size", type=int, default=10_000)
    return parser.parse_args(argv)


def run_bronze_job(
    *,
    raw_root: Path,
    lake_root: Path,
    selection: BronzeSelection,
    sample_fraction: float,
    batch_size: int = 10_000,
) -> int:
    settings = load_spark_settings()
    spark = create_batch_spark_session(settings)
    try:
        report = observe_pipeline_stage(
            "bronze",
            lambda: SparkBronzeIngestor(
                spark,
                root=lake_root,
                batch_size=batch_size,
            ).ingest(
                raw_root,
                categories=selection.categories,
                symbols=selection.symbols,
                files=selection.files,
                sample_fraction=sample_fraction,
            ),
        )
    finally:
        spark.stop()
    print(report.model_dump_json(indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    configure_cli_logging()
    try:
        arguments = _arguments(argv)
        if arguments.batch_size < 1:
            raise ValueError("batch-size must be greater than zero")
        if not 0 < arguments.sample_fraction <= 1:
            raise ValueError(
                "sample-fraction must be greater than zero and at most one"
            )
        return run_bronze_job(
            raw_root=arguments.raw_root,
            lake_root=arguments.lake_root,
            selection=arguments.selection_json,
            sample_fraction=arguments.sample_fraction,
            batch_size=arguments.batch_size,
        )
    except (OSError, RuntimeError, ValidationError, ValueError) as error:
        logger.exception("Spark Bronze batch job failed")
        print(f"Spark Bronze batch job failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
