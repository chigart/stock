"""Spark-submit entry point for the historical Bronze-to-Silver batch job."""

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from stock_market_platform.config import load_spark_settings
from stock_market_platform.historical.spark_silver import SparkSilverTransformer
from stock_market_platform.logging_config import configure_cli_logging
from stock_market_platform.observability import observe_pipeline_stage
from stock_market_platform.spark.session import create_batch_spark_session

logger = logging.getLogger(__name__)


class SilverSelection(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    categories: tuple[str, ...] | None = None
    symbols: tuple[str, ...] | None = None
    files: tuple[str, ...] | None = None
    start_date: date | None = None
    end_date: date | None = None

    @model_validator(mode="after")
    def validate_date_range(self) -> "SilverSelection":
        if (
            self.start_date is not None
            and self.end_date is not None
            and self.start_date > self.end_date
        ):
            raise ValueError("start_date must be on or before end_date")
        return self


def _selection(value: str) -> SilverSelection:
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise argparse.ArgumentTypeError(
            "selection must be a JSON object"
        ) from error
    try:
        return SilverSelection.model_validate(parsed)
    except ValidationError as error:
        raise argparse.ArgumentTypeError(
            "selection contains invalid historical filters"
        ) from error


def _arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-root", type=Path, required=True)
    parser.add_argument(
        "--continue-on-quality-issues",
        action="store_true",
        help="report rejected rows but return success after a completed transform",
    )
    parser.add_argument(
        "--selection-json",
        type=_selection,
        default=SilverSelection(),
    )
    parser.add_argument("--batch-size", type=int, default=10_000)
    return parser.parse_args(argv)


def run_silver_job(
    *,
    root: Path,
    selection: SilverSelection,
    batch_size: int = 10_000,
    continue_on_quality_issues: bool = False,
) -> int:
    settings = load_spark_settings()
    spark = create_batch_spark_session(settings)
    try:
        report = observe_pipeline_stage(
            "silver",
            lambda: SparkSilverTransformer(
                spark,
                root=root,
                batch_size=batch_size,
            ).transform(
                categories=selection.categories,
                symbols=selection.symbols,
                files=selection.files,
                start_date=selection.start_date,
                end_date=selection.end_date,
            ),
        )
    finally:
        spark.stop()
    print(report.model_dump_json(indent=2))
    has_quality_issues = report.invalid_rows > 0 or report.duplicate_rows > 0
    if has_quality_issues:
        logger.warning(
            "Spark Silver completed with quality findings",
            extra={
                "invalid_rows": report.invalid_rows,
                "duplicate_rows": report.duplicate_rows,
            },
        )
    return int(has_quality_issues and not continue_on_quality_issues)


def main(argv: list[str] | None = None) -> int:
    configure_cli_logging()
    try:
        arguments = _arguments(argv)
        if arguments.batch_size < 1:
            raise ValueError("batch-size must be greater than zero")
        return run_silver_job(
            root=arguments.lake_root,
            selection=arguments.selection_json,
            batch_size=arguments.batch_size,
            continue_on_quality_issues=arguments.continue_on_quality_issues,
        )
    except (OSError, RuntimeError, ValidationError, ValueError) as error:
        logger.exception("Spark Silver batch job failed")
        print(f"Spark Silver batch job failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
