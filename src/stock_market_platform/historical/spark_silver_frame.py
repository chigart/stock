"""Spark SQL expressions for canonical Silver rows and quality rules."""

from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from stock_market_platform.historical.schema import resolve_columns

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

_QUALITY_FLAGS = (
    "row_width",
    "missing_value",
    "invalid_date",
    "invalid_number",
    "invalid_price",
    "invalid_volume",
    "missing_symbol",
    "invalid_ohlc",
)
_NUMBER_PATTERN = r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$"
_SILVER_COLUMNS = (
    "instrument_key",
    "source_dataset",
    "source_file",
    "source_row",
    "symbol",
    "category",
    "exchange",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "adjusted_close",
    "dataset_version",
)


def build_silver_frame(
    spark: "SparkSession",
    source_path: Path | Sequence[Path],
    *,
    source_columns: tuple[str, ...],
    symbols: Sequence[str] | None,
    start_date: date | None,
    end_date: date | None,
) -> tuple["DataFrame | None", tuple[str, ...], tuple[str, ...]]:
    """Build normalized rows and quality flags for one Bronze Parquet file."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    def any_true(conditions: Sequence["Column"]) -> "Column":
        result = F.lit(False)
        for condition in conditions:
            result = result | condition
        return result

    resolved, missing, duplicates = resolve_columns(source_columns)
    if missing or duplicates:
        return None, missing, duplicates

    bronze_paths = (
        [str(path) for path in source_path]
        if isinstance(source_path, Sequence)
        else [str(source_path)]
    )
    bronze = spark.read.parquet(*bronze_paths)
    value_index = {name: index for index, name in enumerate(source_columns)}

    def source_value(field: str) -> "Column":
        source_name = resolved.get(field)
        if source_name is None:
            return F.lit(None).cast("string")
        return F.trim(F.col("source_values").getItem(value_index[source_name]))

    frame = bronze.select(
        "source_dataset",
        "source_file",
        "source_row",
        "category",
        "dataset_version",
        source_value("date").alias("_raw_date"),
        source_value("open").alias("_raw_open"),
        source_value("high").alias("_raw_high"),
        source_value("low").alias("_raw_low"),
        source_value("close").alias("_raw_close"),
        source_value("volume").alias("_raw_volume"),
        source_value("adjusted_close").alias("_raw_adjusted_close"),
        source_value("ticker").alias("_raw_ticker"),
        F.col("symbol").alias("_source_symbol"),
        F.size("source_values").alias("_source_value_count"),
    )
    if "ticker" in resolved:
        frame = frame.withColumn("symbol", F.upper(F.trim(F.col("_raw_ticker"))))
    else:
        frame = frame.withColumn(
            "symbol",
            F.upper(F.trim(F.col("_source_symbol"))),
        )

    for field in ("open", "high", "low", "close", "volume", "adjusted_close"):
        raw_field = f"_raw_{field}"
        frame = frame.withColumn(
            f"_{field}_number",
            F.expr(f"try_cast(`{raw_field}` AS DOUBLE)"),
        )

    frame = frame.withColumn(
        "trade_date",
        F.to_date(
            F.coalesce(
                F.try_to_timestamp(F.col("_raw_date"), F.lit("dd-MM-yyyy")),
                F.try_to_timestamp(F.col("_raw_date"), F.lit("yyyy-MM-dd")),
                F.try_to_timestamp(F.col("_raw_date"), F.lit("yyyyMMdd")),
            )
        ),
    )
    required_raw = (
        "_raw_date",
        "_raw_open",
        "_raw_high",
        "_raw_low",
        "_raw_close",
        "_raw_volume",
    )
    frame = (
        frame.withColumn(
            "_q_row_width",
            F.col("_source_value_count") != F.lit(len(source_columns)),
        )
        .withColumn(
            "_q_missing_value",
            any_true(
                [
                    F.col(field).isNull() | (F.length(F.trim(F.col(field))) == 0)
                    for field in required_raw
                ]
            ),
        )
        .withColumn(
            "_q_invalid_date",
            F.col("trade_date").isNull(),
        )
        .withColumn(
            "_q_invalid_number",
            any_true(
                [
                    F.col(raw_field).isNotNull()
                    & (F.length(F.trim(F.col(raw_field))) > 0)
                    & (
                        ~F.col(raw_field).rlike(_NUMBER_PATTERN)
                        | F.col(f"_{field}_number").isNull()
                        | F.isnan(F.col(f"_{field}_number"))
                        | (F.abs(F.col(f"_{field}_number")) == F.lit(float("inf")))
                    )
                    for raw_field, field in (
                        ("_raw_open", "open"),
                        ("_raw_high", "high"),
                        ("_raw_low", "low"),
                        ("_raw_close", "close"),
                        ("_raw_volume", "volume"),
                        ("_raw_adjusted_close", "adjusted_close"),
                    )
                ]
            ),
        )
        .withColumn(
            "_q_invalid_price",
            any_true(
                [
                    F.col(f"_{field}_number").isNotNull()
                    & (F.col(f"_{field}_number") <= 0)
                    for field in ("open", "high", "low", "close")
                ]
                + [
                    F.col("_adjusted_close_number").isNotNull()
                    & (F.col("_adjusted_close_number") <= 0)
                ]
            ),
        )
        .withColumn(
            "_q_invalid_volume",
            F.col("_volume_number").isNotNull()
            & (
                (F.col("_volume_number") < 0)
                | (F.col("_volume_number") != F.floor(F.col("_volume_number")))
            ),
        )
        .withColumn(
            "_q_missing_symbol",
            F.col("symbol").isNull() | (F.length(F.col("symbol")) == 0),
        )
        .withColumn(
            "_q_invalid_ohlc",
            F.col("_open_number").isNotNull()
            & F.col("_high_number").isNotNull()
            & F.col("_low_number").isNotNull()
            & F.col("_close_number").isNotNull()
            & (
                F.col("_high_number")
                < F.greatest("_open_number", "_low_number", "_close_number")
            )
            | (
                F.col("_open_number").isNotNull()
                & F.col("_high_number").isNotNull()
                & F.col("_low_number").isNotNull()
                & F.col("_close_number").isNotNull()
                & (
                    F.col("_low_number")
                    > F.least("_open_number", "_high_number", "_close_number")
                )
            ),
        )
    )
    frame = frame.withColumn(
        "_invalid",
        any_true([F.col(f"_q_{flag}") for flag in _QUALITY_FLAGS]),
    )

    selected_symbols = tuple(symbol.upper() for symbol in symbols or ())
    if selected_symbols:
        frame = frame.filter(F.col("symbol").isin(*selected_symbols))
    if start_date is not None:
        frame = frame.filter(F.col("trade_date") >= F.lit(start_date))
    if end_date is not None:
        frame = frame.filter(F.col("trade_date") <= F.lit(end_date))

    window = Window.partitionBy("source_file", "symbol", "trade_date").orderBy(
        "source_row"
    )
    valid = frame.filter(~F.col("_invalid")).withColumn(
        "_duplicate_rank",
        F.row_number().over(window),
    )
    invalid = frame.filter(F.col("_invalid")).withColumn(
        "_duplicate_rank",
        F.lit(0),
    )
    frame = valid.unionByName(invalid)

    category = F.col("category")
    exchange = F.when(
        category.isin("nasdaq", "nyse"),
        F.upper(category),
    ).otherwise(F.lit(None).cast("string"))
    instrument_key = F.sha2(
        F.concat(
            F.col("source_dataset"),
            F.lit("\u0000"),
            category,
            F.lit("\u0000"),
            F.col("symbol"),
        ),
        256,
    )
    return (
        frame.withColumn("instrument_key", instrument_key)
        .withColumn("exchange", exchange)
        .select(
            "instrument_key",
            "source_dataset",
            "source_file",
            "source_row",
            "symbol",
            "category",
            "exchange",
            "trade_date",
            F.col("_raw_open").alias("open"),
            F.col("_raw_high").alias("high"),
            F.col("_raw_low").alias("low"),
            F.col("_raw_close").alias("close"),
            F.col("_raw_volume").alias("volume"),
            F.when(
                F.length(F.col("_raw_adjusted_close")) == 0,
                F.lit(None).cast("string"),
            )
            .otherwise(F.col("_raw_adjusted_close"))
            .alias("adjusted_close"),
            "dataset_version",
            "_invalid",
            "_duplicate_rank",
            *[f"_q_{flag}" for flag in _QUALITY_FLAGS],
        ),
        missing,
        duplicates,
    )
