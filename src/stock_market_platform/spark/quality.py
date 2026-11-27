"""Data-quality validation and dead-letter routing for market streams."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.schemas import MarketEventType, market_event_schema
from stock_market_platform.spark.sinks import write_kafka_stream

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame
    from pyspark.sql.streaming.query import StreamingQuery


def _known_fields(event_type: MarketEventType) -> list[str]:
    return [
        field.name
        for field in market_event_schema(event_type).fields
        if field.name != "_corrupt_record"
    ]


def _field(name: str) -> Column:
    from pyspark.sql import functions as F

    return F.col(f"event.{name}")


def _valid_timestamp(name: str) -> Column:
    from pyspark.sql import functions as F

    value = _field(name)
    return (
        value.isNotNull()
        & value.rlike(r"(?:[Zz]|[+-]\d{2}:\d{2})$")
        & F.try_to_timestamp(value).isNotNull()
    )


def _valid_number(name: str, *, positive: bool) -> Column:
    from pyspark.sql import functions as F

    value = F.trim(_field(name))
    numeric = value.rlike(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
    parsed = F.expr(f"try_cast(event.{name} AS DOUBLE)")
    finite = F.abs(parsed) < F.lit(float("inf"))
    sign_check = parsed > 0 if positive else parsed >= 0
    return value.isNotNull() & numeric & finite & sign_check


def _validation_checks(
    event_type: MarketEventType,
) -> list[tuple[Column, str]]:
    from pyspark.sql import functions as F

    checks: list[tuple[Column, str]] = [
        (
            _field("event_id").rlike(
                r"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
            ),
            "event_id must be a UUID",
        ),
        (_field("event_type") == event_type, f"event_type must be {event_type!r}"),
        (_field("schema_version") == 2, "schema_version must be 2"),
        (_field("source").isin("synthetic", "alpaca"), "source is unsupported"),
        (
            _field("symbol").isNotNull() & (F.length(F.trim(_field("symbol"))) > 0),
            "symbol is required",
        ),
        (
            _valid_timestamp("event_time"),
            "event_time must be a valid timezone-aware timestamp",
        ),
        (
            _field("provider_feed").isNull()
            | (F.length(F.trim(_field("provider_feed"))) > 0),
            "provider_feed must not be empty when present",
        ),
        (
            _field("received_at").isNull() | _valid_timestamp("received_at"),
            "received_at must be a valid timezone-aware timestamp when present",
        ),
    ]
    if event_type in ("trade", "quote"):
        checks.append(
            (
                _field("currency").isNull() | _field("currency").rlike(r"^[A-Z]{3}$"),
                "currency must be an uppercase three-letter code when present",
            )
        )

    if event_type == "trade":
        checks.extend(
            [
                (
                    _field("trade_id").isNotNull()
                    & (F.length(F.trim(_field("trade_id"))) > 0),
                    "trade_id is required",
                ),
                (
                    _valid_number("price", positive=True),
                    "price must be finite and positive",
                ),
                (
                    _valid_number("quantity", positive=True),
                    "quantity must be finite and positive",
                ),
                (_field("exchange").isNotNull(), "exchange is required"),
            ]
        )
    elif event_type == "quote":
        checks.extend(
            [
                (
                    _valid_number("bid_price", positive=True),
                    "bid_price must be finite and positive",
                ),
                (
                    _valid_number("ask_price", positive=True),
                    "ask_price must be finite and positive",
                ),
                (
                    _valid_number("bid_size", positive=False),
                    "bid_size must be finite and nonnegative",
                ),
                (
                    _valid_number("ask_size", positive=False),
                    "ask_size must be finite and nonnegative",
                ),
                (_field("bid_exchange").isNotNull(), "bid_exchange is required"),
                (_field("ask_exchange").isNotNull(), "ask_exchange is required"),
                (
                    _field("bid_price").isNull()
                    | _field("ask_price").isNull()
                    | (
                        F.expr("try_cast(event.bid_price AS DOUBLE)")
                        <= F.expr("try_cast(event.ask_price AS DOUBLE)")
                    ),
                    "bid_price must not exceed ask_price",
                ),
            ]
        )
    else:
        checks.extend(
            [
                (
                    _field("interval").isNotNull()
                    & (F.length(F.trim(_field("interval"))) > 0),
                    "interval is required",
                ),
                (
                    _valid_timestamp("window_start"),
                    "window_start must be a valid timezone-aware timestamp",
                ),
                (
                    _valid_timestamp("window_end"),
                    "window_end must be a valid timezone-aware timestamp",
                ),
                (
                    _valid_number("open", positive=True),
                    "open must be finite and positive",
                ),
                (
                    _valid_number("high", positive=True),
                    "high must be finite and positive",
                ),
                (
                    _valid_number("low", positive=True),
                    "low must be finite and positive",
                ),
                (
                    _valid_number("close", positive=True),
                    "close must be finite and positive",
                ),
                (
                    _valid_number("volume", positive=False),
                    "volume must be finite and nonnegative",
                ),
                (
                    _field("vwap").isNull() | _valid_number("vwap", positive=True),
                    "vwap must be finite and positive when present",
                ),
                (
                    _field("trade_count").isNull() | (_field("trade_count") >= 0),
                    "trade_count must be nonnegative when present",
                ),
                (
                    _field("high").isNull()
                    | _field("low").isNull()
                    | (
                        F.expr("try_cast(event.high AS DOUBLE)")
                        >= F.expr("try_cast(event.low AS DOUBLE)")
                    ),
                    "high must be greater than or equal to low",
                ),
                (
                    _field("open").isNull()
                    | _field("high").isNull()
                    | (
                        F.expr("try_cast(event.open AS DOUBLE)")
                        <= F.expr("try_cast(event.high AS DOUBLE)")
                    ),
                    "open must be within the high/low range",
                ),
                (
                    _field("open").isNull()
                    | _field("low").isNull()
                    | (
                        F.expr("try_cast(event.open AS DOUBLE)")
                        >= F.expr("try_cast(event.low AS DOUBLE)")
                    ),
                    "open must be within the high/low range",
                ),
                (
                    _field("close").isNull()
                    | _field("high").isNull()
                    | (
                        F.expr("try_cast(event.close AS DOUBLE)")
                        <= F.expr("try_cast(event.high AS DOUBLE)")
                    ),
                    "close must be within the high/low range",
                ),
                (
                    _field("close").isNull()
                    | _field("low").isNull()
                    | (
                        F.expr("try_cast(event.close AS DOUBLE)")
                        >= F.expr("try_cast(event.low AS DOUBLE)")
                    ),
                    "close must be within the high/low range",
                ),
                (
                    F.try_to_timestamp(_field("window_start")).isNull()
                    | F.try_to_timestamp(_field("window_end")).isNull()
                    | (
                        F.try_to_timestamp(_field("window_end"))
                        > F.try_to_timestamp(_field("window_start"))
                    ),
                    "window_end must be later than window_start",
                ),
                (
                    F.try_to_timestamp(_field("event_time")).isNull()
                    | F.try_to_timestamp(_field("window_end")).isNull()
                    | (
                        F.try_to_timestamp(_field("event_time"))
                        == F.try_to_timestamp(_field("window_end"))
                    ),
                    "event_time must match window_end",
                ),
            ]
        )

    return checks


def validate_market_events(
    events: DataFrame,
    event_type: MarketEventType,
) -> tuple[DataFrame, DataFrame]:
    """Split a parsed Kafka source frame into valid and invalid market records."""
    from pyspark.sql import functions as F

    required_columns = {
        "event",
        "value",
        "parse_error",
        "is_malformed",
        "source_topic",
        "source_partition",
        "source_offset",
    }
    missing_columns = required_columns - set(events.columns)
    if missing_columns:
        raise ValueError(
            "Market validation requires source columns: "
            + ", ".join(sorted(missing_columns))
        )

    parsed_type = F.get_json_object(F.col("value").cast("string"), "$.event_type")
    unknown_fields = F.array_except(
        F.expr("json_object_keys(CAST(value AS STRING))"),
        F.array(*(F.lit(name) for name in _known_fields(event_type))),
    )
    checks = _validation_checks(event_type)
    validation_errors = F.filter(
        F.array(
            F.when(
                F.col("is_malformed") | F.col("parse_error").isNotNull(),
                F.lit("payload is not valid for the event JSON schema"),
            ),
            F.when(
                F.coalesce(F.size(unknown_fields), F.lit(0)) > 0,
                F.lit("payload contains fields outside the event schema"),
            ),
            *(
                F.when(
                    ~F.coalesce(condition, F.lit(False)),
                    F.lit(message),
                )
                for condition, message in checks
            ),
        ),
        lambda error: error.isNotNull(),
    )
    analyzed = (
        events.withColumn("_event_type_detected", parsed_type)
        .withColumn("_validation_errors", validation_errors)
        .withColumn(
            "_error_category",
            F.when(
                F.col("is_malformed") | F.col("parse_error").isNotNull(),
                F.lit("malformed_json"),
            )
            .when(
                parsed_type.isNull() | (parsed_type != event_type),
                F.lit("unsupported_event_type"),
            )
            .when(
                _field("schema_version").isNull() | (_field("schema_version") != 2),
                F.lit("unsupported_schema_version"),
            )
            .otherwise(F.lit("validation_error")),
        )
    )
    invalid = (
        analyzed.filter(F.size(F.col("_validation_errors")) > 0)
        .withColumnRenamed("_validation_errors", "validation_errors")
        .withColumnRenamed("_error_category", "error_category")
        .withColumnRenamed("_event_type_detected", "event_type_detected")
    )
    valid = analyzed.filter(F.size(F.col("_validation_errors")) == 0).select(
        *events.columns
    )
    return valid, invalid


def serialize_dead_letters_for_kafka(invalid_events: DataFrame) -> DataFrame:
    """Build the documented DLQ Kafka key/value record from invalid source rows."""
    from pyspark.sql import functions as F

    required_columns = {
        "value",
        "source_topic",
        "source_partition",
        "source_offset",
        "event_type_detected",
        "validation_errors",
        "error_category",
    }
    missing_columns = required_columns - set(invalid_events.columns)
    if missing_columns:
        raise ValueError(
            "Dead-letter records require source and validation columns: "
            + ", ".join(sorted(missing_columns))
        )

    key = (
        F.col("key") if "key" in invalid_events.columns else F.lit(None).cast("binary")
    )
    payload = F.struct(
        F.lit("dead_letter").alias("event_type"),
        F.lit(1).alias("schema_version"),
        F.base64(F.col("value")).alias("original_payload"),
        F.lit("base64").alias("payload_encoding"),
        F.col("source_topic"),
        F.col("source_partition").cast("integer").alias("source_partition"),
        F.col("source_offset").cast("long").alias("source_offset"),
        F.col("event_type_detected"),
        F.col("validation_errors"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(
            "processed_at"
        ),
        F.col("error_category"),
    )
    return invalid_events.select(
        key.alias("key"),
        F.encode(
            F.to_json(
                payload, options={"ignoreNullFields": "false", "timeZone": "UTC"}
            ),
            "UTF-8",
        ).alias("value"),
    )


def write_dead_letter_stream(
    invalid_events: DataFrame,
    settings: SparkSettings,
    *,
    query_name: str,
) -> StreamingQuery:
    """Publish invalid records to market.dlq using the standard checkpointed sink."""
    return write_kafka_stream(
        serialize_dead_letters_for_kafka(invalid_events),
        settings,
        topic="market.dlq",
        query_name=query_name,
    )
