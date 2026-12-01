from __future__ import annotations

import importlib
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.schemas import market_event_schema
from stock_market_platform.spark.sinks import (
    kafka_checkpoint_location,
    serialize_events_for_kafka,
    write_kafka_stream,
)
from stock_market_platform.spark.sources import (
    read_market_topic,
    read_processed_market_topic,
    read_trade_aggregation_topic,
)


def _install_fake_functions(monkeypatch, functions: _Functions) -> None:
    pytest.importorskip("pyspark")
    sql_module = importlib.import_module("pyspark.sql")
    monkeypatch.setattr(sql_module, "functions", functions)


def test_market_event_schemas_match_canonical_json_types() -> None:
    pytest.importorskip("pyspark")
    from pyspark.sql.types import ArrayType, IntegerType, LongType, StringType

    trade_schema = market_event_schema("trade")
    trade_fields = {field.name: field.dataType for field in trade_schema.fields}
    assert isinstance(trade_fields["schema_version"], IntegerType)
    assert isinstance(trade_fields["trade_id"], StringType)
    assert isinstance(trade_fields["price"], StringType)
    assert isinstance(trade_fields["conditions"], ArrayType)
    assert "trade_count" not in trade_fields

    bar_schema = market_event_schema("bar")
    bar_fields = {field.name: field.dataType for field in bar_schema.fields}
    assert isinstance(bar_fields["trade_count"], LongType)
    assert isinstance(bar_fields["window_start"], StringType)
    assert "_corrupt_record" in bar_fields


class _Expression:
    def __init__(self, value: str = "") -> None:
        self.value = value
        self.alias_name: str | None = None

    def cast(self, type_name: str) -> "_Expression":
        return _Expression(f"{self.value}.cast({type_name})")

    def alias(self, name: str) -> "_Expression":
        self.alias_name = name
        return self

    def isNull(self) -> "_Expression":
        return self

    def isNotNull(self) -> "_Expression":
        return self

    def __or__(self, other: "_Expression") -> "_Expression":
        return _Expression(f"{self.value}|{other.value}")


class _Functions:
    def __init__(self) -> None:
        self.json_options: dict[str, str] | None = None
        self.schema: StructType | None = None
        self.columns: list[str] = []

    def col(self, name: str) -> _Expression:
        self.columns.append(name)
        return _Expression(name)

    def from_json(
        self, value: _Expression, schema: StructType, options=None
    ) -> _Expression:
        self.schema = schema
        self.json_options = options
        return _Expression(f"from_json({value.value})")

    def encode(self, value, encoding: str) -> _Expression:
        return _Expression(f"encode({value.value},{encoding})")

    def upper(self, value: _Expression) -> _Expression:
        return _Expression(f"upper({value.value})")

    def trim(self, value: _Expression) -> _Expression:
        return _Expression(f"trim({value.value})")

    def to_json(
        self, value: _Expression, *, options: dict[str, str]
    ) -> _Expression:
        self.json_options = options
        return _Expression(f"to_json({value.value})")

    def struct(self, *values: _Expression) -> _Expression:
        return _Expression(f"struct({','.join(value.value for value in values)})")

    def lit(self, value: str) -> _Expression:
        return _Expression(f"lit({value})")

    def current_timestamp(self) -> _Expression:
        return _Expression("current_timestamp")

    def date_format(self, value: _Expression, pattern: str) -> _Expression:
        return _Expression(f"date_format({value.value},{pattern})")

    def array(self, *values: _Expression) -> _Expression:
        return _Expression(f"array({','.join(value.value for value in values)})")

    def when(
        self, condition: _Expression, value: _Expression
    ) -> "_WhenExpression":
        return _WhenExpression(condition, value)

    def concat(self, *values: _Expression) -> _Expression:
        return _Expression(f"concat({','.join(value.value for value in values)})")


class _WhenExpression(_Expression):
    def __init__(self, condition: _Expression, value: _Expression) -> None:
        super().__init__(f"when({condition.value},{value.value})")

    def otherwise(self, value: _Expression) -> _Expression:
        return _Expression(f"{self.value}.otherwise({value.value})")


class _SourceFrame:
    def __init__(self) -> None:
        self.selected: tuple[_Expression, ...] = ()

    def withColumn(self, name: str, value: _Expression) -> "_SourceFrame":
        self.columns[name] = value
        return self

    columns: dict[str, _Expression] = {}

    def select(self, *columns: _Expression) -> "_SourceFrame":
        self.selected = columns
        return self


class _Reader:
    def __init__(self, frame: _SourceFrame) -> None:
        self.frame = frame
        self.options: dict[str, str] = {}

    def format(self, format_name: str) -> "_Reader":
        self.format_name = format_name
        return self

    def option(self, name: str, value: str) -> "_Reader":
        self.options[name] = value
        return self

    def load(self) -> _SourceFrame:
        return self.frame


class _WriteStream:
    def __init__(self) -> None:
        self.options: dict[str, str] = {}
        self.trigger_options: dict[str, str] = {}

    def format(self, format_name: str) -> "_WriteStream":
        self.format_name = format_name
        return self

    def queryName(self, name: str) -> "_WriteStream":
        self.query_name = name
        return self

    def option(self, name: str, value: str) -> "_WriteStream":
        self.options[name] = value
        return self

    def trigger(self, **options: str) -> "_WriteStream":
        self.trigger_options = options
        return self

    def start(self):
        return self


class _EventsFrame:
    def __init__(self) -> None:
        self.columns = ["event", "symbol"]
        self.writeStream = _WriteStream()
        self.selected: tuple[_Expression, ...] = ()

    def select(self, *columns: _Expression) -> "_EventsFrame":
        self.columns = [
            column.alias_name
            for column in columns
            if column.alias_name is not None
        ]
        self.selected = columns
        return self


class _Spark:
    def __init__(self, read_stream: _Reader) -> None:
        self.readStream = read_stream


def test_read_market_topic_uses_offsets_and_retains_malformed_records(
    monkeypatch,
) -> None:
    functions = _Functions()
    _install_fake_functions(monkeypatch, functions)
    frame = _SourceFrame()
    reader = _Reader(frame)

    settings = SparkSettings(kafka_starting_offsets="latest")
    result = read_market_topic(cast(Any, _Spark(reader)), settings, "market.trades")

    assert result is frame
    assert reader.options == {
        "kafka.bootstrap.servers": "localhost:9092",
        "subscribe": "market.trades",
        "startingOffsets": "latest",
        "includeHeaders": "true",
        "failOnDataLoss": "true",
    }
    assert functions.json_options == {
        "mode": "PERMISSIVE",
        "columnNameOfCorruptRecord": "_corrupt_record",
    }
    selected_columns = {column.alias_name: column for column in frame.selected}
    assert selected_columns["symbol"].value == "_parsed_event.symbol"
    assert {"key", "value", "topic", "partition", "offset", "timestamp"} <= set(
        functions.columns
    )
    assert "is_malformed" in {column.alias_name for column in frame.selected}


def test_read_market_topic_rejects_noncanonical_topic() -> None:
    with pytest.raises(ValueError, match="Unsupported market input topic"):
        read_market_topic(cast(Any, None), SparkSettings(), "market.raw.alpaca")


def test_read_processed_market_topic_parses_existing_processed_stream(
    monkeypatch,
) -> None:
    functions = _Functions()
    _install_fake_functions(monkeypatch, functions)
    frame = _SourceFrame()
    reader = _Reader(frame)

    result = read_processed_market_topic(
        cast(Any, _Spark(reader)), SparkSettings(), "trade"
    )

    assert result is frame
    assert reader.options["subscribe"] == "market.processed.trades"
    assert reader.options["startingOffsets"] == "earliest"
    assert reader.options["failOnDataLoss"] == "true"
    assert [column.alias_name for column in frame.selected] == ["event"]


def test_read_trade_aggregation_topic_uses_aggregate_schema(monkeypatch) -> None:
    functions = _Functions()
    _install_fake_functions(monkeypatch, functions)
    frame = _SourceFrame()
    reader = _Reader(frame)

    read_trade_aggregation_topic(cast(Any, _Spark(reader)), SparkSettings())

    assert reader.options["subscribe"] == "market.analytics.trade_1m"
    assert functions.schema is not None
    assert functions.schema.fieldNames() == [
        "event_type",
        "schema_version",
        "aggregation_id",
        "symbol",
        "window_start",
        "window_end",
        "trade_count",
        "total_volume",
        "vwap",
        "min_price",
        "max_price",
        "avg_price",
    ]


def test_kafka_sink_serializes_event_and_uses_dedicated_checkpoint(monkeypatch) -> None:
    functions = _Functions()
    _install_fake_functions(monkeypatch, functions)
    events = _EventsFrame()
    events.columns.extend(["source_topic", "source_partition", "source_offset"])
    settings = SparkSettings(checkpoint_dir=Path("/tmp/spark-checkpoints"))
    records = serialize_events_for_kafka(cast(Any, events))

    assert records is events
    assert functions.json_options == {
        "ignoreNullFields": "true",
        "timeZone": "UTC",
    }
    assert {column.alias_name for column in events.selected} == {
        "key",
        "value",
        "headers",
    }
    assert kafka_checkpoint_location(settings, "processed-trades") == (
        "/tmp/spark-checkpoints/kafka/processed-trades"
    )

    query = write_kafka_stream(
        cast(Any, events),
        settings,
        topic="market.processed.trades",
        query_name="processed-trades",
    )

    assert query is events.writeStream
    assert events.writeStream.query_name == "processed-trades"
    assert events.writeStream.options == {
        "kafka.bootstrap.servers": "localhost:9092",
        "topic": "market.processed.trades",
        "checkpointLocation": "/tmp/spark-checkpoints/kafka/processed-trades",
    }
    assert events.writeStream.trigger_options == {"processingTime": "10 seconds"}


def test_kafka_serializer_rejects_partial_source_lineage(monkeypatch) -> None:
    _install_fake_functions(monkeypatch, _Functions())
    events = _EventsFrame()
    events.columns.append("source_topic")

    with pytest.raises(ValueError, match="topic, partition, and offset"):
        serialize_events_for_kafka(cast(Any, events))


def test_kafka_serializer_can_preserve_null_event_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    functions = _Functions()
    _install_fake_functions(monkeypatch, functions)

    serialize_events_for_kafka(cast(Any, _EventsFrame()), ignore_null_fields=False)

    assert functions.json_options == {
        "ignoreNullFields": "false",
        "timeZone": "UTC",
    }


@pytest.mark.parametrize("query_name", ["", "../bad", "bad/name"])
def test_checkpoint_location_rejects_unsafe_query_name(query_name: str) -> None:
    with pytest.raises(ValueError, match="safe path component"):
        kafka_checkpoint_location(SparkSettings(), query_name)
