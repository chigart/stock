import csv
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import clickhouse_connect
import pytest
from clickhouse_connect.driver.exceptions import ClickHouseError

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import ClickHouseSettings
from stock_market_platform.historical import (
    HistoricalClickHouseIngestor,
    discover_dataset,
)
from tests.infrastructure.availability import require_tcp_service
from tests.infrastructure.config import IntegrationSettings

pytestmark = pytest.mark.integration
_QUERY_DIRECTORY = (
    Path(__file__).resolve().parents[2] / "docs" / "analytics" / "queries"
)


def test_clickhouse_schema_initialization_is_idempotent(
    integration_settings: IntegrationSettings,
) -> None:
    settings = integration_settings
    require_tcp_service(
        "ClickHouse", settings.clickhouse_host, settings.clickhouse_port
    )
    client = ClickHouseClient(
        ClickHouseSettings(
            host=settings.clickhouse_host,
            http_port=settings.clickhouse_port,
            database=settings.clickhouse_database,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
        )
    )

    try:
        client.initialize_schema()
        client.initialize_schema()
        table_names = client.query(
            "SELECT name FROM system.tables "
            f"WHERE database = '{settings.clickhouse_database}' "
            "AND name IN ('market_trades', 'market_quotes', 'market_bars', "
            "'trade_aggregates_1m', 'historical_daily_bars', "
            "'historical_ingestion_checkpoints', 'core_dim_instrument', "
            "'core_dim_date', 'core_fact_daily_bars', "
            "'mart_daily_market_performance', 'mart_instrument_performance', "
            "'mart_daily_trading_volume', 'historical_daily_bars_yearly', "
            "'core_fact_daily_bars_yearly', "
            "'mart_daily_market_performance_yearly', "
            "'mart_daily_trading_volume_yearly') ORDER BY name"
        ).result_set
        schema_version = client.query(
            "SELECT max(version) FROM schema_migrations"
        ).result_set
    except ClickHouseError as exc:
        pytest.fail(f"ClickHouse schema initialization failed: {exc}")
    finally:
        client.close()

    assert table_names == [
        ("core_dim_date",),
        ("core_dim_instrument",),
        ("core_fact_daily_bars",),
        ("core_fact_daily_bars_yearly",),
        ("historical_daily_bars",),
        ("historical_daily_bars_yearly",),
        ("historical_ingestion_checkpoints",),
        ("market_bars",),
        ("market_quotes",),
        ("market_trades",),
        ("mart_daily_market_performance",),
        ("mart_daily_market_performance_yearly",),
        ("mart_daily_trading_volume",),
        ("mart_daily_trading_volume_yearly",),
        ("mart_instrument_performance",),
        ("trade_aggregates_1m",),
    ]
    assert schema_version == [(5,)]


def test_historical_ingestion_is_idempotent_and_preserves_duplicate_source_rows(
    integration_settings: IntegrationSettings,
    tmp_path: Path,
) -> None:
    settings = integration_settings
    require_tcp_service(
        "ClickHouse", settings.clickhouse_host, settings.clickhouse_port
    )
    root = tmp_path / "historical-raw"
    source = root / "sp500" / "AAPL.csv"
    source.parent.mkdir(parents=True)
    with source.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            ("Date", "Low", "Open", "Volume", "High", "Close", "Adjusted Close")
        )
        writer.writerow(("02-01-2020", "9", "10", "100", "12", "11", "10.5"))
        writer.writerow(("02-01-2020", "9", "10", "100", "12", "11", "10.5"))

    client = ClickHouseClient(
        ClickHouseSettings(
            host=settings.clickhouse_host,
            http_port=settings.clickhouse_port,
            database=settings.clickhouse_database,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
        )
    )
    dataset_root = str(root.resolve())
    escaped_root = dataset_root.replace("'", "''")
    schema_initialized = False
    try:
        client.initialize_schema()
        schema_initialized = True
        ingestor = HistoricalClickHouseIngestor(client, batch_size=1)
        inventory = discover_dataset(root)
        first = ingestor.ingest(inventory)
        assert first.rows_inserted == 2

        client.command(
            f"ALTER TABLE `{settings.clickhouse_database}`."
            "historical_ingestion_checkpoints "
            f"DELETE WHERE dataset_root = '{escaped_root}' SETTINGS mutations_sync = 1"
        )
        replay = ingestor.ingest(inventory)
        assert replay.rows_inserted == 2

        count = client.query(
            f"SELECT count() FROM `{settings.clickhouse_database}`."
            "historical_daily_bars_yearly FINAL "
            "WHERE dataset_root = {dataset_root:String}",
            parameters={"dataset_root": dataset_root},
        ).result_set
        assert count == [(2,)]
    finally:
        if schema_initialized:
            client.command(
                f"ALTER TABLE `{settings.clickhouse_database}`.historical_daily_bars_yearly "
                f"DELETE WHERE dataset_root = '{escaped_root}'"
            )
            client.command(
                f"ALTER TABLE `{settings.clickhouse_database}`."
                "historical_ingestion_checkpoints "
                f"DELETE WHERE dataset_root = '{escaped_root}'"
            )
        client.close()


def test_clickhouse_application_user_can_create_insert_and_query(
    integration_settings: IntegrationSettings,
) -> None:
    settings = integration_settings
    require_tcp_service(
        "ClickHouse", settings.clickhouse_host, settings.clickhouse_port
    )

    try:
        client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
            connect_timeout=5,
            send_receive_timeout=10,
        )
        health_result = client.query("SELECT 1").result_set
    except ClickHouseError as exc:
        if getattr(exc, "code", None) == 516 or "authentication" in str(exc).lower():
            pytest.fail(f"Authentication failure connecting to ClickHouse: {exc}")
        pytest.fail(f"Connection failure connecting to ClickHouse: {exc}")
    except OSError as exc:
        pytest.fail(f"Connection failure connecting to ClickHouse: {exc}")

    assert health_result == [(1,)], (
        "Functional test failure: ClickHouse SELECT 1 failed"
    )

    table = f"integration_test_{uuid4().hex}"
    try:
        client.command(
            f"CREATE TEMPORARY TABLE `{table}` "
            "(id UInt32, value String) ENGINE = Memory"
        )
        rows = [(index, f"value-{index:03d}") for index in range(100)]
        client.insert(table, rows, column_names=["id", "value"])

        count_result = client.query(
            f"SELECT count(), min(id), max(id) FROM `{table}`"
        ).result_set
        selected_values = client.query(
            f"SELECT id, value FROM `{table}` WHERE id IN (0, 42, 99) ORDER BY id"
        ).result_set
        assert count_result == [(100, 0, 99)], (
            "Functional test failure: ClickHouse did not return the expected "
            "row count and bounds"
        )
        assert selected_values == [
            (0, "value-000"),
            (42, "value-042"),
            (99, "value-099"),
        ], "Functional test failure: ClickHouse returned unexpected values"
    except ClickHouseError as exc:
        pytest.fail(
            "Functional test failure: ClickHouse application user could not "
            f"complete table operations: {exc}"
        )
    finally:
        client.close()


def test_analytics_query_examples_deduplicate_replayed_rows(
    integration_settings: IntegrationSettings,
) -> None:
    settings = integration_settings
    require_tcp_service(
        "ClickHouse", settings.clickhouse_host, settings.clickhouse_port
    )
    client = clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database=settings.clickhouse_database,
        connect_timeout=5,
        send_receive_timeout=10,
    )
    symbol = f"Q{uuid4().hex[:10].upper()}"
    first_id = uuid4()
    second_id = uuid4()
    quote_id = uuid4()
    bar_id = uuid4()
    aggregation_id = f"{symbol}|2026-01-02T20:30:00Z|1 minute"
    start_time = datetime(2026, 1, 2, 20, 30, tzinfo=timezone.utc)
    trade_times = (
        start_time + timedelta(seconds=15),
        start_time + timedelta(seconds=45),
    )
    end_time = start_time + timedelta(minutes=1)

    def run_query(
        filename: str,
        parameters: dict[str, datetime] | None = None,
    ) -> Sequence[Sequence[object]]:
        query = (_QUERY_DIRECTORY / filename).read_text(encoding="utf-8")
        for table_name in (
            "market_trades",
            "market_quotes",
            "market_bars",
            "trade_aggregates_1m",
        ):
            query = query.replace(
                f"FROM {table_name}", f"FROM analytics_test_{table_name}"
            )
        return client.query(query, parameters=parameters).result_set

    try:
        client.command(
            "CREATE TEMPORARY TABLE analytics_test_market_trades "
            "(event_id UUID, symbol String, event_time DateTime64(6, 'UTC'), "
            "trade_id String, price Decimal(18, 10), quantity Decimal(18, 10), "
            "exchange String) ENGINE = Memory"
        )
        client.command(
            "CREATE TEMPORARY TABLE analytics_test_market_quotes "
            "(event_id UUID, symbol String, event_time DateTime64(6, 'UTC'), "
            "bid_price Decimal(18, 10), ask_price Decimal(18, 10), "
            "bid_size Decimal(18, 10), ask_size Decimal(18, 10)) ENGINE = Memory"
        )
        client.command(
            "CREATE TEMPORARY TABLE analytics_test_market_bars "
            "(event_id UUID, symbol String, interval String, "
            "window_start DateTime64(6, 'UTC'), window_end DateTime64(6, 'UTC'), "
            "open Decimal(18, 10), high Decimal(18, 10), low Decimal(18, 10), "
            "close Decimal(18, 10), volume Decimal(18, 10)) ENGINE = Memory"
        )
        client.command(
            "CREATE TEMPORARY TABLE analytics_test_trade_aggregates_1m "
            "(aggregation_id String, symbol String, "
            "window_start DateTime64(6, 'UTC'), window_end DateTime64(6, 'UTC'), "
            "trade_count UInt64, total_volume Decimal(38, 10), "
            "vwap Nullable(Decimal(18, 10))) ENGINE = Memory"
        )

        trade_rows = [
            (
                first_id,
                symbol,
                trade_times[0],
                "first",
                Decimal("10"),
                Decimal("2"),
                "D",
            ),
            (
                first_id,
                symbol,
                trade_times[0],
                "first",
                Decimal("10"),
                Decimal("2"),
                "D",
            ),
            (
                second_id,
                symbol,
                trade_times[1],
                "second",
                Decimal("12"),
                Decimal("3"),
                "D",
            ),
        ]
        client.insert(
            "analytics_test_market_trades",
            trade_rows,
            column_names=[
                "event_id",
                "symbol",
                "event_time",
                "trade_id",
                "price",
                "quantity",
                "exchange",
            ],
        )
        client.insert(
            "analytics_test_market_quotes",
            [
                (
                    quote_id,
                    symbol,
                    trade_times[1],
                    Decimal("11"),
                    Decimal("13"),
                    Decimal("4"),
                    Decimal("5"),
                ),
                (
                    quote_id,
                    symbol,
                    trade_times[1],
                    Decimal("11"),
                    Decimal("13"),
                    Decimal("4"),
                    Decimal("5"),
                ),
            ],
            column_names=[
                "event_id",
                "symbol",
                "event_time",
                "bid_price",
                "ask_price",
                "bid_size",
                "ask_size",
            ],
        )
        client.insert(
            "analytics_test_market_bars",
            [
                (
                    bar_id,
                    symbol,
                    "1m",
                    start_time,
                    end_time,
                    Decimal("10"),
                    Decimal("12"),
                    Decimal("9"),
                    Decimal("11"),
                    Decimal("5"),
                ),
                (
                    bar_id,
                    symbol,
                    "1m",
                    start_time,
                    end_time,
                    Decimal("10"),
                    Decimal("12"),
                    Decimal("9"),
                    Decimal("11"),
                    Decimal("5"),
                ),
            ],
            column_names=[
                "event_id",
                "symbol",
                "interval",
                "window_start",
                "window_end",
                "open",
                "high",
                "low",
                "close",
                "volume",
            ],
        )
        aggregate_row = (
            aggregation_id,
            symbol,
            start_time,
            end_time,
            2,
            Decimal("5"),
            Decimal("11.2"),
        )
        client.insert(
            "analytics_test_trade_aggregates_1m",
            [aggregate_row, aggregate_row],
            column_names=[
                "aggregation_id",
                "symbol",
                "window_start",
                "window_end",
                "trade_count",
                "total_volume",
                "vwap",
            ],
        )

        range_parameters = {"start_time": start_time, "end_time": end_time}
        latest_trade = run_query("latest_trade_per_symbol.sql")
        latest_quote = run_query("latest_quote_per_symbol.sql")
        latest_bar = run_query("latest_bar_per_symbol.sql")
        ranged_trades = run_query("trades_in_time_range.sql", range_parameters)
        statistics = run_query("price_volume_statistics_by_symbol.sql")
        vwap = run_query("one_minute_vwap.sql")
        trade_counts = run_query("trade_counts_by_symbol.sql")
        highest_volume = run_query("highest_volume_symbols.sql")
        price_range = run_query("price_range_by_period.sql", range_parameters)
    finally:
        client.close()

    assert latest_trade == [
        (
            symbol,
            trade_times[1].replace(tzinfo=None),
            "second",
            Decimal("12"),
            Decimal("3"),
            "D",
        )
    ]
    assert latest_quote == [
        (
            symbol,
            trade_times[1].replace(tzinfo=None),
            Decimal("11"),
            Decimal("13"),
            Decimal("4"),
            Decimal("5"),
        )
    ]
    assert latest_bar == [
        (
            symbol,
            "1m",
            start_time.replace(tzinfo=None),
            end_time.replace(tzinfo=None),
            Decimal("10"),
            Decimal("12"),
            Decimal("9"),
            Decimal("11"),
            Decimal("5"),
        )
    ]
    assert len(ranged_trades) == 2
    assert statistics == [
        (symbol, 2, Decimal("10"), Decimal("12"), Decimal("11"), Decimal("5"))
    ]
    assert vwap == [
        (
            symbol,
            start_time.replace(tzinfo=None),
            end_time.replace(tzinfo=None),
            2,
            Decimal("5"),
            Decimal("11.2"),
        )
    ]
    assert trade_counts == [(symbol, 2)]
    assert highest_volume == [(symbol, Decimal("5"))]
    assert price_range == [(symbol, Decimal("10"), Decimal("12"), Decimal("2"))]
