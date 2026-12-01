from uuid import uuid4

import clickhouse_connect
import pytest
from clickhouse_connect.driver.exceptions import ClickHouseError

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import ClickHouseSettings
from tests.infrastructure.availability import require_tcp_service
from tests.infrastructure.config import IntegrationSettings

pytestmark = pytest.mark.integration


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
            "'trade_aggregates_1m') ORDER BY name"
        ).result_set
    except ClickHouseError as exc:
        pytest.fail(f"ClickHouse schema initialization failed: {exc}")
    finally:
        client.close()

    assert table_names == [
        ("market_bars",),
        ("market_quotes",),
        ("market_trades",),
        ("trade_aggregates_1m",),
    ]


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
