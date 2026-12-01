from collections.abc import Sequence

import pytest
from pydantic import ValidationError

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import (
    ClickHouseSettings,
    load_clickhouse_settings,
)


class _QueryResult:
    def __init__(self, rows: Sequence[Sequence[object]]) -> None:
        self.result_set = rows


class _ClickHouseConnection:
    def __init__(self, version: object = 0) -> None:
        self.version = version
        self.commands: list[str] = []
        self.inserts: list[
            tuple[str, Sequence[Sequence[object]], str | Sequence[str]]
        ] = []
        self.closed = False

    def command(self, cmd: str) -> object:
        self.commands.append(cmd)
        return "ok"

    def query(self, query: str) -> _QueryResult:
        assert "SELECT max(version)" in query
        return _QueryResult([(self.version,)])

    def insert(
        self,
        table: str,
        data: Sequence[Sequence[object]],
        column_names: Sequence[str],
        database: str | None = None,
    ) -> object:
        self.inserts.append((f"{database}.{table}", data, column_names))
        if table == "schema_migrations":
            self.version = data[0][0]
        return "ok"

    def close(self) -> None:
        self.closed = True


def test_clickhouse_settings_load_from_environment_and_hide_password() -> None:
    password = "test-clickhouse-password"
    settings = load_clickhouse_settings(
        {
            "CLICKHOUSE_HOST": "127.0.0.1",
            "CLICKHOUSE_HTTP_PORT": "18123",
            "CLICKHOUSE_DATABASE": "market_data",
            "CLICKHOUSE_APP_USER": "analytics",
            "CLICKHOUSE_APP_PASSWORD": password,
            "CLICKHOUSE_INSERT_BATCH_SIZE": "250",
        }
    )

    assert settings.host == "127.0.0.1"
    assert settings.http_port == 18123
    assert settings.database == "market_data"
    assert settings.username == "analytics"
    assert settings.insert_batch_size == 250
    assert password not in repr(settings)


def test_clickhouse_settings_reject_nonpositive_insert_batch_size() -> None:
    with pytest.raises(ValidationError):
        ClickHouseSettings(password="test-password", insert_batch_size=0)


def test_clickhouse_settings_reject_invalid_database_identifier() -> None:
    with pytest.raises(ValidationError, match="simple SQL identifier"):
        ClickHouseSettings(database="market-data", password="test-password")


def test_schema_initialization_creates_tables_and_is_idempotent() -> None:
    connection = _ClickHouseConnection()
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    client.initialize_schema()
    first_command_count = len(connection.commands)
    client.initialize_schema()

    ddl = "\n".join(connection.commands)
    assert "market_trades" in ddl
    assert "market_quotes" in ddl
    assert "market_bars" in ddl
    assert "trade_aggregates_1m" in ddl
    assert "DateTime64(6, 'UTC')" in ddl
    assert "Decimal(18, 10)" in ddl
    assert "PARTITION BY toYYYYMM(event_time)" in ddl
    assert "ORDER BY (symbol, event_time, event_id)" in ddl
    assert connection.version == 1
    assert connection.inserts == [
        ("market_data.schema_migrations", [(1,)], ["version"])
    ]
    assert len(connection.commands) == first_command_count + 1


def test_schema_initialization_rejects_a_newer_database_version() -> None:
    connection = _ClickHouseConnection(version=2)
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    with pytest.raises(RuntimeError, match="newer than supported"):
        client.initialize_schema()

    assert connection.inserts == []


def test_schema_initialization_rejects_a_non_integer_database_version() -> None:
    connection = _ClickHouseConnection(version="invalid")
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    with pytest.raises(RuntimeError, match="invalid schema version"):
        client.initialize_schema()

    assert connection.inserts == []


def test_client_closes_the_connection() -> None:
    connection = _ClickHouseConnection()
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    client.close()

    assert connection.closed


def test_insert_rejects_unsafe_table_name() -> None:
    connection = _ClickHouseConnection()
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    with pytest.raises(ValueError, match="simple SQL identifier"):
        client.insert("market_trades; DROP DATABASE market_data", [], [])

    assert connection.inserts == []
