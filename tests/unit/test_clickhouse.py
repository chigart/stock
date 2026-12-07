from collections.abc import Generator, Iterator, Sequence
from contextlib import contextmanager

import pytest
from clickhouse_connect.driver.exceptions import OperationalError, ProgrammingError
from pydantic import ValidationError

from stock_market_platform.clickhouse import client as clickhouse_client
from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import (
    ClickHouseSettings,
    load_clickhouse_settings,
)


class _QueryResult:
    def __init__(self, rows: Sequence[Sequence[object]]) -> None:
        self.result_set = rows


class _ClickHouseConnection:
    def __init__(
        self,
        version: object = 0,
        year_range: tuple[object, object] = (None, None),
    ) -> None:
        self.version = version
        self.year_range = year_range
        self.commands: list[str] = []
        self.inserts: list[
            tuple[str, Sequence[Sequence[object]], str | Sequence[str]]
        ] = []
        self.query_parameters: object = None
        self.closed = False
        self.row_blocks: list[Sequence[Sequence[object]]] = []
        self.streamed_query: str | None = None

    def command(self, cmd: str) -> object:
        self.commands.append(cmd)
        return "ok"

    def query(
        self,
        query: str,
        parameters: object = None,
    ) -> _QueryResult:
        self.query_parameters = parameters
        if "SELECT max(version)" in query:
            return _QueryResult([(self.version,)])
        if "minOrNull(toYear(trade_date))" in query:
            return _QueryResult([self.year_range])
        return _QueryResult([])

    @contextmanager
    def query_row_block_stream(
        self,
        query: str,
        parameters: dict[str, object] | Sequence[object] | None = None,
    ) -> Generator[Iterator[Sequence[Sequence[object]]], None, None]:
        self.streamed_query = query
        self.query_parameters = parameters
        yield iter(self.row_blocks)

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
            "CLICKHOUSE_MAX_RETRIES": "4",
            "CLICKHOUSE_RETRY_BACKOFF_SECONDS": "0.5",
        }
    )

    assert settings.host == "127.0.0.1"
    assert settings.http_port == 18123
    assert settings.database == "market_data"
    assert settings.username == "analytics"
    assert settings.insert_batch_size == 250
    assert settings.max_retries == 4
    assert settings.retry_backoff_seconds == 0.5
    assert password not in repr(settings)


def test_clickhouse_settings_reject_nonpositive_insert_batch_size() -> None:
    with pytest.raises(ValidationError):
        ClickHouseSettings(password="test-password", insert_batch_size=0)


@pytest.mark.parametrize(
    ("field", "value"),
    [("max_retries", -1), ("max_retries", 11), ("retry_backoff_seconds", -0.1)],
)
def test_clickhouse_settings_reject_invalid_retry_policy(
    field: str,
    value: int | float,
) -> None:
    with pytest.raises(ValidationError):
        ClickHouseSettings.model_validate({"password": "test-password", field: value})


def test_clickhouse_settings_reject_invalid_database_identifier() -> None:
    with pytest.raises(ValidationError, match="simple SQL identifier"):
        ClickHouseSettings(database="market-data", password="test-password")


def test_clickhouse_client_streams_row_blocks() -> None:
    connection = _ClickHouseConnection()
    connection.row_blocks = [[("AAPL", 101.5)], [("MSFT", 202.5)]]
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    parameters = {"symbol": "AAPL"}
    assert list(client.query_row_blocks("SELECT symbol, price", parameters)) == [
        [("AAPL", 101.5)],
        [("MSFT", 202.5)],
    ]
    assert connection.streamed_query == "SELECT symbol, price"
    assert connection.query_parameters == parameters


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
    assert "historical_daily_bars" in ddl
    assert "historical_ingestion_checkpoints" in ddl
    assert "staging_historical_load_checkpoints" in ddl
    assert "staging_historical_bars" in ddl
    assert "core_fact_daily_bars" in ddl
    assert "mart_daily_market_performance" in ddl
    assert "ENGINE = ReplacingMergeTree" in ddl
    assert "source_file, source_row" in ddl
    assert "DateTime64(6, 'UTC')" in ddl
    assert "Decimal(18, 10)" in ddl
    assert "Decimal(76, 38)" in ddl
    assert "PARTITION BY toYYYYMM(event_time)" in ddl
    assert "ORDER BY (symbol, event_time, event_id)" in ddl
    assert "PARTITION BY toYear(trade_date)" in ddl
    assert connection.version == 5
    assert connection.inserts == [
        ("market_data.schema_migrations", [(1,)], ["version"]),
        ("market_data.schema_migrations", [(2,)], ["version"]),
        ("market_data.schema_migrations", [(3,)], ["version"]),
        ("market_data.schema_migrations", [(4,)], ["version"]),
        ("market_data.schema_migrations", [(5,)], ["version"]),
    ]
    assert len(connection.commands) == first_command_count + 1


def test_schema_initialization_rejects_a_newer_database_version() -> None:
    connection = _ClickHouseConnection(version=6)
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    with pytest.raises(RuntimeError, match="newer than supported"):
        client.initialize_schema()

    assert connection.inserts == []


def test_schema_upgrade_copies_rows_in_bounded_year_partitions() -> None:
    connection = _ClickHouseConnection(version=4, year_range=(2020, 2021))
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    client.initialize_schema()

    copy_commands = [
        command
        for command in connection.commands
        if command.lstrip().startswith("INSERT INTO") and "_yearly" in command
    ]
    assert len(copy_commands) == 10
    assert all(
        "toDate('2020-01-01')" in copy_commands[index] for index in range(0, 10, 2)
    )
    assert all(
        "toDate('2021-01-01')" in copy_commands[index] for index in range(1, 10, 2)
    )
    assert connection.version == 5


def test_schema_initialization_upgrades_version_one_database() -> None:
    connection = _ClickHouseConnection(version=1)
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    client.initialize_schema()

    assert connection.version == 5
    assert connection.inserts == [
        ("market_data.schema_migrations", [(2,)], ["version"]),
        ("market_data.schema_migrations", [(3,)], ["version"]),
        ("market_data.schema_migrations", [(4,)], ["version"]),
        ("market_data.schema_migrations", [(5,)], ["version"]),
    ]
    assert any("staging_historical_bars" in command for command in connection.commands)
    assert not any(
        "CREATE TABLE IF NOT EXISTS `market_data`.market_trades" in command
        for command in connection.commands
    )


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


def test_query_forwards_typed_parameters() -> None:
    connection = _ClickHouseConnection()
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    client.query("SELECT {symbol:String}", parameters={"symbol": "AAPL"})

    assert connection.query_parameters == {"symbol": "AAPL"}


def test_insert_rejects_unsafe_table_name() -> None:
    connection = _ClickHouseConnection()
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password"),
        client=connection,
    )

    with pytest.raises(ValueError, match="simple SQL identifier"):
        client.insert("market_trades; DROP DATABASE market_data", [], [])

    assert connection.inserts == []


def test_insert_retries_transient_clickhouse_errors_with_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FlakyConnection(_ClickHouseConnection):
        def __init__(self) -> None:
            super().__init__()
            self.insert_attempts = 0

        def insert(
            self,
            table: str,
            data: Sequence[Sequence[object]],
            column_names: Sequence[str],
            database: str | None = None,
        ) -> object:
            self.insert_attempts += 1
            if self.insert_attempts < 3:
                if self.insert_attempts == 1:
                    raise OperationalError("HTTP request failed") from ConnectionError(
                        "connection refused"
                    )
                raise OperationalError(
                    "server temporarily unavailable",
                    code=210,
                    name="NETWORK_ERROR",
                )
            return super().insert(table, data, column_names, database)

    connection = FlakyConnection()
    delays: list[float] = []
    monkeypatch.setattr(clickhouse_client.time, "sleep", delays.append)
    client = ClickHouseClient(
        ClickHouseSettings(
            password="test-password",
            max_retries=2,
            retry_backoff_seconds=0.25,
        ),
        client=connection,
    )

    client.insert("market_trades", [(1,)], ["id"])

    assert connection.insert_attempts == 3
    assert delays == [0.25, 0.5]
    assert connection.inserts == [("market_data.market_trades", [(1,)], ["id"])]


def test_insert_does_not_retry_permanent_schema_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class InvalidTableConnection(_ClickHouseConnection):
        def __init__(self) -> None:
            super().__init__()
            self.insert_attempts = 0

        def insert(
            self,
            table: str,
            data: Sequence[Sequence[object]],
            column_names: Sequence[str],
            database: str | None = None,
        ) -> object:
            del table, data, column_names, database
            self.insert_attempts += 1
            raise ProgrammingError("unknown table", code=60, name="UNKNOWN_TABLE")

    connection = InvalidTableConnection()

    def fail_retry(delay: float) -> None:
        del delay
        pytest.fail("permanent errors must not be retried")

    monkeypatch.setattr(clickhouse_client.time, "sleep", fail_retry)
    client = ClickHouseClient(
        ClickHouseSettings(password="test-password", max_retries=3),
        client=connection,
    )

    with pytest.raises(ProgrammingError, match="unknown table"):
        client.insert("market_trades", [(1,)], ["id"])

    assert connection.insert_attempts == 1


def test_connection_creation_retries_transient_os_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _ClickHouseConnection()
    attempts = 0
    delays: list[float] = []

    def connect(**_settings: object) -> _ClickHouseConnection:
        nonlocal attempts
        del _settings
        attempts += 1
        if attempts == 1:
            raise OSError("connection refused")
        return connection

    monkeypatch.setattr(clickhouse_client.clickhouse_connect, "get_client", connect)
    monkeypatch.setattr(clickhouse_client.time, "sleep", delays.append)

    client = ClickHouseClient(
        ClickHouseSettings(
            password="test-password",
            max_retries=1,
            retry_backoff_seconds=0.5,
        )
    )

    assert attempts == 2
    assert delays == [0.5]
    client.close()


def test_unavailable_clickhouse_fails_after_bounded_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0
    delays: list[float] = []

    def connect(**_settings: object) -> _ClickHouseConnection:
        nonlocal attempts
        del _settings
        attempts += 1
        raise OSError("connection refused")

    monkeypatch.setattr(clickhouse_client.clickhouse_connect, "get_client", connect)
    monkeypatch.setattr(clickhouse_client.time, "sleep", delays.append)

    with pytest.raises(OSError, match="connection refused"):
        ClickHouseClient(
            ClickHouseSettings(
                password="test-password",
                max_retries=2,
                retry_backoff_seconds=0.25,
            )
        )

    assert attempts == 3
    assert delays == [0.25, 0.5]
