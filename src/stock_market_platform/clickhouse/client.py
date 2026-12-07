"""Reusable ClickHouse connection for application and schema operations."""

import logging
import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import TypeVar

import clickhouse_connect
from clickhouse_connect.driver.exceptions import (
    ClickHouseError,
    OperationalError,
)

from stock_market_platform.clickhouse.schema import (
    ClickHouseConnection,
    QueryResult,
    initialize_schema,
)
from stock_market_platform.config import ClickHouseSettings

_TABLE_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TRANSIENT_ERROR_NAMES = frozenset(
    {
        "NETWORK_ERROR",
        "SOCKET_TIMEOUT",
        "TIMEOUT_EXCEEDED",
        "TOO_MANY_SIMULTANEOUS_QUERIES",
    }
)
_T = TypeVar("_T")
logger = logging.getLogger(__name__)


def _is_transient_error(error: Exception) -> bool:
    if isinstance(error, (OSError, TimeoutError)):
        return True
    if not isinstance(error, OperationalError):
        return False
    if error.name in _TRANSIENT_ERROR_NAMES:
        return True

    cause = error.__cause__ or error.__context__
    if cause is None:
        return False

    while cause is not None:
        if isinstance(cause, (OSError, TimeoutError)):
            return True
        if isinstance(cause, ClickHouseError):
            return False
        reason = getattr(cause, "reason", None)
        cause = (
            cause.__cause__
            or cause.__context__
            or (reason if isinstance(reason, Exception) else None)
        )
    return True


class ClickHouseClient:
    def __init__(
        self,
        settings: ClickHouseSettings,
        client: ClickHouseConnection | None = None,
    ) -> None:
        self._settings = settings
        self._client = (
            client
            if client is not None
            else self._run_with_retry(
                lambda: clickhouse_connect.get_client(
                    host=settings.host,
                    port=settings.http_port,
                    username=settings.username,
                    password=settings.password,
                    database=settings.database,
                    connect_timeout=settings.connect_timeout_seconds,
                    send_receive_timeout=settings.send_receive_timeout_seconds,
                ),
                operation_name="connect",
            )
        )

    def _run_with_retry(
        self,
        operation: Callable[[], _T],
        *,
        operation_name: str,
    ) -> _T:
        max_attempts = self._settings.max_retries + 1
        for attempt in range(1, max_attempts + 1):
            try:
                return operation()
            except (ClickHouseError, OSError, TimeoutError) as error:
                if not _is_transient_error(error):
                    raise
                if attempt == max_attempts:
                    logger.exception(
                        "ClickHouse operation exhausted transient retries",
                        extra={
                            "operation": operation_name,
                            "attempt": attempt,
                            "max_attempts": max_attempts,
                        },
                    )
                    raise

                delay = min(
                    self._settings.retry_backoff_seconds * (2 ** (attempt - 1)),
                    60,
                )
                logger.warning(
                    "Retrying transient ClickHouse operation",
                    extra={
                        "operation": operation_name,
                        "attempt": attempt,
                        "max_attempts": max_attempts,
                        "backoff_seconds": delay,
                    },
                )
                time.sleep(delay)
        raise RuntimeError("ClickHouse retry loop exited unexpectedly")

    def initialize_schema(self) -> None:
        initialize_schema(self._client, self._settings.database)

    def command(self, command: str) -> object:
        return self._client.command(command)

    def query(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> QueryResult:
        return self._client.query(
            query,
            parameters=None if parameters is None else dict(parameters),
        )

    def query_row_blocks(
        self,
        query: str,
        parameters: Mapping[str, object] | None = None,
    ) -> Iterator[Sequence[Sequence[object]]]:
        """Yield ClickHouse result blocks without buffering the full result."""
        with self._client.query_row_block_stream(
            query,
            parameters=None if parameters is None else dict(parameters),
        ) as blocks:
            yield from blocks

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[object]],
        column_names: Sequence[str],
    ) -> None:
        if not _TABLE_IDENTIFIER_PATTERN.fullmatch(table):
            raise ValueError("ClickHouse table must be a simple SQL identifier")
        self._run_with_retry(
            lambda: self._client.insert(
                table,
                rows,
                column_names=column_names,
                database=self._settings.database,
            ),
            operation_name=f"insert:{table}",
        )

    def close(self) -> None:
        self._client.close()
