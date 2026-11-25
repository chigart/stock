from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from tests.infrastructure.availability import require_tcp_service
from tests.infrastructure.config import IntegrationSettings

pytestmark = pytest.mark.integration


def test_postgres_application_user_can_create_insert_and_query(
    integration_settings: IntegrationSettings,
) -> None:
    settings = integration_settings
    require_tcp_service("PostgreSQL", settings.postgres_host, settings.postgres_port)

    try:
        connection = psycopg.connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_database,
            user=settings.postgres_user,
            password=settings.postgres_password,
            connect_timeout=5,
            autocommit=True,
        )
    except psycopg.Error as exc:
        if exc.sqlstate is not None and exc.sqlstate.startswith("28"):
            pytest.fail(f"Authentication failure connecting to PostgreSQL: {exc}")
        pytest.fail(f"Connection failure connecting to PostgreSQL: {exc}")

    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            health_result = cursor.fetchone()
        assert health_result == (1,), (
            "Functional test failure: PostgreSQL SELECT 1 failed"
        )

        table = f"integration_test_{uuid4().hex}"
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    sql.SQL(
                        "CREATE TEMP TABLE {} "
                        "(id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
                    ).format(sql.Identifier(table))
                )
                cursor.executemany(
                    sql.SQL("INSERT INTO {} (id, value) VALUES (%s, %s)").format(
                        sql.Identifier(table)
                    ),
                    [(index, f"value-{index:03d}") for index in range(10)],
                )
                cursor.execute(
                    sql.SQL("SELECT id, value FROM {} ORDER BY id").format(
                        sql.Identifier(table)
                    )
                )
                rows = cursor.fetchall()
            assert rows == [(index, f"value-{index:03d}") for index in range(10)], (
                "Functional test failure: PostgreSQL returned unexpected records"
            )
        except psycopg.OperationalError as exc:
            pytest.fail(f"Connection failure during PostgreSQL operations: {exc}")
        except psycopg.Error as exc:
            pytest.fail(
                "Functional test failure: PostgreSQL application user could not "
                f"complete temporary table operations: {exc}"
            )
    finally:
        connection.close()
