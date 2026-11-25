import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[2]
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class IntegrationConfigurationError(ValueError):
    pass


@dataclass(frozen=True)
class IntegrationSettings:
    kafka_bootstrap_servers: tuple[tuple[str, int], ...]
    clickhouse_host: str
    clickhouse_port: int
    clickhouse_database: str
    clickhouse_user: str
    clickhouse_password: str = field(repr=False)
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_database: str = ""
    postgres_user: str = ""
    postgres_password: str = field(default="", repr=False)

    @classmethod
    def from_environment(
        cls, environment: Mapping[str, str | None]
    ) -> "IntegrationSettings":
        kafka_default_port = _port(
            environment.get("KAFKA_HOST_PORT"), "KAFKA_HOST_PORT", 9092
        )
        bootstrap_servers = environment.get("KAFKA_BOOTSTRAP_SERVERS")
        if bootstrap_servers is None:
            bootstrap_servers = f"localhost:{kafka_default_port}"

        clickhouse_database = _required(environment, "CLICKHOUSE_DATABASE")
        postgres_database = _required(environment, "POSTGRES_DATABASE")
        _validate_identifier(clickhouse_database, "CLICKHOUSE_DATABASE")
        _validate_identifier(postgres_database, "POSTGRES_DATABASE")

        return cls(
            kafka_bootstrap_servers=_parse_bootstrap_servers(bootstrap_servers),
            clickhouse_host=_host(environment, "CLICKHOUSE_HOST"),
            clickhouse_port=_port(
                environment.get("CLICKHOUSE_HTTP_PORT"),
                "CLICKHOUSE_HTTP_PORT",
                8123,
            ),
            clickhouse_database=clickhouse_database,
            clickhouse_user=_required(environment, "CLICKHOUSE_APP_USER"),
            clickhouse_password=_required(environment, "CLICKHOUSE_APP_PASSWORD"),
            postgres_host=_host(environment, "POSTGRES_HOST"),
            postgres_port=_port(
                environment.get("POSTGRES_PORT"), "POSTGRES_PORT", 5432
            ),
            postgres_database=postgres_database,
            postgres_user=_required(environment, "POSTGRES_APP_USER"),
            postgres_password=_required(environment, "POSTGRES_APP_PASSWORD"),
        )

    @property
    def kafka_servers_for_client(self) -> list[str]:
        return [
            f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
            for host, port in self.kafka_bootstrap_servers
        ]


def load_settings(
    environment: Mapping[str, str] | None = None,
) -> IntegrationSettings:
    dotenv_environment = {
        key: value
        for key, value in dotenv_values(PROJECT_ROOT / ".env").items()
        if value is not None
    }
    dotenv_environment.update(os.environ if environment is None else environment)
    return IntegrationSettings.from_environment(dotenv_environment)


def _required(environment: Mapping[str, str | None], name: str) -> str:
    value = environment.get(name)
    if value is None or not value.strip():
        raise IntegrationConfigurationError(
            f"Missing required integration test setting: {name}"
        )
    return value


def _host(environment: Mapping[str, str | None], name: str) -> str:
    value = environment.get(name, "localhost")
    if value is None or not value.strip():
        raise IntegrationConfigurationError(f"{name} must not be empty")
    return value.strip()


def _port(value: str | None, name: str, default: int) -> int:
    if value is None:
        return default
    try:
        port = int(value)
    except ValueError as exc:
        raise IntegrationConfigurationError(f"{name} must be an integer port") from exc
    if not 1 <= port <= 65535:
        raise IntegrationConfigurationError(f"{name} must be between 1 and 65535")
    return port


def _validate_identifier(value: str, name: str) -> None:
    if not _IDENTIFIER_PATTERN.fullmatch(value):
        raise IntegrationConfigurationError(f"{name} must be a simple SQL identifier")


def _parse_bootstrap_servers(value: str) -> tuple[tuple[str, int], ...]:
    servers: list[tuple[str, int]] = []
    for server in value.split(","):
        address = server.strip()
        if address.startswith("["):
            closing_bracket = address.find("]")
            if (
                closing_bracket < 0
                or address[closing_bracket + 1 : closing_bracket + 2] != ":"
            ):
                raise IntegrationConfigurationError(
                    "KAFKA_BOOTSTRAP_SERVERS must contain host:port addresses"
                )
            host = address[1:closing_bracket]
            port_text = address[closing_bracket + 2 :]
        else:
            host, separator, port_text = address.rpartition(":")
            if not separator or ":" in host:
                raise IntegrationConfigurationError(
                    "KAFKA_BOOTSTRAP_SERVERS must contain host:port addresses"
                )
        if not host or not port_text:
            raise IntegrationConfigurationError(
                "KAFKA_BOOTSTRAP_SERVERS must contain host:port addresses"
            )
        servers.append((host, _port(port_text, "KAFKA_BOOTSTRAP_SERVERS", 9092)))
    if not servers:
        raise IntegrationConfigurationError(
            "KAFKA_BOOTSTRAP_SERVERS must contain at least one address"
        )
    return tuple(servers)
