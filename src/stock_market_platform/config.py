import os
from collections.abc import Mapping
from pathlib import Path

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class KafkaSettings(BaseModel):
    model_config = ConfigDict(frozen=True, str_strip_whitespace=True)

    bootstrap_servers: str = Field(default="localhost:9092", min_length=1)
    client_id: str = Field(default="stock-market-platform", min_length=1)
    group_id: str = Field(default="stock-market-platform", min_length=1)
    session_timeout_ms: int = Field(default=45000, ge=1000)
    max_poll_interval_ms: int = Field(default=300000, ge=1000)

    @property
    def producer_config(self) -> dict[str, str | bool | int]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
            "max.in.flight.requests.per.connection": 5,
            "queue.buffering.max.messages": 10_000,
            "queue.buffering.max.kbytes": 65_536,
        }

    def consumer_config(
        self, group_id: str | None = None
    ) -> dict[str, str | bool | int]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "group.id": group_id or self.group_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": self.session_timeout_ms,
            "max.poll.interval.ms": self.max_poll_interval_ms,
        }


def load_settings(
    environment: Mapping[str, str] | None = None,
) -> KafkaSettings:
    dotenv_environment = {
        key: value
        for key, value in dotenv_values(PROJECT_ROOT / ".env").items()
        if value is not None
    }
    dotenv_environment.update(os.environ if environment is None else environment)

    return KafkaSettings(
        bootstrap_servers=dotenv_environment.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        ),
        client_id=dotenv_environment.get("KAFKA_CLIENT_ID", "stock-market-platform"),
        group_id=dotenv_environment.get(
            "KAFKA_CONSUMER_GROUP_ID", "stock-market-platform"
        ),
    )
