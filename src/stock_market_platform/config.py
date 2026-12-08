import json
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, field_validator

PROJECT_ROOT = Path(__file__).resolve().parents[2]
_SPARK_DURATION_PATTERN = re.compile(
    r"^[1-9]\d* (?:microseconds?|milliseconds?|seconds?|minutes?|hours?|days?)$",
    re.IGNORECASE,
)
_SPARK_MEMORY_PATTERN = re.compile(r"^[1-9]\d*[kmg]$", re.IGNORECASE)
_SPARK_MASTER_PATTERN = re.compile(
    r"^(?:local(?:\[(?:\*|\d+(?:,\d+)?)\])?|spark://[A-Za-z0-9._-]+:\d+)$"
)
_DATABASE_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _load_environment(environment: Mapping[str, str] | None) -> dict[str, str]:
    values = {
        key: value
        for key, value in dotenv_values(PROJECT_ROOT / ".env").items()
        if value is not None
    }
    values.update(os.environ if environment is None else environment)
    return values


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


class ClickHouseSettings(BaseModel):
    model_config = ConfigDict(frozen=True, str_strip_whitespace=True)

    host: str = Field(default="localhost", min_length=1)
    http_port: int = Field(default=8123, ge=1, le=65535)
    database: str = Field(default="market_data", min_length=1)
    username: str = Field(default="stock_app", min_length=1)
    password: str = Field(min_length=1, repr=False)
    connect_timeout_seconds: int = Field(default=5, ge=1)
    send_receive_timeout_seconds: int = Field(default=10, ge=1)
    insert_batch_size: int = Field(default=1000, ge=1)
    max_retries: int = Field(default=3, ge=0, le=10)
    retry_backoff_seconds: float = Field(default=0.25, ge=0, le=60)

    @field_validator("database")
    @classmethod
    def validate_database_identifier(cls, value: str) -> str:
        if not _DATABASE_IDENTIFIER_PATTERN.fullmatch(value):
            raise ValueError("ClickHouse database must be a simple SQL identifier")
        return value


class DataLakeSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    root: Path = PROJECT_ROOT / "data"

    @field_validator("root", mode="before")
    @classmethod
    def resolve_root(cls, value: object) -> Path:
        if not isinstance(value, (str, Path)) or not str(value).strip():
            raise ValueError("data lake root must not be empty")
        path = Path(value).expanduser()
        return path if path.is_absolute() else PROJECT_ROOT / path


class SparkSettings(BaseModel):
    model_config = ConfigDict(frozen=True, str_strip_whitespace=True)

    master: str = Field(default="local[2]", min_length=1)
    app_name: str = Field(default="market-stream-processing", min_length=1)
    kafka_bootstrap_servers: str = Field(default="localhost:9092", min_length=1)
    checkpoint_dir: Path = Path("./data/checkpoints")
    driver_memory: str = "4g"
    shuffle_partitions: int = Field(default=4, ge=1)
    ui_port: int = Field(default=4040, ge=1, le=65535)
    log_level: Literal[
        "ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"
    ] = "WARN"
    kafka_starting_offsets: str = "earliest"
    watermark_delay: str = "2 minutes"
    trigger_interval: str = "10 seconds"

    @field_validator("master")
    @classmethod
    def validate_master(cls, value: str) -> str:
        if not _SPARK_MASTER_PATTERN.fullmatch(value):
            raise ValueError(
                "Spark master must use local mode or a Spark Standalone URL, "
                "such as 'local[2]' or 'spark://host:7077'"
            )
        return value

    @field_validator("checkpoint_dir", mode="before")
    @classmethod
    def validate_checkpoint_dir(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            raise ValueError("checkpoint directory must not be empty")
        return value

    @field_validator("driver_memory")
    @classmethod
    def validate_driver_memory(cls, value: str) -> str:
        if not _SPARK_MEMORY_PATTERN.fullmatch(value):
            raise ValueError("driver memory must be a positive size such as '4g'")
        return value

    @field_validator("kafka_starting_offsets")
    @classmethod
    def validate_kafka_starting_offsets(cls, value: str) -> str:
        if value in ("earliest", "latest"):
            return value

        try:
            offsets = json.loads(value)
        except json.JSONDecodeError as error:
            raise ValueError(
                "Kafka starting offsets must be 'earliest', 'latest', or a JSON "
                "topic-to-partition offset map"
            ) from error

        if not isinstance(offsets, dict) or not offsets:
            raise ValueError("Kafka starting offsets JSON must be a non-empty object")
        for topic, partitions in offsets.items():
            if (
                not isinstance(topic, str)
                or not topic
                or not isinstance(partitions, dict)
                or not partitions
            ):
                raise ValueError(
                    "Kafka starting offsets must map topic names to partition offsets"
                )
            for partition, offset in partitions.items():
                if (
                    not isinstance(partition, str)
                    or not partition.isdecimal()
                    or type(offset) is not int
                    or offset < -2
                ):
                    raise ValueError(
                        "Kafka partition offsets must be non-negative partition "
                        "numbers and offsets of -2, -1, or greater"
                    )
        return value

    @field_validator("watermark_delay", "trigger_interval")
    @classmethod
    def validate_duration(cls, value: str) -> str:
        if not _SPARK_DURATION_PATTERN.fullmatch(value):
            raise ValueError(
                "duration must be a positive integer and unit, such as '2 minutes'"
            )
        return value


def load_settings(
    environment: Mapping[str, str] | None = None,
) -> KafkaSettings:
    dotenv_environment = _load_environment(environment)

    return KafkaSettings(
        bootstrap_servers=dotenv_environment.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        ),
        client_id=dotenv_environment.get("KAFKA_CLIENT_ID", "stock-market-platform"),
        group_id=dotenv_environment.get(
            "KAFKA_CONSUMER_GROUP_ID", "stock-market-platform"
        ),
    )


def load_clickhouse_settings(
    environment: Mapping[str, str] | None = None,
) -> ClickHouseSettings:
    values = _load_environment(environment)
    return ClickHouseSettings.model_validate(
        {
            "host": values.get("CLICKHOUSE_HOST", "localhost"),
            "http_port": values.get("CLICKHOUSE_HTTP_PORT", "8123"),
            "database": values.get("CLICKHOUSE_DATABASE", "market_data"),
            "username": values.get("CLICKHOUSE_APP_USER", "stock_app"),
            "password": values.get("CLICKHOUSE_APP_PASSWORD"),
            "insert_batch_size": values.get("CLICKHOUSE_INSERT_BATCH_SIZE", "1000"),
            "max_retries": values.get("CLICKHOUSE_MAX_RETRIES", "3"),
            "retry_backoff_seconds": values.get(
                "CLICKHOUSE_RETRY_BACKOFF_SECONDS", "0.25"
            ),
        }
    )


def load_data_lake_settings(
    environment: Mapping[str, str] | None = None,
) -> DataLakeSettings:
    values = _load_environment(environment)
    return DataLakeSettings.model_validate(
        {"root": values.get("DATA_LAKE_ROOT", "data")}
    )


def load_spark_settings(
    environment: Mapping[str, str] | None = None,
) -> SparkSettings:
    values = _load_environment(environment)
    return SparkSettings.model_validate(
        {
            "master": values.get("SPARK_MASTER", "local[2]"),
            "app_name": values.get("SPARK_APP_NAME", "market-stream-processing"),
            "kafka_bootstrap_servers": values.get(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "checkpoint_dir": values.get("SPARK_CHECKPOINT_DIR", "./data/checkpoints"),
            "driver_memory": values.get("SPARK_DRIVER_MEMORY", "4g"),
            "shuffle_partitions": values.get("SPARK_SHUFFLE_PARTITIONS", "4"),
            "ui_port": values.get("SPARK_UI_PORT", "4040"),
            "log_level": values.get("SPARK_LOG_LEVEL", "WARN"),
            "kafka_starting_offsets": values.get(
                "SPARK_KAFKA_STARTING_OFFSETS", "earliest"
            ),
            "watermark_delay": values.get("STREAMING_WATERMARK_DELAY", "2 minutes"),
            "trigger_interval": values.get("STREAMING_TRIGGER_INTERVAL", "10 seconds"),
        }
    )
