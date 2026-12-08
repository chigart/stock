import sys
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType

from stock_market_platform.config import SparkSettings
from stock_market_platform.spark.session import (
    KAFKA_CONNECTOR_PACKAGE,
    create_spark_session,
)


def test_create_spark_session_applies_local_spark_configuration(
    monkeypatch,
) -> None:
    class FakeContext:
        log_level: str | None = None
        uiWebUrl = "http://localhost:4040"

        def setLogLevel(self, level: str) -> None:
            self.log_level = level

    class FakeStreams:
        listener: object | None = None

        def addListener(self, listener: object) -> None:
            self.listener = listener

    class FakeSession:
        def __init__(self) -> None:
            self.sparkContext = FakeContext()
            self.streams = FakeStreams()

    class FakeStreamingQueryListener:
        pass

    class FakeBuilder:
        def __init__(self) -> None:
            self.options: dict[str, object] = {}

        def master(self, value: str) -> "FakeBuilder":
            self.options["master"] = value
            return self

        def appName(self, value: str) -> "FakeBuilder":
            self.options["app_name"] = value
            return self

        def config(self, key: str, value: object) -> "FakeBuilder":
            self.options[key] = value
            return self

        def getOrCreate(self) -> FakeSession:
            return session

    session = FakeSession()
    builder = FakeBuilder()
    pyspark_module = ModuleType("pyspark")
    pyspark_module.__path__ = []
    pyspark_module.__spec__ = ModuleSpec("pyspark", loader=None, is_package=True)
    sql_module = ModuleType("pyspark.sql")
    sql_module.__path__ = []
    sql_module.__spec__ = ModuleSpec("pyspark.sql", loader=None, is_package=True)
    streaming_module = ModuleType("pyspark.sql.streaming")
    streaming_module.__path__ = []
    streaming_module.__spec__ = ModuleSpec(
        "pyspark.sql.streaming", loader=None, is_package=True
    )
    listener_module = ModuleType("pyspark.sql.streaming.listener")
    listener_module.__spec__ = ModuleSpec(
        "pyspark.sql.streaming.listener", loader=None
    )
    setattr(listener_module, "StreamingQueryListener", FakeStreamingQueryListener)
    setattr(
        sql_module,
        "SparkSession",
        type(
            "SparkSession",
            (),
            {"Builder": lambda: builder},
        ),
    )
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.streaming", streaming_module)
    monkeypatch.setitem(
        sys.modules, "pyspark.sql.streaming.listener", listener_module
    )

    result = create_spark_session(
        SparkSettings(
            master="local[1]",
            app_name="test-stream",
            checkpoint_dir=Path("/tmp/test-checkpoints"),
            driver_memory="2g",
            shuffle_partitions=2,
            ui_port=4051,
            log_level="INFO",
        )
    )

    assert result is session
    assert builder.options == {
        "master": "local[1]",
        "app_name": "test-stream",
        "spark.driver.memory": "2g",
        "spark.ui.port": 4051,
        "spark.port.maxRetries": 0,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.streaming.checkpointLocation": "/tmp/test-checkpoints",
        "spark.sql.shuffle.partitions": 2,
        "spark.default.parallelism": 2,
        "spark.jars.packages": KAFKA_CONNECTOR_PACKAGE,
    }
    assert session.sparkContext.log_level == "INFO"
    assert session.streams.listener is not None
