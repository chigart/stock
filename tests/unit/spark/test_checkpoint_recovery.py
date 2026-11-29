from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.Builder()
        .master("local[1]")
        .appName("spark-checkpoint-recovery-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_file_stream_checkpoint_resumes_without_replaying_committed_files(
    spark: SparkSession, tmp_path: Path
) -> None:
    input_dir = tmp_path / "input"
    output_dir = tmp_path / "output"
    checkpoint_dir = tmp_path / "checkpoint"
    input_dir.mkdir()

    def run_query() -> None:
        stream = spark.readStream.schema("event_id string, value integer").json(
            str(input_dir)
        )
        query = (
            stream.writeStream.format("json")
            .outputMode("append")
            .option("path", str(output_dir))
            .option("checkpointLocation", str(checkpoint_dir))
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

    def write_input(filename: str, event_id: str, value: int) -> None:
        (input_dir / filename).write_text(
            json.dumps({"event_id": event_id, "value": value}) + "\n",
            encoding="utf-8",
        )

    def read_output() -> list[dict[str, object]]:
        return [
            json.loads(line)
            for path in output_dir.glob("*.json")
            for line in path.read_text(encoding="utf-8").splitlines()
        ]

    write_input("batch-1.json", "event-1", 1)
    run_query()

    write_input("batch-2.json", "event-2", 2)
    run_query()

    events_by_id: dict[str, int] = {}
    for event in read_output():
        event_id = event.get("event_id")
        value = event.get("value")
        assert isinstance(event_id, str)
        assert isinstance(value, int)
        events_by_id[event_id] = value

    assert events_by_id == {"event-1": 1, "event-2": 2}
