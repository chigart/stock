import csv
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

from stock_market_platform import cli
from stock_market_platform.config import ClickHouseSettings
from stock_market_platform.historical import HistoricalIngestionReport
from stock_market_platform.historical import cli as historical_cli
from stock_market_platform.historical.models import HistoricalIngestionFileStatus


def _write_sample(path: Path, *, valid: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            ("Date", "Low", "Open", "Volume", "High", "Close", "Adjusted Close")
        )
        writer.writerow(
            (
                "02-01-2020" if valid else "not-a-date",
                "9",
                "10",
                "100",
                "12",
                "11",
                "10.5",
            )
        )


def test_historical_discover_command_avoids_kafka(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _write_sample(tmp_path / "raw" / "sp500" / "AAPL.csv")
    monkeypatch.setattr(
        cli,
        "load_settings",
        lambda: (_ for _ in ()).throw(AssertionError("unexpected Kafka settings")),
    )

    assert cli.main(["historical", "discover", "--root", str(tmp_path / "raw")]) == 0
    output = capsys.readouterr().out
    assert '"symbol": "AAPL"' in output
    assert '"row_count": 1' in output


def test_historical_cli_sends_info_logs_to_stdout(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    _write_sample(raw_root / "nasdaq" / "AAA.csv")
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "stock_market_platform.historical.cli",
            "discover",
            "--root",
            str(raw_root),
        ],
        capture_output=True,
        check=True,
        text=True,
    )

    assert "INFO:__main__:Starting historical discover command" in result.stdout
    assert "Starting historical discover command" not in result.stderr


def test_historical_cli_keeps_errors_on_stderr(tmp_path: Path) -> None:
    raw_root = tmp_path / "empty-raw"
    raw_root.mkdir()
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "stock_market_platform.historical.cli",
            "discover",
            "--root",
            str(raw_root),
        ],
        capture_output=True,
        text=True,
    )

    assert result.returncode == 1
    assert "INFO:__main__:Starting historical discover command" in result.stdout
    assert "ERROR:__main__:Historical dataset command failed" in result.stderr


def test_historical_validate_returns_failure_for_invalid_rows(
    tmp_path: Path,
    capsys,
) -> None:
    _write_sample(tmp_path / "raw" / "sp500" / "AAPL.csv", valid=False)

    assert cli.main(["historical", "validate", "--root", str(tmp_path / "raw")]) == 1
    assert '"invalid_rows": 1' in capsys.readouterr().out


def test_historical_ingest_passes_batch_size_and_closes_client(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _write_sample(tmp_path / "raw" / "sp500" / "AAPL.csv")
    captured: dict[str, object] = {}

    class FakeClient:
        def __init__(self, settings: ClickHouseSettings) -> None:
            captured["settings"] = settings
            self.closed = False

        def close(self) -> None:
            self.closed = True
            captured["closed"] = True

    class FakeIngestor:
        def __init__(self, client: FakeClient, *, batch_size: int) -> None:
            captured["client"] = client
            captured["batch_size"] = batch_size

        def ingest(self, inventory: object) -> HistoricalIngestionReport:
            captured["inventory"] = inventory
            return HistoricalIngestionReport(
                files_processed=1,
                files_skipped=0,
                rows_processed=1,
                rows_inserted=1,
                invalid_rows=0,
                file_errors=0,
                batches_inserted=1,
                issue_counts={},
            )

    monkeypatch.setattr(
        historical_cli,
        "load_clickhouse_settings",
        lambda: ClickHouseSettings(password="test-password"),
    )
    monkeypatch.setattr(historical_cli, "ClickHouseClient", FakeClient)
    monkeypatch.setattr(historical_cli, "HistoricalClickHouseIngestor", FakeIngestor)

    result = cli.main(
        [
            "historical",
            "ingest",
            "--root",
            str(tmp_path / "raw"),
            "--batch-size",
            "17",
        ]
    )

    assert result == 0
    assert captured["batch_size"] == 17
    assert captured["closed"] is True
    assert '"rows_inserted": 1' in capsys.readouterr().out


def test_historical_status_serializes_checkpoint_rows(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    status = HistoricalIngestionFileStatus(
        dataset_root=str((tmp_path / "raw").resolve()),
        source_file="sp500/AAPL.csv",
        file_fingerprint="0" * 64,
        last_source_row=12,
        completed=True,
        updated_at=datetime.fromisoformat("2026-01-01T00:00:00+00:00"),
    )

    class FakeClient:
        def __init__(self, _settings: ClickHouseSettings) -> None:
            del _settings
            self.closed = False

        def close(self) -> None:
            self.closed = True

    def get_status(
        client: object,
        *,
        dataset_root: str,
    ) -> tuple[HistoricalIngestionFileStatus, ...]:
        assert isinstance(client, FakeClient)
        assert dataset_root == str((tmp_path / "raw").resolve())
        return (status,)

    monkeypatch.setattr(
        historical_cli,
        "load_clickhouse_settings",
        lambda: ClickHouseSettings(password="test-password"),
    )
    monkeypatch.setattr(historical_cli, "ClickHouseClient", FakeClient)
    monkeypatch.setattr(historical_cli, "get_ingestion_status", get_status)

    assert cli.main(["historical", "status", "--root", str(tmp_path / "raw")]) == 0
    output = capsys.readouterr().out
    assert '"source_file": "sp500/AAPL.csv"' in output
    assert '"completed": true' in output


def test_historical_complete_workflow_requires_airflow(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["historical", "run"])

    assert exc_info.value.code == 2
    assert "invalid choice: 'run'" in capsys.readouterr().err


def test_standalone_historical_cli_dispatches_direct_subcommand(
    monkeypatch,
    tmp_path: Path,
) -> None:
    captured = []
    monkeypatch.setattr(
        historical_cli,
        "run_historical_command",
        lambda args: captured.append(args) or 0,
    )

    result = historical_cli.main(
        [
            "bronze",
            "--lake-root",
            str(tmp_path / "lake"),
            "--root",
            str(tmp_path / "raw"),
            "--sample-fraction",
            "0.01",
        ]
    )

    assert result == 0
    assert captured[0].historical_command == "bronze"
    assert captured[0].sample_fraction == 0.01
