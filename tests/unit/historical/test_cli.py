import csv
from datetime import datetime
from pathlib import Path

from stock_market_platform import cli
from stock_market_platform.config import ClickHouseSettings
from stock_market_platform.historical import HistoricalIngestionReport
from stock_market_platform.historical import cli as historical_cli
from stock_market_platform.historical.models import (
    HistoricalIngestionFileStatus,
    HistoricalLayerReport,
    HistoricalPipelineReport,
)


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


def test_historical_run_passes_the_sample_fraction_and_lake_root(
    tmp_path: Path,
    monkeypatch,
    capsys,
    caplog,
) -> None:
    caplog.set_level("INFO")
    raw_root = tmp_path / "raw"
    _write_sample(raw_root / "nasdaq" / "ABC.csv")
    captured: dict[str, object] = {}

    class FakeClient:
        def __init__(self, _settings: ClickHouseSettings) -> None:
            del _settings

        def initialize_schema(self) -> None:
            captured["initialized"] = True

        def close(self) -> None:
            captured["closed"] = True

    def run_pipeline(
        inventory: object,
        client: object,
        *,
        root: Path,
        batch_size: int,
        sample_fraction: float,
        categories: tuple[str, ...] | None = None,
        symbols: tuple[str, ...] | None = None,
        files: tuple[str, ...] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        gold_datasets: tuple[str, ...] | None = None,
    ) -> HistoricalPipelineReport:
        captured.update(
            {
                "inventory": inventory,
                "client": client,
                "root": root,
                "batch_size": batch_size,
                "sample_fraction": sample_fraction,
                "categories": categories,
                "symbols": symbols,
                "files": files,
                "start_date": start_date,
                "end_date": end_date,
                "gold_datasets": gold_datasets,
            }
        )
        return HistoricalPipelineReport(
            bronze=HistoricalLayerReport(
                layer="bronze",
                files_processed=1,
                files_skipped=0,
                rows_processed=1,
                rows_written=1,
            ),
            silver=HistoricalLayerReport(
                layer="silver",
                files_processed=1,
                files_skipped=0,
                rows_processed=1,
                rows_written=1,
            ),
            warehouse=HistoricalLayerReport(
                layer="warehouse",
                files_processed=1,
                files_skipped=0,
                rows_processed=1,
                rows_written=1,
            ),
            marts=(
                "mart_daily_market_performance_yearly",
                "mart_instrument_performance",
                "mart_daily_trading_volume_yearly",
            ),
        )

    monkeypatch.setattr(
        historical_cli,
        "load_clickhouse_settings",
        lambda: ClickHouseSettings(password="test-password"),
    )
    monkeypatch.setattr(historical_cli, "ClickHouseClient", FakeClient)
    monkeypatch.setattr(historical_cli, "run_historical_pipeline", run_pipeline)

    result = cli.main(
        [
            "historical",
            "run",
            "--root",
            str(raw_root),
            "--lake-root",
            str(tmp_path / "lake"),
            "--sample-fraction",
            "0.05",
            "--batch-size",
            "37",
        ]
    )

    assert result == 0
    assert captured["initialized"] is True
    assert captured["closed"] is True
    assert captured["sample_fraction"] == 0.05
    assert captured["batch_size"] == 37
    assert captured["root"] == tmp_path / "lake"
    assert '"bronze"' in capsys.readouterr().out
    assert "Starting historical run command" in caplog.text
    assert "sample_fraction=0.05" in caplog.text


def test_historical_sample_fraction_must_be_between_zero_and_one() -> None:
    parser = historical_cli.argparse.ArgumentParser()
    historical_cli.add_historical_commands(parser)

    try:
        parser.parse_args(["run", "--sample-fraction", "1.1"])
    except SystemExit as error:
        assert error.code == 2
    else:
        raise AssertionError("invalid sample fraction should be rejected")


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
