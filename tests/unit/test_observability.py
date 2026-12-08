import logging
from types import SimpleNamespace

import pytest
from prometheus_client import CollectorRegistry, generate_latest

from stock_market_platform.observability import (
    observe_pipeline_stage,
    start_metrics_server_from_env,
)


def test_pipeline_stage_pushes_bounded_metrics(monkeypatch) -> None:
    pushes: list[tuple[str, dict[str, str], str]] = []

    def capture_push(
        gateway: str,
        *,
        job: str,
        grouping_key: dict[str, str],
        registry: CollectorRegistry,
        timeout: float,
    ) -> None:
        assert job == "stock_historical_pipeline"
        assert timeout == 2
        pushes.append((gateway, grouping_key, generate_latest(registry).decode()))

    monkeypatch.setattr(
        "stock_market_platform.observability.pushadd_to_gateway",
        capture_push,
    )
    report = SimpleNamespace(
        files_processed=2,
        files_skipped=1,
        rows_processed=20,
        rows_written=18,
        invalid_rows=1,
        duplicate_rows=1,
        quality_issues={"invalid_ohlc": 1, "missing_value": 2},
    )

    result = observe_pipeline_stage(
        "silver",
        lambda: report,
        pushgateway_url="http://pushgateway:9091",
    )

    assert result is report
    gateway, grouping_key, payload = pushes[0]
    assert gateway == "http://pushgateway:9091"
    assert grouping_key == {"stage": "silver"}
    assert 'stock_pipeline_stage_last_run_success{stage="silver"} 1.0' in payload
    assert 'stock_pipeline_stage_rows_written{stage="silver"} 18.0' in payload
    assert 'stock_pipeline_stage_invalid_rows{stage="silver"} 1.0' in payload
    assert "stock_pipeline_quality_issues{" in payload
    assert 'issue_type="invalid_ohlc"' in payload
    assert "symbol=" not in payload


def test_failed_stage_pushes_failure_and_preserves_original_exception(
    monkeypatch,
) -> None:
    payloads: list[str] = []

    def capture_push(
        _gateway: str,
        *,
        registry: CollectorRegistry,
        **_kwargs: object,
    ) -> None:
        payloads.append(generate_latest(registry).decode())

    monkeypatch.setattr(
        "stock_market_platform.observability.pushadd_to_gateway",
        capture_push,
    )

    def fail() -> None:
        raise RuntimeError("batch failed")

    with pytest.raises(RuntimeError, match="batch failed"):
        observe_pipeline_stage(
            "core",
            fail,
            pushgateway_url="http://pushgateway:9091",
        )

    assert 'stock_pipeline_stage_last_run_success{stage="core"} 0.0' in payloads[0]
    assert "stock_pipeline_stage_last_success_timestamp_seconds" not in payloads[0]


def test_unconfigured_pushgateway_does_not_change_operation(monkeypatch) -> None:
    monkeypatch.setenv("PROMETHEUS_PUSHGATEWAY_URL", "")

    assert observe_pipeline_stage("marts", lambda: "done") == "done"


def test_metrics_server_port_is_validated(monkeypatch) -> None:
    started: list[tuple[int, str]] = []
    monkeypatch.setattr(
        "stock_market_platform.observability.start_http_server",
        lambda port, *, addr, registry: started.append((port, addr)),
    )
    monkeypatch.setenv("TEST_METRICS_PORT", "9464")

    start_metrics_server_from_env("TEST_METRICS_PORT")

    assert started == [(9464, "0.0.0.0")]
    monkeypatch.setenv("TEST_METRICS_PORT", "70000")
    with pytest.raises(ValueError, match="between 1 and 65535"):
        start_metrics_server_from_env("TEST_METRICS_PORT")


def test_pushgateway_failure_is_logged_without_masking_stage(
    caplog, monkeypatch
) -> None:
    def fail_push(*_args: object, **_kwargs: object) -> None:
        raise OSError("gateway unavailable")

    monkeypatch.setattr(
        "stock_market_platform.observability.pushadd_to_gateway",
        fail_push,
    )
    with caplog.at_level(
        logging.ERROR, logger="stock_market_platform.observability"
    ):
        result = observe_pipeline_stage(
            "bronze",
            lambda: "finished",
            pushgateway_url="http://pushgateway:9091",
        )

    assert result == "finished"
    assert "Could not publish historical pipeline metrics" in caplog.text
