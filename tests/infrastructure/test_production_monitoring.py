import json
import re
from pathlib import Path

_MONITORING_DIRECTORY = (
    Path(__file__).parents[2] / "infrastructure" / "production" / "monitoring"
)
_COMPOSE_FILE = (
    Path(__file__).parents[2]
    / "infrastructure"
    / "production"
    / "compose"
    / "monitoring.yml"
)


def _service_block(configuration: str, service_name: str) -> str:
    lines = configuration.splitlines()
    start = lines.index(f"  {service_name}:")
    block = [lines[start]]
    for line in lines[start + 1 :]:
        if line.startswith("  ") and not line.startswith("    "):
            break
        block.append(line)
    return "\n".join(block)


def test_production_dashboard_uses_production_prometheus() -> None:
    dashboard = json.loads(
        (_MONITORING_DIRECTORY / "grafana/dashboards/production-overview.json")
        .read_text(encoding="utf-8")
    )

    assert dashboard["uid"] == "production-overview"
    assert dashboard["panels"]
    assert all(
        panel["datasource"]["uid"] == "prometheus"
        for panel in dashboard["panels"]
    )
    queries = [
        target["expr"]
        for panel in dashboard["panels"]
        for target in panel["targets"]
    ]
    assert any("stock_api_requests_total" in query for query in queries)
    assert any("caddy_http_requests_total" in query for query in queries)
    assert any("pg_stat_activity_count" in query for query in queries)
    assert any("ClickHouseProfileEvents_FailedSelectQuery" in query for query in queries)


def test_production_prometheus_scrapes_only_production_services() -> None:
    config = (_MONITORING_DIRECTORY / "prometheus.yml").read_text(
        encoding="utf-8"
    )

    for service in (
        "api:8000",
        "caddy:9180",
        "clickhouse:9363",
        "postgres-exporter:9187",
        "node-exporter:9100",
        "cadvisor:8080",
    ):
        assert service in config
    assert "kafka:" not in config
    assert "airflow" not in config


def test_production_monitoring_ports_and_resource_limits_are_private() -> None:
    configuration = _COMPOSE_FILE.read_text(encoding="utf-8")

    for service in (
        "prometheus",
        "alertmanager",
        "node-exporter",
        "cadvisor",
        "postgres-exporter",
    ):
        assert "    ports:" not in _service_block(configuration, service)

    grafana = _service_block(configuration, "grafana")
    assert '127.0.0.1:${GRAFANA_PORT:-3000}:3000' in grafana
    assert "      - grafana-access\n      - monitoring" in grafana
    assert re.search(
        r"(?m)^  grafana-access:\n"
        r"    name: stock-simulator-grafana-access\n"
        r"    driver: bridge\n"
        r"    internal: false$",
        configuration,
    )
    memory_limits = [
        int(value)
        for value in re.findall(r"^\s+mem_limit: (\d+)m$", configuration, re.M)
    ]
    assert sum(memory_limits) <= 600


def test_production_alerts_cover_service_and_resource_failures() -> None:
    rules = (_MONITORING_DIRECTORY / "alerts.yml").read_text(
        encoding="utf-8"
    )

    for alert in (
        "ProductionTargetUnavailable",
        "ProductionApiErrorRateHigh",
        "ProductionApiLatencyHigh",
        "ProductionAlertDeliveryFailed",
        "ProductionHostMemoryHigh",
        "ProductionHostDiskLow",
        "ProductionPostgresConnectionsHigh",
        "ProductionClickHouseSelectFailures",
    ):
        assert f"alert: {alert}" in rules
