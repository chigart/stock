import json
from pathlib import Path

_DASHBOARD_DIRECTORY = (
    Path(__file__).parents[2]
    / "infrastructure"
    / "monitoring"
    / "grafana"
    / "dashboards"
)


def test_provisioned_dashboards_use_prometheus_datasource() -> None:
    dashboards = sorted(_DASHBOARD_DIRECTORY.glob("*.json"))

    assert {path.stem for path in dashboards} == {
        "airflow",
        "clickhouse",
        "infrastructure",
        "kafka",
        "pipeline-overview",
        "spark-batch",
        "spark-streaming",
    }

    for path in dashboards:
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        assert dashboard["uid"]
        assert dashboard["panels"]
        assert all(
            panel["datasource"]["uid"] == "prometheus"
            for panel in dashboard["panels"]
        )


def test_pipeline_overview_excludes_gold_and_has_actual_stages() -> None:
    dashboard = json.loads(
        (_DASHBOARD_DIRECTORY / "pipeline-overview.json").read_text(
            encoding="utf-8"
        )
    )
    queries = [
        target["expr"]
        for panel in dashboard["panels"]
        for target in panel["targets"]
    ]

    assert any('stage=~"raw|bronze|silver|core|marts"' in query for query in queries)
    assert all("gold" not in query.casefold() for query in queries)
