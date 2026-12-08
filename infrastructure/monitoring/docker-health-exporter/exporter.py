"""Export Compose container running and health-check state to Prometheus."""

import json
import logging
import os
import time
from collections.abc import Mapping
from urllib.error import URLError
from urllib.request import urlopen

from prometheus_client import CollectorRegistry, Gauge, start_http_server

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

_DOCKER_API = os.environ.get(
    "DOCKER_API_URL", "http://docker-socket-proxy:2375"
).rstrip("/")
_PROJECT_NAME = os.environ.get("COMPOSE_PROJECT_NAME", "stock")
_SCRAPE_INTERVAL_SECONDS = 30
_TIMEOUT_SECONDS = 5
_HEALTH_STATES = ("healthy", "unhealthy", "starting", "running", "stopped", "unknown")
_previous_services: set[str] = set()

registry = CollectorRegistry()
container_running = Gauge(
    "stock_container_running",
    "Whether a Compose container is running.",
    ("service",),
    registry=registry,
)
container_health = Gauge(
    "stock_container_health",
    "One-hot Compose health-check state; running means no health check is defined.",
    ("service", "state"),
    registry=registry,
)
scrape_success = Gauge(
    "stock_docker_health_exporter_scrape_success",
    "Whether the latest Docker Engine API scrape succeeded.",
    registry=registry,
)


def _read_json(url: str) -> object:
    with urlopen(url, timeout=_TIMEOUT_SECONDS) as response:
        return json.load(response)


def _health_state(container: Mapping[str, object]) -> tuple[str, bool]:
    state = container.get("State")
    if not isinstance(state, dict):
        return "unknown", False
    running = state.get("Running") is True
    if not running:
        return "stopped", False
    health = state.get("Health")
    if not isinstance(health, dict):
        return "running", True
    status = health.get("Status")
    if status in {"healthy", "unhealthy", "starting"}:
        return str(status), True
    return "unknown", True


def _snapshot() -> dict[str, tuple[str, bool]]:
    containers = _read_json(f"{_DOCKER_API}/containers/json?all=1")
    if not isinstance(containers, list):
        raise ValueError("Docker Engine returned an invalid container list")

    snapshot: dict[str, tuple[str, bool]] = {}
    for container in containers:
        if not isinstance(container, dict):
            raise ValueError("Docker Engine returned an invalid container")
        labels = container.get("Labels")
        container_id = container.get("Id")
        if not isinstance(labels, dict) or not isinstance(container_id, str):
            raise ValueError("Docker Engine returned invalid container metadata")
        if labels.get("com.docker.compose.project") != _PROJECT_NAME:
            continue
        service = labels.get("com.docker.compose.service")
        if not isinstance(service, str):
            continue
        details = _read_json(f"{_DOCKER_API}/containers/{container_id}/json")
        if not isinstance(details, dict):
            raise ValueError("Docker Engine returned invalid container details")
        health, running = _health_state(details)
        snapshot[service] = (health, running)
    return snapshot


def _publish(snapshot: dict[str, tuple[str, bool]]) -> None:
    current_services = set(snapshot)
    for service in _previous_services - current_services:
        container_running.remove(service)
        for state in _HEALTH_STATES:
            container_health.remove(service, state)

    for service, (health, running) in snapshot.items():
        container_running.labels(service).set(int(running))
        for state in _HEALTH_STATES:
            container_health.labels(service, state).set(int(state == health))
    _previous_services.clear()
    _previous_services.update(current_services)


def main() -> None:
    start_http_server(9417, addr="0.0.0.0", registry=registry)
    while True:
        try:
            _publish(_snapshot())
        except (OSError, URLError, ValueError, json.JSONDecodeError):
            scrape_success.set(0)
            logger.exception("Could not read Compose container health from Docker")
        else:
            scrape_success.set(1)
        time.sleep(_SCRAPE_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
