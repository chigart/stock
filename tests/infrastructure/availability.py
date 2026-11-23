import socket

import pytest


def require_tcp_service(service: str, host: str, port: int) -> None:
    try:
        with socket.create_connection((host, port), timeout=2):
            return
    except OSError as exc:
        pytest.skip(
            f"Infrastructure unavailable: {service} is not reachable at "
            f"{host}:{port} ({exc}). Start the stack with `make up`."
        )


def require_any_tcp_endpoint(
    service: str, endpoints: tuple[tuple[str, int], ...]
) -> None:
    failures: list[str] = []
    for host, port in endpoints:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError as exc:
            failures.append(f"{host}:{port} ({exc})")
    pytest.skip(
        f"Infrastructure unavailable: no {service} bootstrap endpoint is "
        f"reachable ({'; '.join(failures)}). Start the stack with `make up`."
    )
