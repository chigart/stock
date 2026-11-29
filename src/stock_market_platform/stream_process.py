"""Local process control for the foreground Spark streaming application."""

from __future__ import annotations

import os
import signal
import time
from collections.abc import Callable
from pathlib import Path

from stock_market_platform.config import PROJECT_ROOT

_PID_FILE = PROJECT_ROOT / ".run" / "stock-market-platform-stream.pid"
_PROCESS_ARGUMENTS = (
    b"-m",
    b"stock_market_platform",
    b"stream",
    b"start",
)
_STOP_TIMEOUT_SECONDS = 30


class StreamProcessError(RuntimeError):
    """Raised when the local streaming process cannot be controlled safely."""


def _read_pid(pid_file: Path) -> int | None:
    try:
        contents = pid_file.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return None
    try:
        pid = int(contents)
    except ValueError as error:
        raise StreamProcessError(f"Invalid stream PID file: {pid_file}") from error
    if pid < 2:
        raise StreamProcessError(f"Invalid PID in stream PID file: {pid_file}")
    return pid


def _is_stream_process(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError as error:
        raise StreamProcessError(
            f"Cannot verify streaming process with PID {pid}"
        ) from error

    try:
        arguments = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    except FileNotFoundError:
        return False
    except OSError as error:
        raise StreamProcessError(
            f"Cannot verify command line for streaming PID {pid}: {error}"
        ) from error
    arguments = [argument for argument in arguments if argument]
    return any(
        tuple(arguments[index : index + len(_PROCESS_ARGUMENTS)])
        == _PROCESS_ARGUMENTS
        for index in range(len(arguments) - len(_PROCESS_ARGUMENTS) + 1)
    )


def _remove_pid_file(pid_file: Path, pid: int) -> None:
    if _read_pid(pid_file) == pid:
        try:
            pid_file.unlink()
        except FileNotFoundError:
            pass


def run_stream_process(run: Callable[[], int]) -> int:
    """Run once as the locally registered stream process."""
    _PID_FILE.parent.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            descriptor = os.open(
                _PID_FILE,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                0o600,
            )
        except FileExistsError:
            pid = _read_pid(_PID_FILE)
            if pid is None:
                continue
            if _is_stream_process(pid):
                raise StreamProcessError(
                    f"Spark streaming is already running with PID {pid}"
                )
            _remove_pid_file(_PID_FILE, pid)
            continue
        break

    pid = os.getpid()
    try:
        with os.fdopen(descriptor, "w", encoding="ascii") as pid_file:
            pid_file.write(f"{pid}\n")
    except BaseException:
        _PID_FILE.unlink(missing_ok=True)
        raise

    try:
        return run()
    finally:
        _remove_pid_file(_PID_FILE, pid)


def active_stream_pid() -> int | None:
    """Return the active stream PID, removing a stale PID file if needed."""
    pid = _read_pid(_PID_FILE)
    if pid is None:
        return None
    if _is_stream_process(pid):
        return pid
    _remove_pid_file(_PID_FILE, pid)
    return None


def stop_stream_process() -> bool:
    """Request graceful shutdown and wait for the local stream process."""
    pid = active_stream_pid()
    if pid is None:
        return False

    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + _STOP_TIMEOUT_SECONDS
    while _is_stream_process(pid):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.2)
    _remove_pid_file(_PID_FILE, pid)
    return True
