from __future__ import annotations

import signal

import pytest

from stock_market_platform import stream_process


def test_run_stream_process_registers_and_removes_pid_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    pid_file = tmp_path / "stream.pid"
    monkeypatch.setattr(stream_process, "_PID_FILE", pid_file)
    observed_pid: list[int] = []

    def run() -> int:
        observed_pid.append(int(pid_file.read_text().strip()))
        return 7

    assert stream_process.run_stream_process(run) == 7
    assert observed_pid == [stream_process.os.getpid()]
    assert not pid_file.exists()


def test_run_stream_process_removes_pid_file_after_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    pid_file = tmp_path / "stream.pid"
    monkeypatch.setattr(stream_process, "_PID_FILE", pid_file)

    def fail() -> int:
        raise RuntimeError("stream failed")

    with pytest.raises(RuntimeError, match="stream failed"):
        stream_process.run_stream_process(fail)

    assert not pid_file.exists()


def test_start_rejects_an_already_running_stream(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    pid_file = tmp_path / "stream.pid"
    pid_file.write_text("1234\n")
    monkeypatch.setattr(stream_process, "_PID_FILE", pid_file)
    monkeypatch.setattr(stream_process, "_is_stream_process", lambda _pid: True)

    with pytest.raises(stream_process.StreamProcessError, match="already running"):
        stream_process.run_stream_process(lambda: 0)


def test_active_stream_pid_removes_stale_pid_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    pid_file = tmp_path / "stream.pid"
    pid_file.write_text("1234\n")
    monkeypatch.setattr(stream_process, "_PID_FILE", pid_file)
    monkeypatch.setattr(stream_process, "_is_stream_process", lambda _pid: False)

    assert stream_process.active_stream_pid() is None
    assert not pid_file.exists()


def test_stop_sends_sigterm_and_waits_for_process_exit(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    pid_file = tmp_path / "stream.pid"
    pid_file.write_text("1234\n")
    monkeypatch.setattr(stream_process, "_PID_FILE", pid_file)
    monkeypatch.setattr(stream_process, "active_stream_pid", lambda: 1234)
    process_states = iter((True, False))
    monkeypatch.setattr(
        stream_process, "_is_stream_process", lambda _pid: next(process_states)
    )
    monkeypatch.setattr(stream_process.time, "sleep", lambda _seconds: None)
    signals_sent: list[tuple[int, signal.Signals]] = []
    monkeypatch.setattr(
        stream_process.os,
        "kill",
        lambda pid, sent_signal: signals_sent.append((pid, sent_signal)),
    )

    assert stream_process.stop_stream_process()
    assert signals_sent == [(1234, signal.SIGTERM)]
    assert not pid_file.exists()
