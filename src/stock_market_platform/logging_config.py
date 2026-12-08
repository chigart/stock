"""Console logging configuration for command-line entry points."""

import logging
import sys


class _LogLevelFilter(logging.Filter):
    def __init__(
        self,
        *,
        minimum: int | None = None,
        maximum: int | None = None,
    ) -> None:
        super().__init__()
        self._minimum = minimum
        self._maximum = maximum

    def filter(self, record: logging.LogRecord) -> bool:
        return (self._minimum is None or record.levelno >= self._minimum) and (
            self._maximum is None or record.levelno <= self._maximum
        )


def configure_cli_logging() -> None:
    """Send informational logs to stdout and warnings/errors to stderr."""
    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.addFilter(_LogLevelFilter(maximum=logging.INFO))
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.addFilter(_LogLevelFilter(minimum=logging.WARNING))
    logging.basicConfig(
        level=logging.INFO,
        handlers=[stdout_handler, stderr_handler],
    )
