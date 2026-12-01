"""Explicit report serialization helpers."""

from pathlib import Path

from pydantic import BaseModel


def write_json_report(report: BaseModel, output_path: Path) -> None:
    """Write a Pydantic inventory or report as UTF-8 JSON to the given path."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(report.model_dump_json(indent=2), encoding="utf-8")
