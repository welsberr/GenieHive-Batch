from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class ExecutionResult:
    exit_code: int
    stdout: str
    stderr: str
    artifacts: list[Path]


class JobPlugin(Protocol):
    job_type: str
    required_role: str

    def validate_payload(self, payload: dict) -> None:
        ...

    def run(self, payload: dict, *, work_dir: Path) -> ExecutionResult:
        ...

    def command(self, payload: dict) -> list[str]:
        ...

    def output_paths(self, payload: dict) -> list[Path]:
        ...
