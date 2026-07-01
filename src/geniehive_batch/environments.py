from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path
from sqlite3 import Row
from typing import Callable

from geniehive_batch.plugins.base import ExecutionResult, JobPlugin


HeartbeatCallback = Callable[[], None]


def image_ref(environment: Row) -> str:
    image = environment["image"]
    digest = environment["digest"]
    if digest:
        return f"{image}@{digest}" if not digest.startswith("sha256:") else f"{image}@{digest}"
    return image


def dry_run_result(command: list[str], payload: dict, work_dir: Path) -> ExecutionResult:
    dry_run_artifact = work_dir / "dry-run-command.json"
    dry_run_artifact.write_text(
        json.dumps({"command": command, "payload": payload}, indent=2) + "\n",
        encoding="utf-8",
    )
    return ExecutionResult(
        exit_code=0,
        stdout="dry run; command not executed\n",
        stderr="",
        artifacts=[dry_run_artifact],
    )


def validate_output_artifacts(plugin: JobPlugin, payload: dict, work_dir: Path) -> list[Path]:
    artifacts = []
    for path in plugin.output_paths(payload):
        artifact = path if path.is_absolute() else work_dir / path
        if artifact.exists():
            artifacts.append(artifact)
    for artifact in artifacts:
        if artifact.suffix == ".json":
            json.loads(artifact.read_text(encoding="utf-8"))
    return artifacts


def run_command(
    command: list[str],
    *,
    work_dir: Path,
    heartbeat: HeartbeatCallback | None = None,
    heartbeat_seconds: float = 60,
) -> subprocess.CompletedProcess[str]:
    process = subprocess.Popen(
        command,
        cwd=work_dir,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    interval = max(0.05, heartbeat_seconds)
    next_heartbeat = time.monotonic() + interval
    while process.poll() is None:
        if heartbeat is not None and time.monotonic() >= next_heartbeat:
            heartbeat()
            next_heartbeat = time.monotonic() + interval
        time.sleep(min(1.0, interval / 4))
    stdout, stderr = process.communicate()
    return subprocess.CompletedProcess(
        args=command,
        returncode=process.returncode,
        stdout=stdout,
        stderr=stderr,
    )


def run_host(
    plugin: JobPlugin,
    payload: dict,
    *,
    work_dir: Path,
    heartbeat: HeartbeatCallback | None = None,
    heartbeat_seconds: int = 60,
) -> ExecutionResult:
    plugin.validate_payload(payload)
    if not bool(payload.get("execute")):
        return dry_run_result(plugin.command(payload), payload, work_dir)
    completed = run_command(
        plugin.command(payload),
        work_dir=work_dir,
        heartbeat=heartbeat,
        heartbeat_seconds=heartbeat_seconds,
    )
    artifacts = validate_output_artifacts(plugin, payload, work_dir) if completed.returncode == 0 else []
    return ExecutionResult(
        exit_code=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        artifacts=artifacts,
    )


def docker_command(environment: Row, plugin: JobPlugin, payload: dict, work_dir: Path) -> list[str]:
    config = json.loads(environment["runner_config_json"] or "{}")
    runtime = config.get("runtime", "docker")
    memory = config.get("memory", "2g")
    cpus = str(config.get("cpus", "1"))
    network = config.get("network", "none")
    container_work_dir = config.get("work_dir", "/work")
    container_payload = dict(payload)
    if "entrypoint" in config:
        container_payload["track2_binary"] = config["entrypoint"]
    inner = plugin.command(container_payload)
    return [
        runtime,
        "run",
        "--rm",
        "--network",
        network,
        "--cpus",
        cpus,
        "--memory",
        memory,
        "--pids-limit",
        str(config.get("pids_limit", 256)),
        "-v",
        f"{work_dir}:{container_work_dir}:rw",
        "-w",
        container_work_dir,
        image_ref(environment),
        *inner,
    ]


def run_oci(
    plugin: JobPlugin,
    payload: dict,
    *,
    work_dir: Path,
    environment: Row,
    heartbeat: HeartbeatCallback | None = None,
    heartbeat_seconds: int = 60,
) -> ExecutionResult:
    plugin.validate_payload(payload)
    command = docker_command(environment, plugin, payload, work_dir)
    if not bool(payload.get("execute")):
        return dry_run_result(command, payload, work_dir)
    completed = run_command(
        command,
        work_dir=work_dir,
        heartbeat=heartbeat,
        heartbeat_seconds=heartbeat_seconds,
    )
    artifacts = validate_output_artifacts(plugin, payload, work_dir) if completed.returncode == 0 else []
    return ExecutionResult(
        exit_code=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        artifacts=artifacts,
    )


def run_in_environment(
    plugin: JobPlugin,
    payload: dict,
    *,
    work_dir: Path,
    environment: Row | None,
    heartbeat: HeartbeatCallback | None = None,
    heartbeat_seconds: int = 60,
) -> ExecutionResult:
    if environment is None or environment["environment_type"] == "host":
        return run_host(
            plugin,
            payload,
            work_dir=work_dir,
            heartbeat=heartbeat,
            heartbeat_seconds=heartbeat_seconds,
        )
    if environment["environment_type"] == "oci":
        return run_oci(
            plugin,
            payload,
            work_dir=work_dir,
            environment=environment,
            heartbeat=heartbeat,
            heartbeat_seconds=heartbeat_seconds,
        )
    raise ValueError(f"unsupported environment type: {environment['environment_type']}")
