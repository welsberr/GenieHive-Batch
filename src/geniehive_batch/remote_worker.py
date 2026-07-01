from __future__ import annotations

import base64
import json
import os
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from geniehive_batch import db
from geniehive_batch.environments import run_in_environment
from geniehive_batch.plugins.registry import builtin_plugins
from geniehive_batch.worker import file_sha256


def post_json(base_url: str, path: str, payload: dict[str, Any], token: str | None) -> dict[str, Any]:
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        base_url.rstrip("/") + path,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    if token:
        request.add_header("X-GenieHive-Batch-Token", token)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def artifact_payload(path: Path, work_dir: Path) -> dict[str, Any]:
    content = path.read_bytes()
    try:
        rel = str(path.relative_to(work_dir))
    except ValueError:
        rel = path.name
    return {
        "name": rel,
        "path": str(path),
        "sha256": file_sha256(path),
        "bytes": len(content),
        "media_type": "application/json" if path.suffix == ".json" else None,
        "validated": True,
        "content_base64": base64.b64encode(content).decode("ascii"),
    }


def run_remote_once(
    *,
    base_url: str,
    worker_id: str,
    roles: set[str],
    work_root: str | Path,
    token: str | None = None,
    lease_seconds: int = 600,
    heartbeat_seconds: int = 60,
    reset_stale_seconds: int | None = None,
) -> str:
    claim = post_json(
        base_url,
        "/claim",
        {
            "worker_id": worker_id,
            "roles": sorted(roles),
            "lease_seconds": lease_seconds,
            "reset_stale_seconds": reset_stale_seconds,
        },
        token,
    )
    job = claim.get("job")
    if not job:
        return "idle"

    plugins = builtin_plugins()
    plugin = plugins.get(job["job_type"])
    if plugin is None:
        post_json(
            base_url,
            "/fail",
            {
                "job_id": job["job_id"],
                "error": f"unknown job type: {job['job_type']}",
            },
            token,
        )
        return "failed"

    work_dir = Path(work_root) / job["job_id"]
    work_dir.mkdir(parents=True, exist_ok=True)
    payload = dict(job["payload"])
    environment = claim.get("environment")

    try:
        def heartbeat() -> None:
            post_json(
                base_url,
                "/heartbeat",
                {
                    "job_id": job["job_id"],
                    "worker_id": worker_id,
                    "lease_seconds": lease_seconds,
                },
                token,
            )

        result = run_in_environment(
            plugin,
            payload,
            work_dir=work_dir,
            environment=environment,
            heartbeat=heartbeat,
            heartbeat_seconds=heartbeat_seconds,
        )
        artifacts = [
            artifact_payload(path, work_dir)
            for path in result.artifacts
            if path.exists()
        ]
        post_json(
            base_url,
            "/complete",
            {
                "job_id": job["job_id"],
                "worker_id": worker_id,
                "exit_code": result.exit_code,
                "stdout": result.stdout,
                "stderr": result.stderr,
                "artifacts": artifacts,
            },
            token,
        )
        return "succeeded" if result.exit_code == 0 else "failed"
    except Exception as exc:
        post_json(
            base_url,
            "/fail",
            {
                "job_id": job["job_id"],
                "worker_id": worker_id,
                "error": str(exc),
            },
            token,
        )
        return "failed"


def remote_worker_loop(
    *,
    base_url: str,
    worker_id: str,
    roles: set[str],
    work_root: str | Path,
    token: str | None = None,
    lease_seconds: int = 600,
    heartbeat_seconds: int = 60,
    reset_stale_seconds: int | None = None,
    sleep_seconds: int = 15,
) -> None:
    while True:
        try:
            status = run_remote_once(
                base_url=base_url,
                worker_id=worker_id,
                roles=roles,
                work_root=work_root,
                token=token,
                lease_seconds=lease_seconds,
                heartbeat_seconds=heartbeat_seconds,
                reset_stale_seconds=reset_stale_seconds,
            )
            print(f"{worker_id}: {status}", flush=True)
        except (OSError, urllib.error.URLError) as exc:
            print(f"{worker_id}: coordinator error: {exc}", flush=True)
        time.sleep(sleep_seconds)


def run_remote_workers(
    *,
    base_url: str,
    worker_id_prefix: str,
    roles: set[str],
    work_root: str | Path,
    token: str | None = None,
    lease_seconds: int = 600,
    heartbeat_seconds: int = 60,
    reset_stale_seconds: int | None = None,
    sleep_seconds: int = 15,
    concurrency: int = 1,
) -> None:
    if concurrency < 1:
        raise ValueError("concurrency must be at least 1")
    threads = []
    for index in range(concurrency):
        worker_id = worker_id_prefix if concurrency == 1 else f"{worker_id_prefix}#{index:02d}"
        thread = threading.Thread(
            target=remote_worker_loop,
            kwargs={
                "base_url": base_url,
                "worker_id": worker_id,
                "roles": roles,
                "work_root": Path(work_root) / worker_id.replace("/", "_").replace(":", "_"),
                "token": token,
                "lease_seconds": lease_seconds,
                "heartbeat_seconds": heartbeat_seconds,
                "reset_stale_seconds": reset_stale_seconds if index == 0 else None,
                "sleep_seconds": sleep_seconds,
            },
            daemon=False,
        )
        thread.start()
        threads.append(thread)
    for thread in threads:
        thread.join()


def token_from_env(env_name: str | None) -> str | None:
    return os.environ.get(env_name) if env_name else None
