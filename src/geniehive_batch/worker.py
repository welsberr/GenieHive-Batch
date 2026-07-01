from __future__ import annotations

import hashlib
from pathlib import Path

from geniehive_batch import db
from geniehive_batch.environments import run_in_environment
from geniehive_batch.plugins.registry import builtin_plugins


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_one(
    *,
    db_path: str | Path,
    worker_id: str,
    roles: set[str],
    work_root: str | Path,
    lease_seconds: int = 600,
    heartbeat_seconds: int = 60,
    reset_stale_seconds: int | None = None,
) -> str:
    plugins = builtin_plugins()
    with db.connect(db_path) as conn:
        db.initialize(conn)
        if reset_stale_seconds is not None:
            db.reset_stale_jobs(conn, older_than_seconds=reset_stale_seconds)
        job = db.claim_job(conn, worker_id=worker_id, roles=roles, lease_seconds=lease_seconds)
        if job is None:
            return "idle"
        db.mark_running(conn, job_id=job["job_id"], worker_id=worker_id)
        payload = db.decode_payload(job["payload_json"])
        environment = db.get_environment(conn, job["environment_id"])

    plugin = plugins.get(job["job_type"])
    if plugin is None:
        with db.connect(db_path) as conn:
            db.mark_failed(conn, job_id=job["job_id"], error=f"unknown job type: {job['job_type']}")
        return "failed"

    work_dir = Path(work_root) / job["job_id"]
    work_dir.mkdir(parents=True, exist_ok=True)

    try:
        def heartbeat() -> None:
            with db.connect(db_path) as conn:
                db.heartbeat(
                    conn,
                    job_id=job["job_id"],
                    worker_id=worker_id,
                    lease_seconds=lease_seconds,
                )

        result = run_in_environment(
            plugin,
            payload,
            work_dir=work_dir,
            environment=environment,
            heartbeat=heartbeat,
            heartbeat_seconds=heartbeat_seconds,
        )
        with db.connect(db_path) as conn:
            for artifact in result.artifacts:
                size = artifact.stat().st_size if artifact.exists() else None
                digest = file_sha256(artifact) if artifact.exists() else None
                db.add_artifact(
                    conn,
                    job_id=job["job_id"],
                    name=artifact.name,
                    path=str(artifact),
                    sha256=digest,
                    bytes_count=size,
                    media_type="application/json" if artifact.suffix == ".json" else None,
                    validated=artifact.exists(),
                )
            if result.exit_code == 0:
                db.mark_succeeded(
                    conn,
                    job_id=job["job_id"],
                    exit_code=result.exit_code,
                    stdout_tail=result.stdout,
                    stderr_tail=result.stderr,
                )
                return "succeeded"
            db.mark_failed(
                conn,
                job_id=job["job_id"],
                error=f"exit code {result.exit_code}",
                exit_code=result.exit_code,
                stdout_tail=result.stdout,
                stderr_tail=result.stderr,
            )
            return "failed"
    except Exception as exc:
        with db.connect(db_path) as conn:
            db.mark_failed(conn, job_id=job["job_id"], error=str(exc))
        return "failed"
