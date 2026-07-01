from __future__ import annotations

import base64
import hashlib
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from sqlite3 import Row
from typing import Any

from geniehive_batch import db


def row_dict(row: Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


def json_response(handler: BaseHTTPRequestHandler, status: int, payload: dict[str, Any]) -> None:
    body = json.dumps(payload, sort_keys=True).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def safe_artifact_name(name: str) -> str:
    clean = Path(name).name
    if not clean or clean in {".", ".."}:
        raise ValueError(f"invalid artifact name: {name!r}")
    return clean


def sha256_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


class BatchRequestHandler(BaseHTTPRequestHandler):
    server: "BatchHTTPServer"

    def log_message(self, format: str, *args: Any) -> None:
        if self.server.quiet:
            return
        super().log_message(format, *args)

    def authorized(self) -> bool:
        if not self.server.token:
            return True
        return self.headers.get("X-GenieHive-Batch-Token") == self.server.token

    def read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:
        if not self.authorized():
            json_response(self, 403, {"error": "forbidden"})
            return
        if self.path == "/health":
            json_response(self, 200, {"status": "ok"})
            return
        if self.path == "/status":
            with db.connect(self.server.db_path) as conn:
                db.initialize(conn)
                rows = conn.execute(
                    """
                    select job_type, status, count(*) as count
                    from jobs
                    group by job_type, status
                    order by job_type, status
                    """
                ).fetchall()
            json_response(
                self,
                200,
                {"jobs": [dict(row) for row in rows]},
            )
            return
        json_response(self, 404, {"error": "not found"})

    def do_POST(self) -> None:
        if not self.authorized():
            json_response(self, 403, {"error": "forbidden"})
            return
        try:
            if self.path == "/claim":
                self.handle_claim()
                return
            if self.path == "/complete":
                self.handle_complete()
                return
            if self.path == "/heartbeat":
                self.handle_heartbeat()
                return
            if self.path == "/fail":
                self.handle_fail()
                return
            json_response(self, 404, {"error": "not found"})
        except Exception as exc:
            json_response(self, 500, {"error": str(exc)})

    def handle_claim(self) -> None:
        payload = self.read_json()
        worker_id = str(payload["worker_id"])
        roles = set(payload.get("roles") or [])
        lease_seconds = int(payload.get("lease_seconds", 600))
        reset_stale_seconds = payload.get("reset_stale_seconds")
        with db.connect(self.server.db_path) as conn:
            db.initialize(conn)
            if reset_stale_seconds is not None:
                db.reset_stale_jobs(conn, older_than_seconds=int(reset_stale_seconds))
            job = db.claim_job(
                conn,
                worker_id=worker_id,
                roles=roles,
                lease_seconds=lease_seconds,
            )
            if job is None:
                json_response(self, 200, {"job": None})
                return
            db.mark_running(conn, job_id=job["job_id"], worker_id=worker_id)
            environment = db.get_environment(conn, job["environment_id"])
            job_payload = db.decode_payload(job["payload_json"])
            job_dict = row_dict(job)
            assert job_dict is not None
            job_dict["payload"] = job_payload
            job_dict.pop("payload_json", None)
        json_response(
            self,
            200,
            {
                "job": job_dict,
                "environment": row_dict(environment),
            },
        )

    def handle_complete(self) -> None:
        payload = self.read_json()
        job_id = str(payload["job_id"])
        worker_id = payload.get("worker_id")
        exit_code = int(payload.get("exit_code", 0))
        stdout = str(payload.get("stdout", ""))
        stderr = str(payload.get("stderr", ""))
        artifacts = payload.get("artifacts") or []
        artifact_dir = self.server.artifact_root / job_id
        artifact_dir.mkdir(parents=True, exist_ok=True)
        with db.connect(self.server.db_path) as conn:
            db.initialize(conn)
            job = conn.execute("select lease_owner from jobs where job_id=?", (job_id,)).fetchone()
            if worker_id and (job is None or job["lease_owner"] != str(worker_id)):
                json_response(self, 409, {"error": "worker no longer owns job"})
                return
            for artifact in artifacts:
                name = safe_artifact_name(str(artifact["name"]))
                content_b64 = artifact.get("content_base64")
                stored_path = artifact.get("path")
                bytes_count = artifact.get("bytes")
                digest = artifact.get("sha256")
                validated = bool(artifact.get("validated"))
                if content_b64 is not None:
                    content = base64.b64decode(content_b64)
                    digest = sha256_bytes(content)
                    bytes_count = len(content)
                    stored = artifact_dir / name
                    stored.write_bytes(content)
                    stored_path = str(stored)
                    validated = True
                db.add_artifact(
                    conn,
                    job_id=job_id,
                    name=name,
                    path=str(stored_path or ""),
                    sha256=digest,
                    bytes_count=bytes_count,
                    media_type=artifact.get("media_type"),
                    validated=validated,
                )
            if exit_code == 0:
                db.mark_succeeded(
                    conn,
                    job_id=job_id,
                    exit_code=exit_code,
                    stdout_tail=stdout,
                    stderr_tail=stderr,
                )
            else:
                db.mark_failed(
                    conn,
                    job_id=job_id,
                    error=f"remote exit code {exit_code}",
                    exit_code=exit_code,
                    stdout_tail=stdout,
                    stderr_tail=stderr,
                )
        json_response(self, 200, {"status": "ok"})

    def handle_heartbeat(self) -> None:
        payload = self.read_json()
        job_id = str(payload["job_id"])
        worker_id = str(payload["worker_id"])
        lease_seconds = int(payload.get("lease_seconds", 600))
        with db.connect(self.server.db_path) as conn:
            db.initialize(conn)
            db.heartbeat(
                conn,
                job_id=job_id,
                worker_id=worker_id,
                lease_seconds=lease_seconds,
            )
        json_response(self, 200, {"status": "ok"})

    def handle_fail(self) -> None:
        payload = self.read_json()
        job_id = str(payload["job_id"])
        worker_id = payload.get("worker_id")
        with db.connect(self.server.db_path) as conn:
            db.initialize(conn)
            job = conn.execute("select lease_owner from jobs where job_id=?", (job_id,)).fetchone()
            if worker_id and (job is None or job["lease_owner"] != str(worker_id)):
                json_response(self, 409, {"error": "worker no longer owns job"})
                return
            db.mark_failed(
                conn,
                job_id=job_id,
                error=str(payload.get("error", "remote worker failure")),
                exit_code=payload.get("exit_code"),
                stdout_tail=str(payload.get("stdout", "")),
                stderr_tail=str(payload.get("stderr", "")),
            )
        json_response(self, 200, {"status": "ok"})


class BatchHTTPServer(ThreadingHTTPServer):
    def __init__(
        self,
        server_address: tuple[str, int],
        *,
        db_path: str | Path,
        artifact_root: str | Path,
        token: str | None = None,
        quiet: bool = False,
    ) -> None:
        super().__init__(server_address, BatchRequestHandler)
        self.db_path = Path(db_path)
        self.artifact_root = Path(artifact_root)
        self.token = token
        self.quiet = quiet


def serve(
    *,
    db_path: str | Path,
    bind: str,
    port: int,
    artifact_root: str | Path,
    token: str | None = None,
    quiet: bool = False,
) -> None:
    artifact_root = Path(artifact_root)
    artifact_root.mkdir(parents=True, exist_ok=True)
    with db.connect(db_path) as conn:
        db.initialize(conn)
    server = BatchHTTPServer(
        (bind, port),
        db_path=db_path,
        artifact_root=artifact_root,
        token=token,
        quiet=quiet,
    )
    print(f"serving GenieHive-Batch queue on http://{bind}:{port}")
    server.serve_forever()
