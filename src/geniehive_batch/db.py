from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value)


@contextmanager
def connect(db_path: str | Path) -> Iterator[sqlite3.Connection]:
    path = Path(db_path)
    if path.parent != Path("."):
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma foreign_keys = on")
    conn.execute("pragma busy_timeout = 30000")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def initialize(conn: sqlite3.Connection) -> None:
    conn.execute("pragma journal_mode = wal")
    conn.execute("pragma synchronous = normal")
    conn.executescript(
        """
        create table if not exists jobs (
            job_id text primary key,
            job_type text not null,
            required_role text not null,
            environment_id text,
            status text not null default 'pending',
            priority integer not null default 0,
            payload_json text not null,
            attempt_count integer not null default 0,
            max_attempts integer not null default 3,
            lease_owner text,
            lease_expires_at text,
            heartbeat_at text,
            created_at text not null,
            updated_at text not null,
            started_at text,
            finished_at text,
            exit_code integer,
            stdout_tail text,
            stderr_tail text,
            error text
        );

        create index if not exists idx_jobs_claim
            on jobs(status, required_role, priority, created_at);

        create table if not exists environments (
            environment_id text primary key,
            environment_type text not null,
            image text,
            digest text,
            required_role text not null,
            architecture text,
            runner_config_json text not null default '{}',
            created_at text not null,
            updated_at text not null
        );

        create table if not exists artifacts (
            artifact_id integer primary key autoincrement,
            job_id text not null references jobs(job_id) on delete cascade,
            name text not null,
            path text not null,
            sha256 text,
            bytes integer,
            media_type text,
            validated integer not null default 0,
            created_at text not null
        );

        create table if not exists events (
            event_id integer primary key autoincrement,
            job_id text references jobs(job_id) on delete cascade,
            event_type text not null,
            message text not null,
            metadata_json text not null default '{}',
            created_at text not null
        );
        """
    )
    columns = {
        row["name"]
        for row in conn.execute("pragma table_info(jobs)").fetchall()
    }
    if "environment_id" not in columns:
        conn.execute("alter table jobs add column environment_id text")


def encode_payload(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def decode_payload(payload_json: str) -> dict[str, Any]:
    return json.loads(payload_json)


def add_event(
    conn: sqlite3.Connection,
    event_type: str,
    message: str,
    *,
    job_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        """
        insert into events (job_id, event_type, message, metadata_json, created_at)
        values (?, ?, ?, ?, ?)
        """,
        (job_id, event_type, message, encode_payload(metadata or {}), utc_now()),
    )


def submit_job(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    job_type: str,
    required_role: str,
    payload: dict[str, Any],
    environment_id: str | None = None,
    priority: int = 0,
    max_attempts: int = 3,
) -> None:
    now = utc_now()
    conn.execute(
        """
        insert into jobs (
            job_id, job_type, required_role, environment_id, status, priority, payload_json,
            max_attempts, created_at, updated_at
        )
        values (?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?)
        """,
        (
            job_id,
            job_type,
            required_role,
            environment_id,
            priority,
            encode_payload(payload),
            max_attempts,
            now,
            now,
        ),
    )
    add_event(conn, "submitted", f"submitted {job_type}", job_id=job_id)


def register_environment(
    conn: sqlite3.Connection,
    *,
    environment_id: str,
    environment_type: str,
    required_role: str,
    image: str | None = None,
    digest: str | None = None,
    architecture: str | None = None,
    runner_config: dict[str, Any] | None = None,
) -> None:
    if environment_type not in {"host", "oci"}:
        raise ValueError("environment_type must be 'host' or 'oci'")
    if environment_type == "oci" and not image:
        raise ValueError("oci environments require an image")
    now = utc_now()
    conn.execute(
        """
        insert into environments (
            environment_id, environment_type, image, digest, required_role,
            architecture, runner_config_json, created_at, updated_at
        )
        values (?, ?, ?, ?, ?, ?, ?, ?, ?)
        on conflict(environment_id) do update set
            environment_type=excluded.environment_type,
            image=excluded.image,
            digest=excluded.digest,
            required_role=excluded.required_role,
            architecture=excluded.architecture,
            runner_config_json=excluded.runner_config_json,
            updated_at=excluded.updated_at
        """,
        (
            environment_id,
            environment_type,
            image,
            digest,
            required_role,
            architecture,
            encode_payload(runner_config or {}),
            now,
            now,
        ),
    )
    add_event(
        conn,
        "environment_registered",
        f"registered {environment_type} environment {environment_id}",
        metadata={"environment_id": environment_id, "environment_type": environment_type},
    )


def get_environment(conn: sqlite3.Connection, environment_id: str | None) -> sqlite3.Row | None:
    if not environment_id:
        return None
    return conn.execute(
        "select * from environments where environment_id=?",
        (environment_id,),
    ).fetchone()


def reset_stale_jobs(conn: sqlite3.Connection, *, older_than_seconds: int) -> int:
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=older_than_seconds)
    stale = conn.execute(
        """
        select job_id, attempt_count, max_attempts
        from jobs
        where status in ('leased', 'running')
          and lease_expires_at is not null
          and lease_expires_at < ?
        """,
        (cutoff.replace(microsecond=0).isoformat(),),
    ).fetchall()
    reset_count = 0
    now = utc_now()
    for row in stale:
        if row["attempt_count"] >= row["max_attempts"]:
            conn.execute(
                """
                update jobs
                set status='failed', lease_owner=null, lease_expires_at=null,
                    updated_at=?, finished_at=?, error=?
                where job_id=?
                """,
                (now, now, "stale lease exceeded max attempts", row["job_id"]),
            )
            add_event(conn, "failed", "stale lease exceeded max attempts", job_id=row["job_id"])
        else:
            conn.execute(
                """
                update jobs
                set status='pending', lease_owner=null, lease_expires_at=null,
                    heartbeat_at=null, updated_at=?
                where job_id=?
                """,
                (now, row["job_id"]),
            )
            add_event(conn, "reset", "stale lease reset to pending", job_id=row["job_id"])
            reset_count += 1
    return reset_count


def claim_job(
    conn: sqlite3.Connection,
    *,
    worker_id: str,
    roles: set[str],
    lease_seconds: int = 600,
) -> sqlite3.Row | None:
    if not roles:
        return None
    placeholders = ",".join("?" for _ in roles)
    row = conn.execute(
        f"""
        select *
        from jobs
        where status='pending'
          and required_role in ({placeholders})
        order by priority desc, created_at asc
        limit 1
        """,
        tuple(sorted(roles)),
    ).fetchone()
    if row is None:
        return None

    now_dt = datetime.now(timezone.utc).replace(microsecond=0)
    lease_expires = (now_dt + timedelta(seconds=lease_seconds)).isoformat()
    updated = conn.execute(
        """
        update jobs
        set status='leased', lease_owner=?, lease_expires_at=?,
            heartbeat_at=?, updated_at=?, attempt_count=attempt_count + 1
        where job_id=? and status='pending'
        """,
        (worker_id, lease_expires, now_dt.isoformat(), now_dt.isoformat(), row["job_id"]),
    )
    if updated.rowcount != 1:
        return None
    add_event(conn, "claimed", f"claimed by {worker_id}", job_id=row["job_id"])
    return conn.execute("select * from jobs where job_id=?", (row["job_id"],)).fetchone()


def mark_running(conn: sqlite3.Connection, *, job_id: str, worker_id: str) -> None:
    now = utc_now()
    conn.execute(
        """
        update jobs
        set status='running', started_at=coalesce(started_at, ?),
            heartbeat_at=?, updated_at=?
        where job_id=? and lease_owner=?
        """,
        (now, now, now, job_id, worker_id),
    )
    add_event(conn, "running", f"running on {worker_id}", job_id=job_id)


def heartbeat(conn: sqlite3.Connection, *, job_id: str, worker_id: str, lease_seconds: int) -> None:
    now_dt = datetime.now(timezone.utc).replace(microsecond=0)
    lease_expires = (now_dt + timedelta(seconds=lease_seconds)).isoformat()
    conn.execute(
        """
        update jobs
        set heartbeat_at=?, lease_expires_at=?, updated_at=?
        where job_id=? and lease_owner=? and status in ('leased', 'running')
        """,
        (now_dt.isoformat(), lease_expires, now_dt.isoformat(), job_id, worker_id),
    )


def mark_succeeded(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    exit_code: int = 0,
    stdout_tail: str = "",
    stderr_tail: str = "",
) -> None:
    now = utc_now()
    conn.execute(
        """
        update jobs
        set status='succeeded', finished_at=?, updated_at=?, exit_code=?,
            stdout_tail=?, stderr_tail=?, error=null
        where job_id=?
        """,
        (now, now, exit_code, stdout_tail[-4000:], stderr_tail[-4000:], job_id),
    )
    add_event(conn, "succeeded", "job succeeded", job_id=job_id)


def mark_failed(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    error: str,
    exit_code: int | None = None,
    stdout_tail: str = "",
    stderr_tail: str = "",
) -> None:
    now = utc_now()
    conn.execute(
        """
        update jobs
        set status='failed', finished_at=?, updated_at=?, exit_code=?,
            stdout_tail=?, stderr_tail=?, error=?
        where job_id=?
        """,
        (now, now, exit_code, stdout_tail[-4000:], stderr_tail[-4000:], error, job_id),
    )
    add_event(conn, "failed", error, job_id=job_id)


def add_artifact(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    name: str,
    path: str,
    sha256: str | None = None,
    bytes_count: int | None = None,
    media_type: str | None = None,
    validated: bool = False,
) -> None:
    conn.execute(
        """
        insert into artifacts (
            job_id, name, path, sha256, bytes, media_type, validated, created_at
        )
        values (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (job_id, name, path, sha256, bytes_count, media_type, int(validated), utc_now()),
    )
