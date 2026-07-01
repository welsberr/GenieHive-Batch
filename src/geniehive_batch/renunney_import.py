from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from geniehive_batch import db
from geniehive_batch.plugins.renunney import RenunneyTrack2Plugin


DEFAULT_SOURCE_CLAIM_STATUS = "geniehive_batch"
DEFAULT_SOURCE_CLAIM_OWNER = "geniehive-batch"


def source_utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def source_connect(path: str | Path, *, read_only: bool = True) -> sqlite3.Connection:
    if read_only:
        uri = f"file:{Path(path)}?mode=ro"
        conn = sqlite3.connect(uri, uri=True)
    else:
        conn = sqlite3.connect(str(path), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma busy_timeout = 30000")
    return conn


def attach_source(conn: sqlite3.Connection, source_db: str | Path) -> None:
    conn.execute("attach database ? as source", (str(source_db),))


def select_pending_track2_sql(source_prefix: str = "") -> str:
    prefix = f"{source_prefix}." if source_prefix else ""
    return f"""
        select rb.*, c.config_json
        from {prefix}run_batches rb
        join {prefix}cells c on c.cell_id = rb.cell_id
        where rb.status = 'pending'
          and rb.criterion = 'track2'
        order by rb.cell_id, rb.t_value, rb.replicate_start
        limit ?
        """


def payload_from_source_row(
    row: sqlite3.Row,
    *,
    source_db: str | Path,
    track2_binary: str,
    execute: bool,
) -> dict:
    config = json.loads(row["config_json"])
    return {
        "track2_binary": track2_binary,
        "output": "result.json",
        "estimator": "nunney",
        "mutation_pool": row["mutation_pool"],
        "K": config["K"],
        "N0": config["N0"],
        "R": config["R"],
        "n": config["n"],
        "u": config["u"],
        "epochs": config["epochs"],
        "target_extinction_probability": 0.5,
        "runs_per_t": row["replicate_count"],
        "seed_offset": row["seed_start"],
        "t_values": row["t_value"],
        "track1_reference_t": config.get("reference_t", 500.0),
        "reference_label": "Figure 1 paper config",
        "rule_label": "Nunney heuristic",
        "execute": execute,
        "cell_id": row["cell_id"],
        "replicate_start": row["replicate_start"],
        "source_batch_id": row["batch_id"],
        "source_db": str(source_db),
    }


def import_pending_track2(
    *,
    source_db: str | Path,
    target_db: str | Path,
    track2_binary: str,
    limit: int,
    execute: bool,
    job_prefix: str = "renunney-track2",
    claim_source: bool = False,
    source_claim_status: str = DEFAULT_SOURCE_CLAIM_STATUS,
    source_claim_owner: str = DEFAULT_SOURCE_CLAIM_OWNER,
) -> int:
    plugin = RenunneyTrack2Plugin()
    if claim_source:
        return import_and_claim_pending_track2(
            source_db=source_db,
            target_db=target_db,
            track2_binary=track2_binary,
            limit=limit,
            execute=execute,
            job_prefix=job_prefix,
            source_claim_status=source_claim_status,
            source_claim_owner=source_claim_owner,
            plugin=plugin,
        )
    with source_connect(source_db) as source, db.connect(target_db) as target:
        db.initialize(target)
        rows = source.execute(select_pending_track2_sql(), (limit,)).fetchall()
        imported = 0
        for row in rows:
            payload = payload_from_source_row(
                row,
                source_db=source_db,
                track2_binary=track2_binary,
                execute=execute,
            )
            plugin.validate_payload(payload)
            job_id = f"{job_prefix}:{row['batch_id']}"
            try:
                db.submit_job(
                    target,
                    job_id=job_id,
                    job_type=plugin.job_type,
                    required_role=plugin.required_role,
                    payload=payload,
                    priority=0,
                    max_attempts=3,
                )
                imported += 1
            except sqlite3.IntegrityError:
                continue
    return imported


def import_and_claim_pending_track2(
    *,
    source_db: str | Path,
    target_db: str | Path,
    track2_binary: str,
    limit: int,
    execute: bool,
    job_prefix: str,
    source_claim_status: str,
    source_claim_owner: str,
    plugin: RenunneyTrack2Plugin,
) -> int:
    with db.connect(target_db) as target:
        db.initialize(target)
        target.commit()
        attach_source(target, source_db)
        target.execute("begin immediate")
        rows = target.execute(select_pending_track2_sql("source"), (limit,)).fetchall()
        imported = 0
        for row in rows:
            payload = payload_from_source_row(
                row,
                source_db=source_db,
                track2_binary=track2_binary,
                execute=execute,
            )
            plugin.validate_payload(payload)
            job_id = f"{job_prefix}:{row['batch_id']}"
            try:
                db.submit_job(
                    target,
                    job_id=job_id,
                    job_type=plugin.job_type,
                    required_role=plugin.required_role,
                    payload=payload,
                    priority=0,
                    max_attempts=3,
                )
            except sqlite3.IntegrityError:
                continue
            now = source_utc_now()
            claim_name = f"{source_claim_owner}:{job_id}"
            updated = target.execute(
                """
                update source.run_batches
                set status=?,
                    attempt_count=attempt_count + 1,
                    claimed_by=?,
                    claimed_at=?,
                    heartbeat_at=?,
                    error=null
                where batch_id=?
                  and status='pending'
                """,
                (source_claim_status, claim_name, now, now, row["batch_id"]),
            )
            if updated.rowcount != 1:
                raise RuntimeError(f"could not claim source batch {row['batch_id']}")
            imported += 1
    return imported


def merge_track2_results(
    *,
    batch_db: str | Path,
    target_db: str | Path,
    apply: bool = False,
) -> dict[str, int]:
    with db.connect(batch_db) as batch:
        rows = batch.execute(
            """
            select j.job_id, j.payload_json, j.stdout_tail, j.stderr_tail, a.path
            from jobs j
            join artifacts a on a.job_id = j.job_id
            where j.status = 'succeeded'
              and j.job_type = 'renunney.track2_sweep'
              and a.name = 'result.json'
              and a.validated = 1
            order by j.job_id
            """
        ).fetchall()
    candidates = 0
    applied = 0
    skipped = 0
    with sqlite3.connect(target_db) as target:
        target.row_factory = sqlite3.Row
        target.execute("pragma busy_timeout = 30000")
        for row in rows:
            payload = db.decode_payload(row["payload_json"])
            source_batch_id = payload.get("source_batch_id")
            if not source_batch_id:
                skipped += 1
                continue
            result_path = Path(row["path"])
            if not result_path.exists():
                skipped += 1
                continue
            result = json.loads(result_path.read_text(encoding="utf-8"))
            points = result.get("summary", {}).get("sweep_points") or []
            if len(points) != 1:
                skipped += 1
                continue
            point = points[0]
            candidates += 1
            if not apply:
                continue
            completed_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
            output_json = json.dumps(result, sort_keys=True)
            target.execute(
                """
                insert into track2_batches (
                    batch_id, cell_id, mutation_pool, t_value, seed_start,
                    run_count, extinct_count, total_count, extinction_probability,
                    completed_at
                )
                values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                on conflict(batch_id) do update set
                    cell_id=excluded.cell_id,
                    mutation_pool=excluded.mutation_pool,
                    t_value=excluded.t_value,
                    seed_start=excluded.seed_start,
                    run_count=excluded.run_count,
                    extinct_count=excluded.extinct_count,
                    total_count=excluded.total_count,
                    extinction_probability=excluded.extinction_probability,
                    completed_at=excluded.completed_at
                """,
                (
                    source_batch_id,
                    payload["cell_id"],
                    payload["mutation_pool"],
                    point["t_value"],
                    payload["seed_offset"],
                    payload["runs_per_t"],
                    point["extinct_count"],
                    point["total_count"],
                    point["extinction_probability"],
                    completed_at,
                ),
            )
            target.execute(
                """
                update run_batches
                set status='succeeded',
                    finished_at=?,
                    exit_code=0,
                    output_json=?,
                    stdout_tail=?,
                    stderr_tail=?,
                    error=null
                where batch_id=?
                """,
                (
                    completed_at,
                    output_json,
                    row["stdout_tail"],
                    row["stderr_tail"],
                    source_batch_id,
                ),
            )
            applied += 1
        if apply:
            target.commit()
    return {"candidates": candidates, "applied": applied, "skipped": skipped}


def release_failed_track2_claims(
    *,
    batch_db: str | Path,
    target_db: str | Path,
    apply: bool = False,
    source_claim_status: str = DEFAULT_SOURCE_CLAIM_STATUS,
    source_claim_owner: str = DEFAULT_SOURCE_CLAIM_OWNER,
) -> dict[str, int]:
    with db.connect(batch_db) as batch:
        rows = batch.execute(
            """
            select job_id, payload_json, exit_code, error, stdout_tail, stderr_tail
            from jobs
            where status = 'failed'
              and job_type = 'renunney.track2_sweep'
            order by job_id
            """
        ).fetchall()
    candidates = 0
    released = 0
    skipped = 0
    with sqlite3.connect(target_db) as target:
        target.row_factory = sqlite3.Row
        target.execute("pragma busy_timeout = 30000")
        for row in rows:
            payload = db.decode_payload(row["payload_json"])
            source_batch_id = payload.get("source_batch_id")
            if not source_batch_id:
                skipped += 1
                continue
            claim_name = f"{source_claim_owner}:{row['job_id']}"
            source_row = target.execute(
                """
                select status, claimed_by
                from run_batches
                where batch_id=?
                """,
                (source_batch_id,),
            ).fetchone()
            if source_row is None:
                skipped += 1
                continue
            if (
                source_row["status"] != source_claim_status
                or source_row["claimed_by"] != claim_name
            ):
                skipped += 1
                continue
            candidates += 1
            if not apply:
                continue
            message = row["error"] or f"GenieHive-Batch job failed: {row['job_id']}"
            target.execute(
                """
                update run_batches
                set status='pending',
                    claimed_by=null,
                    claimed_at=null,
                    heartbeat_at=null,
                    started_at=null,
                    finished_at=null,
                    exit_code=?,
                    stdout_tail=?,
                    stderr_tail=?,
                    error=?
                where batch_id=?
                """,
                (
                    row["exit_code"],
                    row["stdout_tail"],
                    row["stderr_tail"],
                    message,
                    source_batch_id,
                ),
            )
            released += 1
        if apply:
            target.commit()
    return {"candidates": candidates, "released": released, "skipped": skipped}
