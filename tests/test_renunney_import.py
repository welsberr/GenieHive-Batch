from __future__ import annotations

import json
import sqlite3

from geniehive_batch import db
from geniehive_batch.renunney_import import (
    DEFAULT_SOURCE_CLAIM_STATUS,
    import_pending_track2,
    merge_track2_results,
    release_failed_track2_claims,
)


def make_source_db(path):
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        create table cells (
            cell_id text primary key,
            config_json text not null
        );

        create table run_batches (
            batch_id text primary key,
            criterion text not null,
            cell_id text not null,
            mutation_pool text not null,
            t_value real,
            replicate_start integer not null,
            replicate_count integer not null,
            seed_start integer not null,
            seed_stride integer,
            status text not null default 'pending',
            attempt_count integer not null default 0,
            claimed_by text,
            claimed_at text,
            heartbeat_at text,
            started_at text,
            finished_at text,
            wall_seconds real,
            exit_code integer,
            command_json text,
            output_json text,
            stdout_tail text,
            stderr_tail text,
            error text
        );

        create table track2_batches (
            batch_id text primary key,
            cell_id text not null,
            mutation_pool text not null,
            t_value real not null,
            seed_start integer not null,
            run_count integer not null,
            extinct_count integer not null,
            total_count integer not null,
            extinction_probability real not null,
            completed_at text not null
        );
        """
    )
    config = {
        "K": 5000,
        "N0": 5000,
        "R": 10.0,
        "n": 7,
        "u": 5e-6,
        "epochs": 8,
        "reference_t": 500.0,
    }
    conn.execute(
        "insert into cells (cell_id, config_json) values (?, ?)",
        ("M0.05-n7", json.dumps(config)),
    )
    for offset, t_value in enumerate([700.0, 750.0]):
        conn.execute(
            """
            insert into run_batches (
                batch_id, criterion, cell_id, mutation_pool, t_value,
                replicate_start, replicate_count, seed_start
            ) values (?, 'track2', 'M0.05-n7', 'target-alleles-only', ?, ?, 50, ?)
            """,
            (
                f"track2:target-alleles-only:M0.05-n7:t{int(t_value)}:{offset:04d}",
                t_value,
                offset * 50,
                650041700 + offset * 50,
            ),
        )
    conn.commit()
    conn.close()


def source_rows(path):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """
        select batch_id, status, attempt_count, claimed_by, claimed_at, heartbeat_at
        from run_batches
        order by batch_id
        """
    ).fetchall()
    conn.close()
    return rows


def test_import_can_claim_source_rows(tmp_path):
    source_db = tmp_path / "source.sqlite3"
    batch_db = tmp_path / "batch.sqlite3"
    make_source_db(source_db)

    imported = import_pending_track2(
        source_db=source_db,
        target_db=batch_db,
        track2_binary="/bin/true",
        limit=1,
        execute=True,
        job_prefix="claim-test",
        claim_source=True,
    )

    assert imported == 1
    rows = source_rows(source_db)
    assert rows[0]["status"] == DEFAULT_SOURCE_CLAIM_STATUS
    assert rows[0]["attempt_count"] == 1
    assert rows[0]["claimed_by"].startswith("geniehive-batch:claim-test:")
    assert rows[0]["claimed_at"]
    assert rows[0]["heartbeat_at"]
    assert rows[1]["status"] == "pending"

    with db.connect(batch_db) as conn:
        job = conn.execute("select * from jobs").fetchone()
    assert job["job_id"].startswith("claim-test:")
    assert job["status"] == "pending"


def test_merge_claimed_result_marks_source_succeeded(tmp_path):
    source_db = tmp_path / "source.sqlite3"
    batch_db = tmp_path / "batch.sqlite3"
    make_source_db(source_db)
    assert (
        import_pending_track2(
                source_db=source_db,
                target_db=batch_db,
                track2_binary="/bin/true",
            limit=1,
            execute=True,
            job_prefix="merge-test",
            claim_source=True,
        )
        == 1
    )

    result_path = tmp_path / "result.json"
    result_path.write_text(
        json.dumps(
            {
                "summary": {
                    "sweep_points": [
                        {
                            "t_value": 700.0,
                            "extinct_count": 12,
                            "total_count": 50,
                            "extinction_probability": 0.24,
                        }
                    ]
                }
            }
        ),
        encoding="utf-8",
    )
    with db.connect(batch_db) as conn:
        job = conn.execute("select * from jobs").fetchone()
        db.add_artifact(
            conn,
            job_id=job["job_id"],
            name="result.json",
            path=str(result_path),
            validated=True,
        )
        db.mark_succeeded(conn, job_id=job["job_id"])

    assert merge_track2_results(batch_db=batch_db, target_db=source_db, apply=True) == {
        "candidates": 1,
        "applied": 1,
        "skipped": 0,
    }

    rows = source_rows(source_db)
    assert rows[0]["status"] == "succeeded"
    conn = sqlite3.connect(source_db)
    track2 = conn.execute("select * from track2_batches").fetchone()
    conn.close()
    assert track2 is not None


def test_release_failed_claim_returns_source_to_pending(tmp_path):
    source_db = tmp_path / "source.sqlite3"
    batch_db = tmp_path / "batch.sqlite3"
    make_source_db(source_db)
    assert (
        import_pending_track2(
                source_db=source_db,
                target_db=batch_db,
                track2_binary="/bin/true",
            limit=1,
            execute=True,
            job_prefix="release-test",
            claim_source=True,
        )
        == 1
    )
    with db.connect(batch_db) as conn:
        job = conn.execute("select * from jobs").fetchone()
        db.mark_failed(conn, job_id=job["job_id"], error="intentional test failure", exit_code=1)

    assert release_failed_track2_claims(batch_db=batch_db, target_db=source_db) == {
        "candidates": 1,
        "released": 0,
        "skipped": 0,
    }
    assert release_failed_track2_claims(batch_db=batch_db, target_db=source_db, apply=True) == {
        "candidates": 1,
        "released": 1,
        "skipped": 0,
    }

    rows = source_rows(source_db)
    assert rows[0]["status"] == "pending"
    assert rows[0]["claimed_by"] is None
    assert rows[0]["claimed_at"] is None
    assert rows[0]["heartbeat_at"] is None
