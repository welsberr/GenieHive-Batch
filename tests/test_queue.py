from __future__ import annotations

import sqlite3

from geniehive_batch import db


def test_submit_and_claim_job(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    with db.connect(db_path) as conn:
        db.initialize(conn)
        db.submit_job(
            conn,
            job_id="job-1",
            job_type="example",
            required_role="example-runner",
            payload={"x": 1},
        )
        claimed = db.claim_job(
            conn,
            worker_id="worker-a",
            roles={"example-runner"},
            lease_seconds=60,
        )
        assert claimed is not None
        assert claimed["job_id"] == "job-1"
        assert claimed["status"] == "leased"
        assert claimed["attempt_count"] == 1


def test_claim_respects_roles(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    with db.connect(db_path) as conn:
        db.initialize(conn)
        db.submit_job(
            conn,
            job_id="job-1",
            job_type="example",
            required_role="example-runner",
            payload={"x": 1},
        )
        claimed = db.claim_job(
            conn,
            worker_id="worker-a",
            roles={"other-runner"},
            lease_seconds=60,
        )
        assert claimed is None


def test_duplicate_job_id_is_rejected(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    with db.connect(db_path) as conn:
        db.initialize(conn)
        db.submit_job(
            conn,
            job_id="job-1",
            job_type="example",
            required_role="example-runner",
            payload={"x": 1},
        )
        try:
            db.submit_job(
                conn,
                job_id="job-1",
                job_type="example",
                required_role="example-runner",
                payload={"x": 2},
            )
        except sqlite3.IntegrityError:
            pass
        else:
            raise AssertionError("duplicate job_id should fail")

