from __future__ import annotations

from geniehive_batch import db
from geniehive_batch.cli import main
from geniehive_batch.worker import run_one


def submit_demo(db_path):
    return main(
        [
            "submit-renunney-track2",
            "--db",
            str(db_path),
            "--job-id",
            "demo-track2",
            "--track2-binary",
            "/tmp/missing-track2-binary",
            "--output",
            "/tmp/demo-track2.json",
            "--cell-id",
            "M0.05-n7",
            "--t-value",
            "4050",
            "--replicate-start",
            "150",
            "--replicate-count",
            "50",
            "--seed-start",
            "650036150",
        ]
    )


def test_renunney_dry_run_worker_records_artifact(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    assert main(["init", "--db", str(db_path)]) == 0
    assert submit_demo(db_path) == 0

    status = run_one(
        db_path=db_path,
        worker_id="worker-a",
        roles={"renunney-runner"},
        work_root=tmp_path / "work",
        lease_seconds=60,
    )
    assert status == "succeeded"

    with db.connect(db_path) as conn:
        job = conn.execute("select * from jobs where job_id='demo-track2'").fetchone()
        artifact = conn.execute(
            "select * from artifacts where job_id='demo-track2'"
        ).fetchone()
    assert job["status"] == "succeeded"
    assert job["exit_code"] == 0
    assert artifact["name"] == "dry-run-command.json"
    assert artifact["validated"] == 1


def test_worker_without_role_stays_idle(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    assert main(["init", "--db", str(db_path)]) == 0
    assert submit_demo(db_path) == 0

    status = run_one(
        db_path=db_path,
        worker_id="worker-a",
        roles={"not-renunney"},
        work_root=tmp_path / "work",
        lease_seconds=60,
    )
    assert status == "idle"

