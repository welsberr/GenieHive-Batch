from __future__ import annotations

import json
import sys
from pathlib import Path

from geniehive_batch import db
from geniehive_batch.cli import main
from geniehive_batch.environments import run_host
from geniehive_batch.worker import run_one


class SleepPlugin:
    def validate_payload(self, payload):
        return None

    def command(self, payload):
        return [
            sys.executable,
            "-c",
            "import time; time.sleep(0.25)",
        ]

    def output_paths(self, payload):
        return []


def test_register_host_environment(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    with db.connect(db_path) as conn:
        db.initialize(conn)
        db.register_environment(
            conn,
            environment_id="host-renunney",
            environment_type="host",
            required_role="renunney-runner",
        )
        row = db.get_environment(conn, "host-renunney")
    assert row is not None
    assert row["environment_type"] == "host"
    assert row["required_role"] == "renunney-runner"


def test_oci_environment_dry_run_records_container_command(tmp_path):
    db_path = tmp_path / "queue.sqlite3"
    assert main(["init", "--db", str(db_path)]) == 0
    assert (
        main(
            [
                "register-environment",
                "--db",
                str(db_path),
                "--environment-id",
                "renunney-oci",
                "--type",
                "oci",
                "--required-role",
                "renunney-runner",
                "--image",
                "registry.example/geniehive/renunney-runner",
                "--digest",
                "sha256:abc123",
                "--runner-config",
                "runtime=docker",
                "--runner-config",
                "entrypoint=/usr/local/bin/track2_sweep_result",
            ]
        )
        == 0
    )
    assert (
        main(
            [
                "submit-renunney-track2",
                "--db",
                str(db_path),
                "--job-id",
                "oci-track2",
                "--environment-id",
                "renunney-oci",
                "--track2-binary",
                "/host/path/track2_sweep_result",
                "--output",
                "/tmp/oci-track2.json",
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
        == 0
    )
    status = run_one(
        db_path=db_path,
        worker_id="worker-a",
        roles={"renunney-runner"},
        work_root=tmp_path / "work",
    )
    assert status == "succeeded"

    command_json = tmp_path / "work" / "oci-track2" / "dry-run-command.json"
    data = json.loads(command_json.read_text(encoding="utf-8"))
    command = data["command"]
    assert command[:2] == ["docker", "run"]
    assert "registry.example/geniehive/renunney-runner@sha256:abc123" in command
    assert "/usr/local/bin/track2_sweep_result" in command


def test_host_execution_calls_heartbeat_while_process_runs(tmp_path):
    calls = 0

    def heartbeat():
        nonlocal calls
        calls += 1

    result = run_host(
        SleepPlugin(),
        {"execute": True},
        work_dir=Path(tmp_path),
        heartbeat=heartbeat,
        heartbeat_seconds=0.05,
    )

    assert result.exit_code == 0
    assert calls >= 1
