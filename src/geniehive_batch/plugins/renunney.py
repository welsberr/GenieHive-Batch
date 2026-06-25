from __future__ import annotations

import json
from pathlib import Path

from geniehive_batch.plugins.base import ExecutionResult


class RenunneyTrack2Plugin:
    job_type = "renunney.track2_sweep"
    required_role = "renunney-runner"

    required_fields = {
        "track2_binary",
        "output",
        "estimator",
        "mutation_pool",
        "K",
        "N0",
        "R",
        "n",
        "u",
        "epochs",
        "target_extinction_probability",
        "runs_per_t",
        "seed_offset",
        "t_values",
        "track1_reference_t",
        "reference_label",
        "rule_label",
        "execute",
    }

    def validate_payload(self, payload: dict) -> None:
        missing = sorted(self.required_fields.difference(payload))
        if missing:
            raise ValueError(f"missing payload fields: {', '.join(missing)}")
        if int(payload["runs_per_t"]) <= 0:
            raise ValueError("runs_per_t must be positive")
        if bool(payload["execute"]) and not Path(payload["track2_binary"]).exists():
            raise ValueError(f"track2_binary does not exist: {payload['track2_binary']}")

    def command(self, payload: dict) -> list[str]:
        return [
            str(payload["track2_binary"]),
            "--output",
            str(payload["output"]),
            "--estimator",
            str(payload["estimator"]),
            "--mutation-pool",
            str(payload["mutation_pool"]),
            "--K",
            str(payload["K"]),
            "--N0",
            str(payload["N0"]),
            "--R",
            str(payload["R"]),
            "--n",
            str(payload["n"]),
            "--u",
            str(payload["u"]),
            "--epochs",
            str(payload["epochs"]),
            "--target-extinction-probability",
            str(payload["target_extinction_probability"]),
            "--runs-per-t",
            str(payload["runs_per_t"]),
            "--seed-offset",
            str(payload["seed_offset"]),
            "--t-values",
            str(payload["t_values"]),
            "--track1-reference-t",
            str(payload["track1_reference_t"]),
            "--reference-label",
            str(payload["reference_label"]),
            "--rule-label",
            str(payload["rule_label"]),
        ]

    def output_paths(self, payload: dict) -> list[Path]:
        return [Path(payload["output"])]

    def run(self, payload: dict, *, work_dir: Path) -> ExecutionResult:
        self.validate_payload(payload)
        output = Path(payload["output"])
        output.parent.mkdir(parents=True, exist_ok=True)
        command = self.command(payload)

        if not bool(payload["execute"]):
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

        import subprocess

        completed = subprocess.run(
            command,
            cwd=work_dir,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        artifacts = [output] if output.exists() else []
        if completed.returncode == 0:
            if not output.exists():
                raise RuntimeError(f"expected output artifact missing: {output}")
            json.loads(output.read_text(encoding="utf-8"))
        return ExecutionResult(
            exit_code=completed.returncode,
            stdout=completed.stdout,
            stderr=completed.stderr,
            artifacts=artifacts,
        )
