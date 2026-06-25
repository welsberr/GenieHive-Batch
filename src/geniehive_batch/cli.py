from __future__ import annotations

import argparse
import socket
from pathlib import Path

from geniehive_batch import db
from geniehive_batch.plugins.renunney import RenunneyTrack2Plugin
from geniehive_batch.worker import run_one


def add_common_db(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--db", required=True, help="SQLite queue database path")


def cmd_init(args: argparse.Namespace) -> int:
    with db.connect(args.db) as conn:
        db.initialize(conn)
    print(f"initialized {args.db}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    with db.connect(args.db) as conn:
        db.initialize(conn)
        rows = conn.execute(
            """
            select job_type, status, count(*) as count
            from jobs
            group by job_type, status
            order by job_type, status
            """
        ).fetchall()
    if not rows:
        print("no jobs")
        return 0
    for row in rows:
        print(f"{row['job_type']}\t{row['status']}\t{row['count']}")
    return 0


def cmd_register_environment(args: argparse.Namespace) -> int:
    runner_config = {}
    for item in args.runner_config or []:
        key, sep, value = item.partition("=")
        if not sep:
            raise SystemExit(f"runner config must be KEY=VALUE: {item}")
        runner_config[key] = value
    with db.connect(args.db) as conn:
        db.initialize(conn)
        db.register_environment(
            conn,
            environment_id=args.environment_id,
            environment_type=args.type,
            required_role=args.required_role,
            image=args.image,
            digest=args.digest,
            architecture=args.architecture,
            runner_config=runner_config,
        )
    print(f"registered {args.environment_id}")
    return 0


def cmd_environments(args: argparse.Namespace) -> int:
    with db.connect(args.db) as conn:
        db.initialize(conn)
        rows = conn.execute(
            """
            select environment_id, environment_type, required_role, image, digest, architecture
            from environments
            order by environment_id
            """
        ).fetchall()
    if not rows:
        print("no environments")
        return 0
    for row in rows:
        image = row["image"] or "-"
        digest = row["digest"] or "-"
        arch = row["architecture"] or "-"
        print(
            f"{row['environment_id']}\t{row['environment_type']}\t"
            f"{row['required_role']}\t{image}\t{digest}\t{arch}"
        )
    return 0


def cmd_submit_renunney(args: argparse.Namespace) -> int:
    payload = {
        "track2_binary": args.track2_binary,
        "output": args.output,
        "estimator": args.estimator,
        "mutation_pool": args.mutation_pool,
        "K": args.K,
        "N0": args.N0,
        "R": args.R,
        "n": args.n,
        "u": args.u,
        "epochs": args.epochs,
        "target_extinction_probability": args.target_extinction_probability,
        "runs_per_t": args.replicate_count,
        "seed_offset": args.seed_start,
        "t_values": args.t_value,
        "track1_reference_t": args.track1_reference_t,
        "reference_label": args.reference_label,
        "rule_label": args.rule_label,
        "execute": args.execute,
        "cell_id": args.cell_id,
        "replicate_start": args.replicate_start,
    }
    plugin = RenunneyTrack2Plugin()
    plugin.validate_payload(payload)
    with db.connect(args.db) as conn:
        db.initialize(conn)
        db.submit_job(
            conn,
            job_id=args.job_id,
            job_type=plugin.job_type,
            required_role=plugin.required_role,
            payload=payload,
            environment_id=args.environment_id,
            priority=args.priority,
            max_attempts=args.max_attempts,
        )
    print(f"submitted {args.job_id}")
    return 0


def cmd_worker(args: argparse.Namespace) -> int:
    worker_id = args.worker_id or f"{socket.gethostname()}:{Path(args.db).stem}"
    roles = set(args.role)
    while True:
        status = run_one(
            db_path=args.db,
            worker_id=worker_id,
            roles=roles,
            work_root=args.work_root,
            lease_seconds=args.lease_seconds,
            reset_stale_seconds=args.reset_stale_seconds,
        )
        print(status)
        if args.once or status == "idle":
            return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="geniehive-batch")
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init")
    add_common_db(init)
    init.set_defaults(func=cmd_init)

    status = sub.add_parser("status")
    add_common_db(status)
    status.set_defaults(func=cmd_status)

    env = sub.add_parser("register-environment")
    add_common_db(env)
    env.add_argument("--environment-id", required=True)
    env.add_argument("--type", choices=["host", "oci"], required=True)
    env.add_argument("--required-role", required=True)
    env.add_argument("--image")
    env.add_argument("--digest")
    env.add_argument("--architecture")
    env.add_argument("--runner-config", action="append", help="Runner KEY=VALUE setting")
    env.set_defaults(func=cmd_register_environment)

    envs = sub.add_parser("environments")
    add_common_db(envs)
    envs.set_defaults(func=cmd_environments)

    submit = sub.add_parser("submit-renunney-track2")
    add_common_db(submit)
    submit.add_argument("--job-id", required=True)
    submit.add_argument("--track2-binary", required=True)
    submit.add_argument("--output", required=True)
    submit.add_argument("--cell-id", required=True)
    submit.add_argument("--t-value", type=float, required=True)
    submit.add_argument("--replicate-start", type=int, required=True)
    submit.add_argument("--replicate-count", type=int, required=True)
    submit.add_argument("--seed-start", type=int, required=True)
    submit.add_argument("--estimator", default="nunney")
    submit.add_argument("--mutation-pool", default="target-alleles-only")
    submit.add_argument("--K", type=int, default=5000)
    submit.add_argument("--N0", type=int, default=5000)
    submit.add_argument("--R", type=float, default=10.0)
    submit.add_argument("--n", type=int, default=7)
    submit.add_argument("--u", type=float, default=5e-6)
    submit.add_argument("--epochs", type=int, default=8)
    submit.add_argument("--target-extinction-probability", type=float, default=0.5)
    submit.add_argument("--track1-reference-t", type=float, default=500.0)
    submit.add_argument("--reference-label", default="Figure 1 paper config")
    submit.add_argument("--rule-label", default="Nunney heuristic")
    submit.add_argument("--priority", type=int, default=0)
    submit.add_argument("--max-attempts", type=int, default=3)
    submit.add_argument("--environment-id")
    submit.add_argument("--execute", action="store_true")
    submit.set_defaults(func=cmd_submit_renunney)

    worker = sub.add_parser("worker")
    add_common_db(worker)
    worker.add_argument("--role", action="append", required=True)
    worker.add_argument("--worker-id")
    worker.add_argument("--work-root", default="/tmp/geniehive-batch-work")
    worker.add_argument("--lease-seconds", type=int, default=600)
    worker.add_argument("--reset-stale-seconds", type=int)
    worker.add_argument("--once", action="store_true")
    worker.set_defaults(func=cmd_worker)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
