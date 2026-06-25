# GenieHive Batch Architecture

## Purpose

GenieHive Batch is a narrow batch scheduler and execution layer. It is not a
replacement for GenieHive core and should not become an AI gateway.

The motivating workload is a `renunney` sweep: many independent executable
invocations, each producing a JSON artifact and a small amount of status
metadata. The same pattern also fits OCR, batch translation, model benchmarks,
dataset extraction, and other home-HPC workloads.

## Lifecycle

Jobs move through these states:

- `pending`
- `leased`
- `running`
- `succeeded`
- `failed`
- `canceled`

Workers claim jobs by lease. A lease has an expiry time. If a worker dies, a
future worker can reset stale leased/running jobs back to `pending` or fail
them after the retry limit.

## Core Tables

- `jobs`: durable job intent and lifecycle metadata.
- `environments`: host or OCI/container execution environment records.
- `artifacts`: output paths, checksums, and validation state.
- `events`: append-only status and diagnostic events.

The tables are deliberately generic. Workload-specific state belongs inside the
job payload and plugin metadata, not in scheduler core.

## Execution Environments

An environment record describes how a compatible node should execute a job.

- `host`: run directly on the node. This is closest to the current `renunney`
  SQLite runner and requires a compatible executable installed on each node.
- `oci`: run through a Docker/Podman-compatible OCI image. This is the
  preferred long-term default for reproducibility and node setup.

OCI environments should be pinned by digest when used for reproducible
scientific runs. Tags are acceptable for development, but the resolved digest
should be recorded with job metadata before production execution.

## Worker Model

A worker advertises:

- `worker_id`
- roles, such as `renunney-runner`
- resource limits
- trust zone

The worker asks for one compatible job, runs it in a per-job working directory,
records artifacts, and updates job status.

## GenieHive Integration

Initial integration should be loose:

1. GenieHive nodes advertise roles and health.
2. GenieHive Batch uses those roles to decide whether a node can run a job.
3. Batch workers may register as a GenieHive node capability, but the batch
   queue remains in GenieHive Batch.

Later integration can add a GenieHive control-plane API for discovering nodes,
resource telemetry, and trust policy.

## Safety

The first safe default is allowlisted job types only. Arbitrary shell commands
should not be accepted by the control plane.

Execution hardening should be added in layers:

- unprivileged local user
- per-job working directory
- environment allowlist
- resource limits
- container or bubblewrap sandbox
- signed executable or container image checks
- pinned OCI image digests
