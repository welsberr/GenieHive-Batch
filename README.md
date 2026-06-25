# GenieHive Batch

GenieHive Batch is a prototype batch-execution layer for long-running,
restartable processing jobs across heterogeneous hosts.

It is intentionally separate from GenieHive core. GenieHive remains the AI
control plane for node identity, roles, service health, and request routing.
GenieHive Batch owns batch-specific concerns:

- durable job queues
- leasing and stale-job recovery
- worker heartbeats
- retries and failure metadata
- artifact records
- workload plugins
- scientific/output validation hooks

The first target workload is `renunney.track2_sweep`, modeled after the
existing target-alleles-only SQLite batch runner.

## Repository Boundary

GenieHive core should provide:

- node identity
- node role/capability inventory
- trust zones
- auth and policy
- health and resource telemetry

GenieHive Batch should provide:

- job schema and lifecycle
- scheduler/worker loop
- local execution sandbox hooks
- registered execution environments
- artifact bookkeeping
- workload plugin interfaces

Workload plugins should provide:

- input validation
- role requirements
- command construction
- output validation
- result metadata extraction

## Development

```bash
cd /home/netuser/dev/GenieHive-Batch
python -m venv .venv
. .venv/bin/activate
pip install -e '.[dev]'
pytest -q
```

## CLI Sketch

Initialize a local queue:

```bash
geniehive-batch init --db /tmp/hivebatch.sqlite3
```

Submit a dry-run `renunney.track2_sweep` job:

```bash
geniehive-batch submit-renunney-track2 \
  --db /tmp/hivebatch.sqlite3 \
  --job-id demo-track2 \
  --track2-binary /tmp/renunney-cargo-target/release/examples/track2_sweep_result \
  --output /tmp/demo-track2.json \
  --cell-id M0.05-n7 \
  --t-value 4050 \
  --replicate-start 150 \
  --replicate-count 50 \
  --seed-start 650036150
```

Run one local worker pass:

```bash
geniehive-batch worker --db /tmp/hivebatch.sqlite3 --role renunney-runner --once
```

The current prototype defaults to safe dry-run behavior unless a job requests
execution with `execute=true`.

## Execution Environments

Jobs may reference a registered environment. Two environment types are
supported in the prototype:

- `host`: run the plugin command directly on a compatible node.
- `oci`: build a Docker/Podman-style `run` command for an OCI image.

Register an OCI environment:

```bash
geniehive-batch register-environment \
  --db /tmp/hivebatch.sqlite3 \
  --environment-id renunney-runner-2026-06 \
  --type oci \
  --required-role renunney-runner \
  --image registry.example/geniehive/renunney-runner \
  --digest sha256:... \
  --runner-config runtime=docker \
  --runner-config entrypoint=/usr/local/bin/track2_sweep_result
```

Submit a job against that environment:

```bash
geniehive-batch submit-renunney-track2 \
  --db /tmp/hivebatch.sqlite3 \
  --environment-id renunney-runner-2026-06 \
  ...
```

Dry-run jobs record the generated container command without requiring Docker to
be installed.
