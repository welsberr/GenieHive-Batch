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

The only built-in workload is currently `renunney.track2_sweep`, modeled after
the existing target-alleles-only SQLite batch runner. The plugin registry is
intentionally small; adding a new workload requires implementing and registering
a plugin rather than submitting arbitrary commands.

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
cd /path/to/GenieHive-Batch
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

## Coordinator and remote workers

For a single host, `worker` runs directly against the SQLite database. For
heterogeneous hosts, run the coordinator HTTP service and point one or more
`remote-worker` processes at it:

```bash
geniehive-batch serve --db /srv/geniehive/batch.sqlite3 \
  --artifact-root /srv/geniehive/artifacts --bind 127.0.0.1 --port 18765 \
  --token-env GENIEHIVE_BATCH_TOKEN

geniehive-batch remote-worker --coordinator-url http://coordinator:18765 \
  --role renunney-runner --token-env GENIEHIVE_BATCH_TOKEN
```

The coordinator owns the queue and receives artifacts; remote workers execute
registered plugins and send heartbeats, completion, and failure events over the
HTTP API. The API exposes `/health`, `/status`, `/claim`, `/heartbeat`,
`/complete`, and `/fail`. It is a small prototype service, not a production API:
use a private network or reverse proxy with TLS, set a token, and do not expose
it directly to the public internet. Authentication is a single shared token
(`X-GenieHive-Batch-Token`) when configured; there is no user/account or TLS
implementation in this repository.

There is no HTTP submit or environment-registration endpoint yet: an operator
must run the CLI with access to the coordinator's SQLite file (or provision the
database out of band) before workers can claim jobs.

Remote workers may run with `--concurrency N`; each worker still gets an
independent lease and work directory. Stale leases can be reset with
`--reset-stale-seconds`.

## Importing and merging legacy Track 2 work

The Track 2 bridge can copy pending rows from a compatible legacy SQLite queue:

```bash
geniehive-batch import-renunney-track2 --db /tmp/batch.sqlite3 \
  --source-db /srv/renunney.sqlite3 --track2-binary /opt/bin/track2_sweep_result \
  --claim-source
geniehive-batch merge-renunney-track2 --db /tmp/batch.sqlite3 \
  --target-db /srv/renunney.sqlite3 --apply
geniehive-batch release-renunney-track2-failures --db /tmp/batch.sqlite3 \
  --target-db /srv/renunney.sqlite3 --apply
```

Imports are dry-run unless `--execute` is supplied. `--claim-source` reserves
source rows so the legacy runner will not also claim them. Merges are dry-run
unless `--apply` is supplied; only validated, single-point successful results
with a source batch id are eligible. These commands are specific to the
current `renunney` schema and are not a general database synchronization layer.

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

## Current limitations

This is version 0.1 prototype software. It uses SQLite and a built-in,
threaded HTTP server; there is no HA coordinator, database replication,
authorization model beyond an optional shared token, TLS, quota enforcement, or
automatic container-runtime installation. Resource limits, stronger sandboxing,
image-signature checks, and deeper GenieHive control-plane integration remain
future work. OCI execution depends on a Docker/Podman-compatible runtime on the
worker host; registering an image does not build, pull, or verify it.

See [`docs/architecture.md`](docs/architecture.md) for lifecycle and boundary
details and [`docs/renunney_plugin.md`](docs/renunney_plugin.md) for the current
plugin contract.
