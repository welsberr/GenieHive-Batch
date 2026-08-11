# `renunney.track2_sweep` Plugin

The `renunney.track2_sweep` plugin adapts a single Track 2 batch into the
generic GenieHive Batch job model.

## Required Role

`renunney-runner`

Nodes with this role must provide:

- compatible OS/architecture for the selected executable
- a `track2_sweep_result` binary
- enough CPU time for long-running simulation batches
- write access to the configured artifact directory

For OCI environments, the node instead needs a compatible container runtime and
permission to pull the registered image. The environment can override the
host-side `track2_binary` with a container entrypoint such as
`/usr/local/bin/track2_sweep_result`.

## Payload

```json
{
  "track2_binary": "/tmp/renunney-cargo-target/release/examples/track2_sweep_result",
  "output": "/tmp/renunney-target-only-sqlite/example.json",
  "estimator": "nunney",
  "mutation_pool": "target-alleles-only",
  "K": 5000,
  "N0": 5000,
  "R": 10.0,
  "n": 7,
  "u": 0.000005,
  "epochs": 8,
  "target_extinction_probability": 0.5,
  "runs_per_t": 50,
  "seed_offset": 650036150,
  "t_values": 4050.0,
  "track1_reference_t": 500.0,
  "reference_label": "Figure 1 paper config",
  "rule_label": "Nunney heuristic",
  "execute": false
}
```

## Validation

The first validator checks:

- payload has required fields
- executable path exists if `execute=true`
- output artifact exists after execution
- output artifact is valid JSON

The validator currently checks only the fields above and JSON syntax. It does
not yet verify expected numeric result fields, run counts, extinction-count
consistency, or scientific correctness; those are future validation layers.

## Legacy queue bridge

`import-renunney-track2` imports pending `track2` rows from the compatible
legacy SQLite schema (`run_batches` joined to `cells`). With `--claim-source`,
the import transaction marks each source row as claimed by GenieHive Batch to
avoid duplicate execution. `merge-renunney-track2 --apply` writes only
validated single-point results back to `track2_batches`; failed claims can be
returned to the legacy queue with
`release-renunney-track2-failures --apply`. This bridge is schema-specific and
is not safe to aim at an arbitrary SQLite database.

## Execution boundary

The plugin constructs the executable invocation; the host or OCI runtime is
responsible for actually running it. `--execute` is opt-in, and without it the
worker records a dry-run command artifact. OCI registration records the image,
digest, architecture, and runner settings but does not pull, build, or verify
the image. Pin digests and enforce runtime/user/resource policy at deployment
time.

## OCI Example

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
