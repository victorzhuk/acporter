# Proposal

## Why

The daemon calls the process supervisor directly from its connection, reload, telemetry and shutdown code. A second session source that owns no processes, such as the OMP agent mesh, has no place to attach. Adding it now would spread new branches through a 3,800-line file or force foreign sessions into a type built around cgroups and child processes.

## What Changes

- Group all supervisor-backed operations and their handle bookkeeping behind one native ACP backend type inside the daemon.
- Add a `Backends` owner that the daemon constructs, reloads, samples and stops.
- Split the daemon source into modules for startup, connections and the native ACP backend.
- Pass worker samples to telemetry instead of passing the supervisor.
- Keep the supervisor, IPC frames, CLI output, MCP tools, telemetry and configuration unchanged.

This change adds no second backend, no configuration key and no backend trait.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. Observable behavior stays the same, so the change sets `skip_specs: true`.

## Impact

- `crates/acporter/src/daemon.rs` becomes `crates/acporter/src/daemon/`.
- `crates/acporter/src/telemetry/mod.rs`: the `Collector::sample` input changes.
- `crates/session` and `crates/acporter-client` have no public API change.
- No dependency, protocol, configuration or documentation change.
- `add-omp-mesh-backend` depends on this change.
