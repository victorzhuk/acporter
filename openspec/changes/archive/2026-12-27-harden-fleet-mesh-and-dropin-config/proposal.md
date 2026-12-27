# Proposal

## Why

The uncommitted fleet-mesh extension (`[fleets.<name>] mesh` and `mesh_scope`) and the surrounding `omp-mesh` / drop-in registry code contain three critical defects: drop-in `[fleets.<name>]` and `[telemetry]` entries replace whole tables instead of merging fields (silently widening restricted fleets to allow-all), uncanonicalized fallback paths bypass `mesh_scope = "subtree"`, and sending `"fleet"` on `peers`/`peer-send` lacks a `hello` capability flag and severs connections to existing daemons. Additional concurrency, reload, validation, symmetry, and spec-drift defects exist across `OmpMesh`, `mcp.rs`, `cli.rs`, `config.rs`, and `daemon/`.

## What Changes

- **Uncommitted baseline**: Fold the 12 uncommitted working-tree files (`crates/acporter-client/src/{client,ipc}.rs`, `crates/acporter/src/{board/link,cli,mcp,daemon/{connection,mod,omp_mesh}}.rs`, `crates/acporter/tests/mesh.rs`, `crates/session/src/registry.rs`, `docs/{agents,mesh-peers}.md`) and fix every defect found in them.
- **Drop-in field-by-field merge**: Replace whole-struct replacement for `[fleets.<name>]` and `[telemetry]` across `conf.d/*.toml` drop-ins with option-based patch merging (`FleetPatch`, `TelemetryPatch`) matching `[limits]`, `[budgets]`, `[backends]`, and `[controllers]`.
- **Subtree canonicalization**: Track canonicalization explicitly on `OmpMesh` `RosterEntry` and refuse uncanonicalized paths, `..` segments, and dangling symlinks under `mesh_scope = "subtree"`.
- **`fleetMesh` capability**: Advertise `fleetMesh: true` in daemon `hello` and gate `"fleet"` on `Request::Peers` and `Request::PeerSend` in `acporter_client::Client::require`.
- **Fleet mesh contract and surface symmetry**: Make explicit `--fleet default` match omitted `--fleet` (`mesh = true`, `workspace` scope when `[backends.omp-mesh]` is enabled). Remove `mcp::check_fleet_mesh` so missing workspaces fail locally and daemon outages are never masked as `mesh_forbidden`. Expose live `peerMessaging` and fleet `meshScope` in `agents` catalog replies, validate `catalog_overflow` across every fleet catalog, add `Client::peers_for_fleet`, add `--fleet <NAME>` to CLI `peers` and `peer-send`, report fleet mesh settings in `config check`, reject or warn on inert `mesh_scope` when `mesh = false`, and unify `Unsupported` error mapping plus `connection.rs` fleet resolution.
- **`OmpMesh` concurrency, reload, and security fixes**: Fix the `send`/`timeout_pending` 0 ms reply-wait abort race, `expire_idle` TOCTOU, `Shared::reload` holding `publish_gate.write()` across `OmpMesh::close()`, `Backends::stop` vs `Shared::reload` resurrection race, directory-swap TOCTOU in `verify_and_read_token` and `Registry::{trust, trusted_drop_ins, load_with_drop_ins}`, blocking `fs::canonicalize()` under `self.state`, unbounded per-request mesh thread spawning, `open_and_attach` cancellation/cooldown gaps, and sub-millisecond `connect_trusted` spin.
- **Registry hygiene**: Narrow `Agent::binding_is_qualified` / `Agent::eligible`, reject `limits`/`budgets`/`controllers` in `packaged_profile`, use `usize::try_from` in `positive_usize`, and document `max_prompt_bytes` vs `ipc::MAX_FRAME`.
- **Spec and doc sync**: Update `controller-fleets`, `mesh-peer-access` (including splitting the overlong `Stable peer addressing` requirement), `docs/mesh-peers.md`, and `docs/agents.md`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `controller-fleets`: Add drop-in field-by-field patch merging, fleet `mesh` and `mesh_scope` options, explicit `default` fleet mesh equivalence, `fleetMesh` capability gating, catalog overflow validation across fleets, `config check` mesh reporting, and CLI `--fleet` on `peers`/`peer-send`.
- `mesh-peer-access`: Update opt-in mesh reload exposure, canonical subtree workspace scoping, split `Stable peer addressing` requirement length, allow opt-in named fleets and explicit `default` fleet, and enforce local workspace checks and unified capability error codes.

## Impact

- Code: `crates/session/src/registry.rs`, `crates/acporter-client/src/{client,ipc}.rs`, `crates/acporter/src/daemon/{mod,backends,connection,omp_mesh}.rs`, `crates/acporter/src/{cli,config,help,mcp,board/link}.rs`.
- Tests: `crates/acporter/tests/mesh.rs` plus unit tests in `registry.rs`, `omp_mesh.rs`, `ipc.rs`, and `daemon/mod.rs`.
- Docs: `docs/agents.md`, `docs/mesh-peers.md`.
- Wire compatibility: Additive `fleetMesh: true` boolean in `hello`, additive `"fleet"` on `peers`/`peer-send`, and additive live `peerMessaging` / `meshScope` on `agents` catalog responses. Pre-`fleetMesh` daemons are refused safely by `Client::require` before sending `"fleet"`.
- Dependencies: None (`Cargo.lock` unchanged).
