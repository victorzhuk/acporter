# Tasks

## 1. Registry Drop-In Patch Merge and Hardening

- [x] 1.1 Replace whole-struct replacement in `crates/session/src/registry.rs` (`Registry::load_with_drop_ins`) with `FleetPatch` and `TelemetryPatch` option-based field merges so drop-ins adding `mesh = true` preserve `agents`/`sources`/`description` and partial `[telemetry]` drop-ins preserve omitted keys; verify with unit tests in `registry.rs`.
- [x] 1.2 Reject or explicitly diagnose inert `mesh_scope` when `mesh = false` in `registry.rs`, narrow visibility of `Agent::binding_is_qualified` / `Agent::eligible`, reject `limits`/`budgets`/`controllers` in `packaged_profile`, and replace `n as usize` with `usize::try_from(n)` in `positive_usize`; verify with `registry.rs` unit tests.
- [x] 1.3 Harden `Registry::{trust, trusted_drop_ins, load_with_drop_ins}` with pinned directory fds (`O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`), `fstat`, `openat(..., O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)`, and bounded reads; verify symlink-swap and oversized-file rejection tests pass.
- [x] 1.4 Document the `ipc::MAX_FRAME` (`1 MiB`) transport ceiling vs `registry.rs` `64 MiB` cap for `max_prompt_bytes` in `docs/agents.md` and `registry.rs`, and verify `config check` tests cover fleet `mesh` and `mesh_scope`.

## 2. Wire Capability, Client, CLI, Config Check, and MCP Alignment

- [x] 2.1 Advertise exact boolean `fleetMesh: true` in daemon `hello` (`crates/acporter-client/src/ipc.rs`, `crates/acporter/src/daemon/connection.rs`), parse it on `acporter_client::Client`, and gate `Request::Peers { fleet: Some(_) }` and `Request::PeerSend { fleet: Some(_) }` in `Client::require`; verify with client/IPC unit tests against a hello lacking `fleetMesh`.
- [x] 2.2 Add `Client::peers_for_fleet` (`crates/acporter-client/src/client.rs`), add `--fleet <NAME>` (incompatible with `--all`) to CLI `peers` and `peer-send` (`crates/acporter/src/cli.rs`, `crates/acporter/src/help.rs`), and report `mesh` and `mesh_scope` per fleet in `crates/acporter/src/config.rs`; verify with CLI and `config check` unit tests.
- [x] 2.3 Map `"default"` to `Some(MeshScope::Workspace)` in `build_fleet_mesh`, emit live `peerMessaging` and fleet `meshScope` in `agents` catalog responses (`crates/acporter/src/daemon/mod.rs`), and validate `catalog_overflow` across every fleet catalog in `validated_catalog`; verify with unit tests near `ipc::MAX_FRAME`.
- [x] 2.4 Extract `resolve_fleet_mesh` in `crates/acporter/src/daemon/connection.rs` reading one `live()` snapshot and consistent `"no configured fleet matches this name"` text, check `mesh_disabled` consistently, and enforce `OmpMesh` capacity before spawning mesh request threads; verify with `daemon`/`mesh` tests.
- [x] 2.5 Remove `mcp::check_fleet_mesh` (`crates/acporter/src/mcp.rs`), validate `server.workspace` locally before any daemon contact, update `mesh_peers`/`mesh_send` descriptions for subtree fleets, reflect live catalog `peerMessaging` in `discovered_tools`, and unify `Unsupported` error mapping across `simple_call` and `mesh_send_call`; verify with MCP tests covering missing workspace, outage, reload toggle, and non-mesh fleet refusal.

## 3. `OmpMesh` Concurrency, Reload, and Path-Boundary Security

- [x] 3.1 Track `canonical` explicitly on `RosterEntry` in `crates/acporter/src/daemon/omp_mesh.rs` (`build_roster`, `workspace_matches`) and exclude non-canonical paths, `Component::ParentDir`, and dangling symlinks under `MeshScope::Subtree`; verify with unit tests covering `..`, dangling symlinks, sibling prefixes, and exact matches.
- [x] 3.2 Pass expected `Phase` into `OmpMesh::timeout_pending` (`omp_mesh.rs`) and make `expire_idle` atomically check idle state and take `state.link` + `settle_all` under `self.state`; verify with deterministic concurrency tests covering receipt-vs-deadline and expiry-vs-send races.
- [x] 3.3 Return `Option<Arc<OmpMesh>>` from `Backends::reload` (`crates/acporter/src/daemon/backends.rs`) so `Shared::reload` (`crates/acporter/src/daemon/mod.rs`) calls `old.close()` outside `publish_gate.write()` and `reload_lock`; add a `stopping` flag checked by `Shared::reload` and set before `Backends::stop` takes `self.mesh`; verify with reload-during-slow-close and reload-vs-stop tests.
- [x] 3.4 Move `fs::canonicalize()` outside `self.state` in `apply_roster`/`apply_peer` (updating `apply_peer` incrementally without lossy `to_raw()`), harden `verify_and_read_token` with `openat` on a verified `O_DIRECTORY | O_NOFOLLOW` fd, set `last_failure` in `retire_link` when `!state.roster_ready`, check `state.closed` between stages in `open_and_attach`, and clamp `connect_trusted` poll timeout to `>= 1 ms`; verify with unit tests in `omp_mesh.rs`.

## 4. Integration Tests and Docs

- [x] 4.1 Expand `crates/acporter/tests/mesh.rs` (`named_fleet_mesh_opt_in_and_subtree_scope` and companions) to cover symlink and `..` subtree escapes, live `acporter reload` toggling `mesh`/`mesh_scope` on a connected bridge, `--fleet default`, `mesh_scope = "subtree"` with `mesh = false`, drop-in fleet patch merging, and legacy-daemon `fleetMesh` refusal; run `timeout 5m cargo test --locked -j 2 -p acporter --test mesh -- --ignored --test-threads=1` against the fake OMP daemon and confirm all pass.
- [x] 4.2 Update `docs/agents.md` and `docs/mesh-peers.md` with `mesh_forbidden`, `unknown_fleet`, `fleetMesh`, CLI `--fleet` on `peers`/`peer-send`, `--fleet default` equivalence, drop-in merge rules, and accurate non-mesh refusal behavior; verify doc flags match `acporter help`.
