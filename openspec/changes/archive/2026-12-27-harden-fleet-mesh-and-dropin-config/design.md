# Design

## Context

See `proposal.md` for motivation and scope. The working tree currently contains 12 uncommitted files adding `[fleets.<name>] mesh` and `mesh_scope` across `registry.rs`, `ipc.rs`, `client.rs`, `daemon/{mod,connection,omp_mesh}.rs`, `mcp.rs`, `cli.rs`, `board/link.rs`, `tests/mesh.rs`, and `docs/{agents,mesh-peers}.md`. This change folds that baseline and resolves all mesh, fleet, and drop-in registry bugs found during review.

## Goals / Non-Goals

**Goals:**
- Preserve allow-list safety when `conf.d/*.toml` drop-ins patch existing fleets or `[telemetry]`.
- Make `mesh_scope = "subtree"` sound against traversal segments and uncanonicalized fallback paths.
- Preserve wire compatibility with pre-`fleetMesh` daemons via explicit capability negotiation.
- Eliminate deadlocks, races, TOCTOU hazards, and blocking I/O under locks in `OmpMesh`, `Backends`, and `Registry`.
- Keep CLI, client library, MCP, `config check`, docs, and specs consistent.

**Non-Goals:**
- Structural splitting of `omp_mesh.rs`, `connection.rs`, or `registry.rs` beyond local helpers (tracked in `modularize-core-monoliths`).
- Changing OMP daemon wire protocol 1 / agent mesh protocol 3 assumptions.

## Decisions

### 1. Option-based patch merging for drop-in tables
- **Choice**: Parse each file's `[fleets.<name>]` into `FleetPatch` (`Option<String>`, `Option<Vec<String>>`, `Option<bool>`, `Option<MeshScope>`) and `[telemetry]` into `TelemetryPatch` (optional `export`, `endpoint`, `detectors`), merging field-by-field in `Registry::load_with_drop_ins`.
- **Rationale**: Matches `[limits]`, `[budgets]`, `[backends]`, and `[controllers]`. Prevents a minimal drop-in (`mesh = true`) from silently resetting `agents`/`sources` to `None` (allow-all).
- **Alternative rejected**: Rejecting duplicate `[fleets.<name>]` across files breaks the intended drop-in override workflow for enabling mesh on an existing fleet.

### 2. Explicit canonical flag on `RosterEntry`
- **Choice**: Record `canonical: bool` (or store `canonical_workspace: Option<PathBuf>`) in `build_roster` when `canonical_workspace()` succeeds. For `MeshScope::Subtree`, match only when `canonical == true`, no `Component::ParentDir` exists, and `entry.workspace.starts_with(scope)`.
- **Rationale**: `Path::starts_with` is purely lexical; falling back to the raw string lets `/ws/app/sub/../../outside` pass when the target is missing or unreadable.

### 3. Additive `fleetMesh` capability and live catalog enablement
- **Choice**: Add `fleetMesh: true` to daemon `hello` and gate `"fleet"` on `Request::Peers`/`Request::PeerSend` in `Client::require`. In `agents` catalog responses, expose live `peerMessaging: bool` (and `meshScope` when `mesh = true`) so long-lived `stdio-bridge` sessions observe `acporter reload` toggles without reconnecting.
- **Rationale**: Existing daemons advertise both `fleets: true` and `peerMessaging: true` yet reject `"fleet"` as an unknown field and kill the connection.

### 4. Authoritative daemon fleet enforcement without `mcp::check_fleet_mesh`
- **Choice**: Validate `server.workspace` locally first, drop `check_fleet_mesh`'s extra `Request::Agents` round-trip, and rely on the daemon's `Request::Peers`/`Request::PeerSend` enforcement through a single `resolve_fleet_mesh` helper in `connection.rs`. Read `shared.live()` and `backends.mesh()` once per request and format unknown fleet errors as `"no configured fleet matches this name"`.
- **Rationale**: Eliminates an extra 2 s IPC round-trip per call, fixes local `invalid_workspace` failure ordering, and stops misclassifying daemon outages/timeouts as `mesh_forbidden`.

### 5. Lock-free link shutdown, canonicalization, and pinned FD reads
- **Choice**:
  - `Backends::reload` returns `Option<Arc<OmpMesh>>`; `Shared::reload` drops `publish_gate.write()` and `reload_lock` before calling `old.close(CloseReason::Disabled)`.
  - `Backends` carries an `AtomicBool` stopping flag set before taking `self.mesh`, checked under `publish_gate.write()` in `Shared::reload`.
  - `OmpMesh::expire_idle` checks idle state and takes `state.link` + `settle_all` in one `self.state` critical section, joining outside the lock.
  - `OmpMesh::send` passes expected `Phase` to `timeout_pending(epoch, sender, expected_phase)` so a concurrent `Admitted` transition is not aborted at 0 ms.
  - `apply_roster` / `apply_peer` canonicalize paths before locking `self.state`; `apply_peer` updates one entry directly without lossy `to_raw()`.
  - `verify_and_read_token` and `Registry::{trust, trusted_drop_ins, load_with_drop_ins}` pin directory descriptors (`O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`), `fstat` the dir fd, and open leaves via `openat(..., O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)` with bounded reads.
  - Enforce `OmpMesh` capacity before spawning request threads in `connection.rs` (avoiding up to 4,096 idle threads).

## Risks / Trade-offs

- [Pre-`fleetMesh` daemons reject `peers --fleet`] -> `Client::require` returns a local unsupported error before sending a frame, leaving the connection usable.
- [Inert `mesh_scope = "subtree"` with `mesh = false`] -> Rejecting it catches typos immediately; confirm existing configs do not set it with `mesh = false` before choosing error over warning.
- [Directory FD `openat` on deep registry drop-in paths] -> Keep symlink resolution rules documented and reject untrusted final directories and files consistently.
- [Long-lived bridges after reload disabling mesh] -> `tools/list` drops `mesh_peers`/`mesh_send` on next query; direct calls return `mesh_disabled` cleanly from the daemon.
