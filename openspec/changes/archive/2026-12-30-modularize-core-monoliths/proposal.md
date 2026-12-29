# Proposal

## Why

Several core files mix responsibilities and have outgrown one review. Measured at `465dd98fff`: `crates/session/src/supervisor.rs` (5,877 lines, 37% inline tests), `crates/session/src/acp.rs` (3,934 lines), `crates/acporter/src/telemetry/{mod,history,journal}.rs` (6,518 / 7,658 / 5,513 lines, 49-53% inline tests), `crates/acporter/src/mcp.rs` (6,521 lines, 52% inline tests), and `crates/acporter/src/daemon/connection.rs` (3,525 lines). The same logic also exists twice in places: `history.rs` and `journal.rs` import each other; the write path `setup/update.rs` and the lock helpers `lock_file` and `ensure_private_dir` sit in the read-only `setup/` module although `install.rs` is their only production caller; three IPC limits have equal-valued copies in `daemon/omp_mesh.rs`, `analyst.rs`, `daemon/connection.rs`, and `mcp.rs`; and the `TextEditor` editing keys are matched twice in `board/update.rs`. Changes 1-6 are archived, so this refactor stays a separate, behavior-preserving change that keeps every diff reviewable.

## What Changes

- **Split `crates/session/src/supervisor.rs`** into `limits.rs`, `isolation.rs`, `budget.rs`, `reaper.rs`, `identity.rs`, and `session.rs` by moving existing item groups; `supervisor.rs` stays the module root and keeps every `pub` item at its current path.
- **Split `crates/session/src/acp.rs`** into `wire.rs` (framing, reader threads, line parsing), `config.rs` (control negotiation and startup identity), and `usage.rs` (turn metering and cost); `acp.rs` stays the module root and keeps every `pub` item at its current path.
- **Decouple `crates/acporter/src/telemetry/`**: move `safe_source`, `safe_agent`, and `safe_controller` into `privacy.rs`; `check_private_dir` and `ensure_private_dir` into `fs_safe.rs`; `LossRange` and `HISTORY_LOST_RULE` into `loss.rs`; then move the five inline test modules of `telemetry/{mod,history,journal}.rs` into sibling `*_tests.rs` files with unchanged assertions.
- **Share three IPC limits from `acporter_client::ipc`**: make `PEER_SEND_MAX_WAIT_SECS`, `EVENTS_MAX_LIMIT`, and `EVENTS_MAX_WINDOW` public and replace their equal-valued copies in `daemon/omp_mesh.rs`, `analyst.rs`, `telemetry_bridge.rs`, `cli.rs`, `mcp.rs`, and `daemon/connection.rs`; then split `mcp.rs` into `protocol.rs`, `tools.rs`, `dispatch.rs`, and `elicitation.rs`, and `daemon/connection.rs` into `thought.rs`, `wire.rs`, `mesh.rs`, `query.rs`, and `turn.rs`.
- **Move the setup write path to `install/`**: turn `install.rs` into a directory that owns `update.rs` (moved from `setup/`) and `lock.rs` (`SetupLock`, `lock_file`, `ensure_private_dir`, moved from `setup/mod.rs`), keeping `.acporter-setup-*.tmp`, `setup.lock`, `install.lock`, and every diagnostic unchanged; remove the duplicate `state_text` copy in `install.rs`.
- **Deduplicate `TextEditor` key handling**: one `TextEditor::edit` serves `handle_input` and `handle_filter_input` in `crates/acporter/src/board/update.rs` with unchanged behavior.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. Observable behavior stays identical, so `.openspec.yaml` sets `skip_specs: true`.

## Impact

- Requires Changes 1-6, all archived (`harden-fleet-mesh-and-dropin-config`, `fix-session-supervision-and-acp-isolation`, `harden-ipc-daemon-mcp-and-cli`, `fix-telemetry-storage-export-and-engines`, `fix-board-safety-sync-and-swarm-watch`, `harden-setup-install-release-docs-and-tests`), and a base commit where the full floor of task 6.1 passes before the first edit (task 1.1).
- Code: `crates/session/src/{supervisor,acp}.rs` and their new submodules; `crates/acporter/src/telemetry/{privacy,fs_safe,loss}.rs` and `*_tests.rs`; `crates/acporter/src/mcp/` and `crates/acporter/src/daemon/connection/` (new directories); `crates/acporter/src/{analyst,cli,telemetry_bridge}.rs`; `crates/acporter/src/board/{editor,update}.rs`; `crates/acporter/src/install/` (new directory) and `crates/acporter/src/setup/{mod,update}.rs`; `crates/acporter-client/src/ipc.rs`.
- Invariants: zero observable behavior change. Lock and temporary file names (`.acporter-setup-*.tmp`, `setup.lock`, `install.lock`), every diagnostic string, IPC and MCP wire formats, ACP framing, on-disk telemetry formats, lock ordering, cleanup ownership, exit codes, and help text stay byte-identical; every existing test assertion is unchanged; the stripped static `x86_64-unknown-linux-musl` binary stays strictly below `3,500,000` bytes.
- Dependencies: None (`Cargo.lock` unchanged).
