# Design

## Context

See `proposal.md` for scope. Changes 1-6 are archived and landed every behavioral, security, protocol, release, doc, and test fix. This change is strictly behavior-preserving structural decomposition, matching `archive/2026-12-26-restructure-board-modules`. Item anchors in this file are valid at `465dd98fff`.

## Goals / Non-Goals

**Goals:**
- Split `supervisor.rs`, `acp.rs`, `mcp.rs`, and `daemon/connection.rs` along item groups that already exist.
- Remove the `history.rs` imports from `journal.rs` and `telemetry/mod.rs`, and move the five large inline test modules out of the production files.
- Make `acporter_client::ipc` the only definition of three shared limits.
- Move the setup write path and the lock helpers into `install/`, their only production consumer.
- Keep every existing test assertion and every observable output unchanged.

**Non-Goals:**
- Changing lock or temporary file names, diagnostics, wire formats, CLI flags, MCP schemas, TOML keys, exit codes, help text, or runtime behavior.
- Changing cleanup ownership in `spawn_plan` / `abandon` (a guard-based rewrite), the `history::Page` row representation, or board `resize`, scroll sync, and sorted/grouped lookup caching. Each needs its own change with behavior or performance evidence.
- Unifying the per-host `classify` / `classify_from` implementations or merging the two `is_omp_profile` copies (`setup/mod.rs:748` byte loop, `setup/omp.rs:82` `char` loop). They are not identical and need characterization tests first.
- Adding dependencies, switching async runtimes, or changing `Cargo.lock`.

## Decisions

### 1. Green base before the first edit
- **Choice**: Task 1.1 runs the full floor of task 6.1 on the base commit and records the commit SHA before any edit. A failing gate stops this change; the failure belongs to a separate fix.
- **Rationale**: Sprint 10 exit verification is still open on a bridge fixture. Structural moves on a red base cannot be told apart from regressions.

### 2. Move-only slices
- **Choice**: A task may (a) move items between files, (b) change visibility, (c) add re-exports, (d) delete a helper whose statements are identical to the kept copy, and (e) replace a numeric literal or mirror constant with an equal-valued shared constant. Nothing else changes.
- **Rationale**: Every diff reviews as cut-and-paste, and the existing suites are the acceptance oracle.

### 3. Stable module paths
- **Choice**: `supervisor.rs` and `acp.rs` stay module roots and re-export every existing `pub` item, so `session::supervisor::*`, `session::acp::*`, and the integration tests compile unchanged. `mcp.rs` and `daemon/connection.rs` become directory modules, so `crate::mcp::...` and `crate::daemon::connection::...` stay valid. Submodule layout:
  - `supervisor.rs` -> `limits.rs` (`Limits`, `verify_limits`), `isolation.rs` (`verify_read_only`, `verify_inaccessible`, `mountinfo_path`), `budget.rs` (`BudgetEntry`, `ReviewBudget`, `ReviewReservation`), `reaper.rs` (`ReaperJob`, `ReaperState`, `ReaperPool`, `ReaperPermit`, `ActiveGuard`, `reap_child`), `identity.rs` (`IdentitySlot`, `IdentityApproval`, `valid_identity_label`), `session.rs` (`Session`, `Plan`, `UnitExit`, plus the `spawn_plan` and `abandon` methods in a second `impl Supervisor` block with unchanged cleanup order). `Supervisor`, `Config`, `Status`, `Spawn`, `Turn`, `Fault`, and the remaining items stay in `supervisor.rs`.
  - `acp.rs` -> `wire.rs` (`Event`, `ReadStamp`, `StampedReader`, `set_nonblocking`, `parse_line`, `spawn_reader`, `spawn_stderr_reader`, `Prefetch`, `WriteProgress`), `config.rs` (`StartupIdentity`, `SessionCaps`, `session_capability`, `negotiated_version`, `advertised_selection`, `bundle_confirmed`, `advertised_role`, `resolve_startup_identity`, `resolve_control`, `sole_control`, `leaf_options`), `usage.rs` (`Cost`, `TurnUsage`, `TurnMeter`, `usage_update`, `cost_of`). `Agent`, `Permission`, `Decision`, `Shared`, and the remaining items stay in `acp.rs`.
  - `mcp.rs` -> `protocol.rs` (`McpError`, `Parsed`, `classify`, `modern_guard`, `Inbound`, `read_line`, `decode_line`, `handle_text`, `route_request`, `route_response`, `envelope`, `Output`, `emit`, `reply`), `tools.rs` (`Tool`, `find_tool`, `tools_value`, `tools_with_spawn`, `tool_entry`, `mesh_send_tool_entry`, `tools_list_result`, `discovered_tools`), `dispatch.rs` (`CallContext`, `InflightGuard`, `reserve_inflight`, `spawn_bounded`, `tool_call`, `validate_arguments`, `mesh_send_call`, `simple_call`, `agents_result`, `turn_call`, `retry_call`), `elicitation.rs` (`Gate`, `Pending`, `Tombstones`, `Provisional`, `Continuations`, `register_live`, `finish_live`, `conclude`, `claim_spawn`, `drive`, `input_required`, `legacy_elicitation`, `decision_from_answer`). `Server`, `Legacy`, `legacy_initialize`, `run`, `serve`, and the sweepers stay in `mcp/mod.rs`.
  - `daemon/connection.rs` -> `thought.rs` (`ThoughtBuf` through `finish_thought`), `wire.rs` (`WriteMode`, `parse_line`, `counted_write`, `send_nonblocking`, `report_out`, the frame error helpers), `mesh.rs` (`MeshSlot`, `FleetMesh`, `resolve_fleet_mesh`), `query.rs` (the history, events, status, snapshot, and analyst handlers of `impl Connection`, plus `HistoryRead` and `EventsRead`), `turn.rs` (the send, permission, claim, cancel, and interrupt handlers of `impl Connection`). `Connection`, `Op`, `Kind`, `Pending`, `Terminal`, and `Class` stay in `connection/mod.rs`.
  - `install.rs` -> directory `install/`: `mod.rs` (today's `install.rs`), `update.rs` (moved from `setup/update.rs`), `lock.rs` (`SetupLock`, `lock_file`, `ensure_private_dir` moved from `setup/mod.rs` together with their unit tests). The `install.rs` call sites (`:293`, `:439`, `:614`, `:615`, `:674`, `:690`, `:872`, `:900`) switch from `setup::X` to the local `update::X` or `lock::X`. `setup/mod.rs` drops `mod update;`, the `pub(super) use update::{...}` re-export, and the moved items.
- **Rationale**: Callers and tests keep compiling against the same paths, and each file maps to one responsibility.

### 4. Three shared limits, proven equal before sharing
- **Choice**: `crates/acporter-client/src/ipc.rs` makes `PEER_SEND_MAX_WAIT_SECS`, `EVENTS_MAX_LIMIT`, and `EVENTS_MAX_WINDOW` `pub`. Replacements:
  - Peer-send wait bound, seconds: delete `daemon/omp_mesh.rs::MAX_WAIT_SECS`; `cli.rs:141` and `mcp.rs:1717` use `crate::ipc::PEER_SEND_MAX_WAIT_SECS`; the `mcp.rs:198` schema `maximum` and the `mcp.rs:1720` message interpolate the same constant.
  - Events page limit, rows: delete `analyst.rs::EVENT_MAX_LIMIT`; `analyst.rs:281` and `telemetry_bridge.rs` (import at line 16, uses at 193 and 196) use `crate::ipc::EVENTS_MAX_LIMIT`; `daemon/connection.rs:1262` clamps with it instead of the literal `2000`.
  - Events window, milliseconds: delete `analyst.rs::EVENT_MAX_WINDOW_MS`; `analyst.rs:318` uses `crate::ipc::EVENTS_MAX_WINDOW`.
  - Stay literal because they are different limits: `daemon/mod.rs:449` (`--permission-timeout-secs` bound), `setup/codex.rs:20` (turn length), and the help text at `help.rs:87`, `:430`, `:542`.
- **Rationale**: Each replaced copy bounds the same value that the IPC parse accepts (`ipc.rs:306`, `:56`, `:594`) in the same unit. The remaining `1800` and `2000` literals only share a number.

### 5. Telemetry leaves remove real import edges
- **Choice**: `privacy.rs` takes `safe_source` (`mod.rs:2250`), `safe_agent`, and `safe_controller` (`journal.rs:2353`, `:2363`). `fs_safe.rs` takes `check_private_dir` and `ensure_private_dir` (`history.rs:3101`). `loss.rs` takes `LossRange` (`mod.rs:520`) and `HISTORY_LOST_RULE`. After the move `history.rs` imports nothing from `journal` or from items owned by `telemetry/mod.rs`, and `journal.rs` imports only `EventPosition` from `history.rs`. `Cursor`, `Cursors`, the `mask_*` family, and the other `safe_*` predicates stay where they are.
- **Rationale**: `history.rs:23`, `history.rs:25`, and `journal.rs:36` are the only cross-file imports between these three files. Anything else is a move without a coupling benefit.

### 6. Sibling test files through `#[path]`
- **Choice**: Each inline test module becomes a sibling file: `mod.rs` -> `mod_tests.rs` (`mod tests`) and `mod_properties_tests.rs` (`mod properties`); `history.rs` -> `history_tests.rs` and `history_properties_tests.rs`; `journal.rs` -> `journal_tests.rs`. The parent keeps `#[cfg(test)] #[path = "<file>.rs"] mod <name>;`, so `use super::*` and the test-only helpers (`history.rs:3849` to `3865`) keep resolving without wider visibility.
- **Rationale**: The test modules stay children of their production module, so no assertion or visibility changes.

### 7. One `TextEditor::edit` for the duplicated key arms
- **Choice**: `board/editor.rs` gains `TextEditor::edit(&mut self, code: KeyCode) -> bool`, which applies `Left`, `Right`, `Home`, `End`, `Backspace`, `Delete`, and `Char` and returns whether the text changed. `Model::handle_input` and `Model::handle_filter_input` (`board/update.rs:841`, `:905`) call it and keep their `Esc`, `Enter`, and follow-up statements in the current order.
- **Rationale**: The seven editing arms are the only duplicated logic; the surrounding arms differ.

## Risks / Trade-offs

- [Binary size creep from extra modules] -> Prefer concrete functions; `make build` plus `./release/inspect-elf.sh` must stay strictly below `3,500,000` bytes.
- [A move changes visibility, lock ordering, or a diagnostic by accident] -> Keep every lock-order comment and error string; a slice that needs an ordering or message change stops and becomes its own change.
- [A limit is replaced although it is a different limit] -> Decision 4 lists the only replacements; review compares the `help.rs` text with the constants and leaves the text untouched.
- [`#[path]` test modules drift from their parent] -> The parent keeps the `mod` declaration after its last production item; `make properties` and the workspace tests run after the telemetry slice.

## Verification commands

- `WS(m)`: `(umask <m> && timeout 5m cargo test --locked -j 2 --workspace -- --test-threads=2)`
- `PKG(targets)`: `timeout 5m cargo test --locked -j 2 <targets> -- --test-threads=2`
- `LIVE(targets)`: `crates/acporter/tests/support/manager.sh env CARGO_HOME=$HOME/.cargo RUSTUP_HOME=$HOME/.rustup timeout 900 cargo test --locked -j 2 <targets> -- --ignored --test-threads=1`, one binary per run.
- Static: `cargo fmt --all -- --check` and `cargo clippy --locked -j 2 --workspace --all-targets -- -D warnings`.
- Properties: `make properties`.
- Size: `make build && ./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter`.
