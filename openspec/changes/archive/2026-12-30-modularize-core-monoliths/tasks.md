# Tasks

## 1. Baseline

- [x] 1.1 On the base commit, before any edit, run the full floor of task 6.1 and record the commit SHA with every command's exit status; a failing gate stops this change and belongs to a separate fix.

## 2. Session Crate Decomposition

- [x] 2.1 Move the item groups named in design decision 3 out of `crates/session/src/supervisor.rs` into `limits.rs`, `isolation.rs`, `budget.rs`, `reaper.rs`, `identity.rs`, and `session.rs`, keeping every `pub` item at `session::supervisor::*` and the `spawn_plan` / `abandon` cleanup order unchanged; verify `PKG(-p session)`, `LIVE(-p session --test launch)`, `OPERATOR(-p session --test read_only)`, and `LIVE(-p session --test supervisor)` pass.
- [x] 2.2 Move the item groups named in design decision 3 out of `crates/session/src/acp.rs` into `wire.rs`, `config.rs`, and `usage.rs`, keeping every `pub` item at `session::acp::*`, the wire shape, and the poison-tolerant `lock` helper unchanged; verify `PKG(-p session)`, `LIVE(-p session --test launch)`, `OPERATOR(-p session --test read_only)`, and `LIVE(-p session --test supervisor)` pass.

## 3. Telemetry Module Decomposition

- [x] 3.1 Create `crates/acporter/src/telemetry/{privacy,fs_safe,loss}.rs` with the items of design decision 5 and repoint `history.rs`, `journal.rs`, and `telemetry/mod.rs`; `rg -n 'super::journal::|^use super::\{' crates/acporter/src/telemetry/history.rs` prints nothing; verify `PKG(-p acporter --bin acporter --test telemetry --test telemetry_bridge --test anomaly)`, `LIVE(-p acporter --test anomaly)`, `LIVE(-p acporter --test telemetry)`, and `LIVE(-p acporter --test telemetry_bridge)` pass.
- [x] 3.2 Move the five inline test modules of `telemetry/{mod,history,journal}.rs` into the sibling files of design decision 6 with unchanged assertions and no wider visibility; verify `PKG(-p acporter --bin acporter --test telemetry --test telemetry_bridge --test anomaly)`, `make properties`, and the three telemetry `LIVE` runs of task 3.1 pass.

## 4. Daemon, MCP, and Shared IPC Limits

- [x] 4.1 Make `PEER_SEND_MAX_WAIT_SECS`, `EVENTS_MAX_LIMIT`, and `EVENTS_MAX_WINDOW` public in `crates/acporter-client/src/ipc.rs` and apply every replacement of design decision 4, leaving `daemon/mod.rs:449`, `setup/codex.rs:20`, and `help.rs` untouched; `rg -n '\bMAX_WAIT_SECS\b|EVENT_MAX_LIMIT|EVENT_MAX_WINDOW_MS|clamp\(1, 2000\)|"maximum": 1800|between 0 and 1800' crates/acporter/src` prints nothing; verify `PKG(-p acporter-client)` and `PKG(-p acporter --bin acporter --test access --test bridge --test cli)` pass.
- [x] 4.2 Split `crates/acporter/src/mcp.rs` and `crates/acporter/src/daemon/connection.rs` into the submodules of design decision 3, keeping `crate::mcp::...` and `crate::daemon::connection::...` paths, wire formats, event ordering, and error strings unchanged; verify `PKG(-p acporter --bin acporter --test access --test bridge --test mesh --test nested --test cli)`, `LIVE(-p acporter --test access)`, `LIVE(-p acporter --test bridge)`, `LIVE(-p acporter --test daemon)`, `LIVE(-p acporter --test mesh)`, `LIVE(-p acporter --test mesh_smoke)`, and `LIVE(-p acporter --test nested)` pass.

## 5. Setup/Install Ownership and Board Deduplication

- [x] 5.1 Turn `crates/acporter/src/install.rs` into `install/mod.rs`, move `setup/update.rs` to `install/update.rs`, move `SetupLock`, `lock_file`, and `ensure_private_dir` with their unit tests to `install/lock.rs`, repoint the eight `install.rs` call sites, drop the moved items and the `update` re-export from `setup/mod.rs`, delete the `install.rs` copy of `state_text` in favor of a `pub(crate)` `setup::state_text`, and keep `.acporter-setup-*.tmp`, `setup.lock`, `install.lock`, and every diagnostic byte-identical; verify `PKG(-p acporter --bin acporter --test setup --test install --test cli)`, `LIVE(-p acporter --test install)`, and `LIVE(-p acporter --test setup)` pass.
- [x] 5.2 Add `TextEditor::edit` per design decision 7 and call it from `handle_input` and `handle_filter_input`; verify `PKG(-p acporter --bin acporter --test board)`, `LIVE(-p acporter --test board_live)`, and `LIVE(-p acporter --test board_release)` pass.

## 6. Final Verification

- [x] 6.1 On the final commit run `cargo fmt --all -- --check`, `cargo clippy --locked -j 2 --workspace --all-targets -- -D warnings`, `WS(0022)`, `WS(0000)`, and `make properties`; then run `LIVE(-p session --test launch)`, `OPERATOR(-p session --test read_only)`, `LIVE(-p session --test supervisor)`, and one `LIVE` run per acporter binary: `access`, `anomaly`, `board_live`, `board_release`, `bridge`, `daemon`, `install`, `mesh`, `mesh_smoke`, `nested`, `release`, `setup`, `swarm`, `telemetry`, `telemetry_bridge`; then `make build` and `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter` with the stripped size strictly below `3,500,000` bytes.

## Notes

Baseline `8555a081c61384904519d0d7171157c08687b7d8`. All 26 commands exited 0:

- Static and workspace: fmt, clippy, warm, WS(0022), WS(0000), properties.
- Session: LIVE launch, LIVE supervisor, OPERATOR read_only. The ignored filter selected no launch tests. Both workspace runs passed all eight.
- Acporter LIVE: access, anomaly, board_live, board_release, bridge, daemon, install, mesh, mesh_smoke, nested, release, setup, swarm, telemetry, telemetry_bridge.
- Release: build, inspect-elf. Stripped size: 3,453,792 bytes, `sizeTarget=met`.

Final working tree on `8555a081c61384904519d0d7171157c08687b7d8`, before archive and commit:

- All 26 commands listed above and all task-specific PKG runs exited 0. Both grep checks returned zero matches.
- LIVE launch again selected no ignored tests. Both workspace runs passed all eight launch tests and the batched filter regression.
- Rust source SHA-256 (sorted `sha256sum` records for `crates/**/*.rs`): `0d5f4acc77a21376ad6e229e9749348bf850d06695149b2fdcffb0c7c0164424`.
- Stripped binary: 3,457,888 bytes, `sizeTarget=met`. SHA-256: `ea3c24536a379343899b7d081d9f4bfb535664bfdd4535c015f7faa783f8433a`.
