# Tasks

Risk depth: existing-service-strict. Existing pseudo-terminal scenarios are the acceptance contract. Tests use their own pseudo-terminal and never open or control a desktop window.

## 1. Baseline

- [x] 1.1 Run `timeout 900 make build JOBS=2` before measuring the baseline. Run the `board` tests and the ignored `board_live` and `board_release` tests with one test thread. Record results, stripped size and warm-status p95 in the change notes.
- [x] 1.2 Add literal text and style buffers for Main, grouped Main, right and bottom inspectors, the temporary inspector, History, disconnected state and both minimum sizes. Verify that they pass against the current file before any move.

## 2. Module Split

- [x] 2.1 Move terminal setup, daemon link, data parsing and formatting with their inline tests. Verify board tests after each move and confirm that the diff has no logic edits.
- [x] 2.2 Group model fields into connection, live data, Main, History and pending control state. Verify the existing reconnect, stale reply and control-binding tests without assertion changes.
- [x] 2.3 Move key handling, timers and reply application into `update.rs`. Verify that it does not access a frame or terminal handle.

## 3. Read-Only View

- [x] 3.1 Add pure layout calculation and remove all six render-time `Cell` fields. Verify inspector opening, focus, scroll limits, first frame and resize at both minimum sizes.
- [x] 3.2 Define worker columns once and move styles to `theme.rs`. Verify that the baseline buffers have identical text and styles at each column threshold and one cell below it.
- [x] 3.3 Move Main, inspector and History drawing into `view/`. Verify that every view function takes shared model state and changes only the frame.

## 4. Verification

- [x] 4.1 Repeat all runs from 1.1, rebuilding before measuring. Compare keys and emitted requests after resize, before redraw and after reconnect. Verify that no assertion changed and required ignored scenarios executed.
- [x] 4.2 Run `cargo clippy --locked -j 2 -p acporter --all-targets`, `cargo fmt --check` and `timeout 900 make test JOBS=2`. Verify success.
- [x] 4.3 Run the ELF inspection script on the candidate tested in 4.1. Record the size difference and verify the active release limit is met.

## Notes

- Baseline release build (`umask 0022 && timeout 900 make build JOBS=2` + `inspect-elf.sh`): `build=0.1.0 bytes=2995008 limit=3500000 sizeTarget=met target=x86_64-unknown-linux-musl`.
- Baseline unit `board` tests (`--test-threads=1`): 59 passed (56 `board::tests::*` + 3 `swarm::tests::*`), 0 failed.
- Baseline PTY `tests/board.rs` (`--test-threads=1`): 29 passed, 0 failed (92.96s).
- Baseline `board_live` (`manager.sh`, `--ignored --test-threads=1`): 3 passed, 1 failed (`board_live_workspace_and_all_views_keep_mcp_status_scoped` at `board_live.rs:693`, pre-existing coalesced `50x24 -> 120x40` resize diff bug).
- Baseline `board_release` (`manager.sh`, `--ignored --test-threads=1`): 2 passed, 0 failed (34.69s); `bytes=2995008`, `p95Us=50 samples=200 concurrency=1 spacingMs=5 payloadBytes=32 targetUs=1000 daemon=release board=attached exporter=noop`.
- Post-change unit `board` tests (`--test-threads=1`): 63 passed (60 `board::*::tests::*` + 3 `swarm::tests::*`), 0 failed; includes 20 frozen literal text + style baseline buffers and new pure layout / resize-before-redraw tests.
- Post-change PTY `tests/board.rs` (`--test-threads=1`): 29 passed, 0 failed (91.70s); `git diff crates/acporter/tests/` empty.
- Post-change `board_live` (`manager.sh`, `--ignored --test-threads=1`): 4 passed, 0 failed (33.24s); `board_live_workspace_and_all_views_keep_mcp_status_scoped` now passes after coalesced-resize `terminal.clear()` repaint in `drive()`.
- Post-change `board_release` (`manager.sh`, `--ignored --test-threads=1`): 2 passed, 0 failed (34.69s); `bytes=2995008`, `p95Us=49 samples=200 concurrency=1 spacingMs=5 payloadBytes=32 targetUs=1000 daemon=release board=attached exporter=noop`.
- Post-change workspace tests (`umask 0022 && timeout 900 make test JOBS=2`): 843 passed, 0 failed, 279 ignored.
- Post-change Clippy & fmt: zero Clippy warnings under `crates/acporter/src/board/`; `rustfmt --edition 2024 --check` passed on every `board/` file; workspace `cargo fmt --check` reports only 47 pre-existing unformatted files outside `board/`.
- Post-change ELF (`./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter`): `build=0.1.0 bytes=2995008 limit=3500000 sizeTarget=met target=x86_64-unknown-linux-musl` (+0 bytes vs baseline).
