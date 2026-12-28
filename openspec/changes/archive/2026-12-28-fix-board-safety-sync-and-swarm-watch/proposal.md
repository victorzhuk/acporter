# Proposal

## Why

The live board renders raw daemon and connection error strings without control/bidi sanitization (terminal escape injection), drops live peer sends with a false `unconfirmed` warning when a post-reconnect `Peers` reply precedes the first `Snapshot`, teleports controller headers past the viewport back to offset 0, drains only one IPC frame per 250 ms wake (up to 64 s lag), leaks inapplicable key hints during modal confirmations/editors, and leaves terminals corrupted on external `SIGTERM`/`SIGINT`/`SIGHUP`. In `swarm.rs`, `--watch` hot-spins at 100% CPU spawning 3 threads per cycle when `Observe`/`Snapshot` fails post-hello, misses idle broken stdout, and `swarm-setup` rewrites `remote_board.json` non-atomically in place while following intermediate symlinks.

## What Changes

- **Terminal safety and sanitization**: Sanitize and bound all error codes and messages via `clean()` / `clean_bounded()` inside `connect_failed`, `snapshot_refused`, `feed_fault`, and `page_fault` (`board/update.rs`, `board/link.rs`). Install an async-signal-safe `SIGTERM`/`SIGINT`/`SIGHUP` handler in `board/terminal.rs` and `board/mod.rs` so external termination restores raw mode, alternate screen, paste mode, and cursor cleanly.
- **Peer reconnect, `Link::drain`, and modal footers**: Track `connection.instance_confirmed` so the first post-reconnect `Snapshot` adopts the new daemon instance on matching-generation peer bindings instead of dropping `link.peer_send` and raising a false `UNCONFIRMED_WARNING`. Drain all ready frames per in-flight `Op` in a `loop` in `Link::drain`, handle `op.decide` errors explicitly, and remove the redundant `drop(read_op)` warning. Gate `on_main`, `on_peers`, and `on_history` footer hints with `no_modal(model)`.
- **Board layout, History, feed staging, and UX fixes**: Compute explicit table scroll offset in `render_workers` so controller headers past the viewport stay visible. Render `history.page_error`, loading, and offline/stale status in `view/history.rs` and record errors on malformed `parse_page`. Stage multi-page Main findings refreshes until completion/cap, prioritize active `feed_cursor` chains in `due_requests`, and add request deadlines to `Link::feed` and `Link::page`. Prevent `46x10`/`52x10` from rendering 0 worker rows when 2 status lines appear with empty findings. Render `peers.error`/`connect_error` alongside `disconnect_warning`. Prevent repeated `PageUp`/`Left` from re-sending a consumed single-use history cursor. Fix `q`/paste documentation contradictions across `keys.rs`, `help.rs`, `docs/live-board.md`, and `README.md`, and add Attached peers to `live-board`'s `Board key help`.
- **Minor board fixes**: Fix `counts_line` double-counting waiting `idle`/`starting` workers, skip `current_dir()` for `board --all` and reject non-UTF-8 `cwd`, check `findings_focusable()` on filter `Esc`, call `sync_inspector_scroll()` after `f`/`s`/`w`/`o`/`z`/`Z`, compute `hhmmss` via `at % 86_400`, fix `wrapped_line_count`, cap `TextEditor` buffer size, avoid spurious `dirty = true` on `due_requests`, and update `peer_enter_avail` when `detail_overlay` is open.
- **`swarm --watch` and `swarm-setup`**: Add bounded reconnect backoff across all `client = None` paths (including `ObserveEnded`/`SnapshotEnded`/timeout), use `thread::Builder::spawn` + `Client::connect_bounded`, handle `StdinEof` out-of-band without blocking on connect or 256-item channel bursts, and monitor stdout for `POLLERR`/`POLLHUP` when idle. Lock and atomically replace `remote_board.json` via sibling temp file (`O_CREAT | O_EXCL | O_CLOEXEC`, `0o600`, `sync_all`, `rename`), match `ErrorKind::NotFound` on `members.json`, and reject symlinks in intermediate directories under `app`. Reject multiple IDs when `!parsed.roster`, reject malformed snapshots in `Watcher::apply`, clear `self.labels` on instance change, and reject non-UTF-8 `current_exe`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `live-board`: Add sanitized error display, signal-safe exit, full frame draining, modal footer isolation, History error/offline display, staged feed refresh, minimum-height worker preservation, and `Board key help` / `Peer message control` updates.
- `swarm-board-mirror`: Add atomic symlink-safe setup, bounded reconnect backoff, out-of-band EOF / idle broken-pipe exit, and strict `Watcher::apply` / CLI ID validation.

## Impact

- Code: `crates/acporter/src/board/{mod,keys,link,model,terminal,update,editor}.rs`, `crates/acporter/src/board/view/{format,history,layout,main}.rs`, `crates/acporter/src/{swarm,help}.rs`.
- Tests: `crates/acporter/tests/{board,board_live,board_release,swarm}.rs` plus unit tests in `board/*.rs` and `swarm.rs`.
- Docs: `docs/live-board.md`, `README.md`.
- Dependencies: None (`Cargo.lock` unchanged).
