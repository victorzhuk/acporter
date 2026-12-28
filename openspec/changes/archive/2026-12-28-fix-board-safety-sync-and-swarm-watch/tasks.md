# Tasks

## 1. Board Terminal Safety, Errors, Draining, and Footer

- [x] 1.1 Sanitize and bound all error codes and messages with `clean()` / `clean_bounded()` inside `connect_failed`, `snapshot_refused`, `feed_fault`, and `page_fault` (`crates/acporter/src/board/update.rs`, `link.rs`); verify with unit tests asserting ESC/OSC/CSI/bidi sequences are stripped.
- [x] 1.2 Install an async-signal-safe `SIGTERM`/`SIGINT`/`SIGHUP` handler in `crates/acporter/src/board/terminal.rs` and `mod.rs` so external signals exit cleanly through `Screen::drop`; verify with a PTY signal-termination test confirming terminal restoration.
- [x] 1.3 Drain all queued frames per in-flight `Op` in a `loop` inside `Link::drain` (`board/link.rs`), surface `op.decide` failures explicitly, and remove the warning-generating `drop(read_op)`; verify with a burst-queue test draining `Update` + `Permission` + `Ok` in one cycle.
- [x] 1.4 Gate `on_main`, `on_peers`, and `on_history` footer hints with `no_modal(model)` (`crates/acporter/src/board/keys.rs`), and align kill-confirmation docs/help text for `q` and bracketed paste in `keys.rs`, `help.rs`, `docs/live-board.md`, and `README.md`; verify with footer and help unit tests.

## 2. Board Reconnect, Layout, History, and Minor UX Fixes

- [x] 2.1 Add `connection.instance_confirmed` (`board/model.rs`, `update.rs`, `link.rs`) so the first post-reconnect `Snapshot` adopts the new daemon instance on matching-generation peer bindings without dropping `link.peer_send` or raising a false `UNCONFIRMED_WARNING`; render `peers.error`/`connect_error` alongside `disconnect_warning` in `board/view/layout.rs`; verify with a reconnect test transitioning `instance "a1"` -> `"b2"`.
- [x] 2.2 Compute explicit scroll offset from `model.main.worker_cursor` and `viewport` in `render_workers` (`board/view/main.rs`) and keep Workers at height >= 4 when 2 status lines coincide with empty findings (`board/view/layout.rs`); verify with layout/render tests covering below-viewport headers and `46x10`/`52x10`.
- [x] 2.3 Render `history.page_error`, loading, malformed-page errors, and offline/stale status in `board/view/history.rs` and `update.rs`, ignore duplicate `PageUp`/`Left` while `pending_page` is true, stage multi-page Main findings refreshes until completion/cap, prioritize active `feed_cursor` chains in `due_requests`, and add request deadlines to `Link::feed` and `Link::page`; verify with History and feed-staging unit tests.
- [x] 2.4 Fix `counts_line` double-counting waiting `idle`/`starting` workers (`view/main.rs`), skip `current_dir()` for `board --all` and reject non-UTF-8 `cwd` (`board/mod.rs`), check `findings_focusable()` on filter `Esc`, call `sync_inspector_scroll()` after `f`/`s`/`w`/`o`/`z`/`Z`, format `hhmmss` via `at % 86_400` (`view/format.rs`), fix `wrapped_line_count` (`view/layout.rs`), cap `TextEditor` buffer size (`board/editor.rs`), avoid spurious `dirty = true` on `due_requests`, and fix `peer_enter_avail` when `detail_overlay` is open; verify with board unit tests.

## 3. Swarm Watch and Atomic Setup

- [x] 3.1 Funnel every `client = None` transition in `swarm::watch` (`crates/acporter/src/swarm.rs`) through bounded reconnect backoff, use `thread::Builder::spawn` + `Client::connect_bounded`, handle `StdinEof` out-of-band, and exit on idle broken stdout via `POLLERR`/`POLLHUP`; verify with rejected-`Observe`, EOF-under-burst, and broken-stdout tests.
- [x] 3.2 Lock and atomically replace `remote_board.json` via a sibling `0o600` temp file (`O_CREAT | O_EXCL | O_CLOEXEC`, `sync_all`, `rename`), treat only `ErrorKind::NotFound` as absent on `members.json`, and reject symlinks in intermediate directories under `app` (`swarm.rs`); verify with shorter-rewrite, symlink-dir, and `EACCES` tests.
- [x] 3.3 Reject multiple IDs when `!parsed.roster`, reject snapshots lacking a `workers` array in `Watcher::apply`, clear `self.labels` on instance replacement, and reject non-UTF-8 `current_exe` in `swarm.rs`; verify with `swarm` unit and integration tests.

## 4. Verification

- [x] 4.1 Run `umask 0022 && timeout 5m cargo test --locked -j 2 -p acporter --test board --test swarm -- --test-threads=2` plus board/swarm unit tests (and ignored `board_live`/`board_release` tests where supported) confirming all pass.
