# Design

## Context

See `proposal.md` for defect summary. All changes stay inside `crates/acporter/src/board/`, `crates/acporter/src/swarm.rs`, `crates/acporter/src/help.rs`, `docs/live-board.md`, and `README.md`. Helper deduplication and per-frame caching refactors are deferred to `modularize-core-monoliths`.

## Goals / Non-Goals

**Goals:**
- Prevent terminal escape/bidi injection from any error string and restore terminals on external signals.
- Eliminate peer reconnect drop races, `Link::drain` 1-frame-per-250 ms latency, header viewport jumps, modal footer leakage, and `46x10` 0-worker layouts.
- Make `swarm --watch` backoff/EOF/broken-stdout behavior and `swarm-setup` atomic file writes sound.

**Non-Goals:**
- Extracting shared `render_scrollable_pane` / `split_pane` / `TextEditor::handle_key` helpers (tracked in `modularize-core-monoliths`).
- Changing board key bindings or daemon wire schemas.

## Decisions

### 1. Error sanitization at Model boundaries and bounded signal wake in `board`
- **Choice**: Sanitize and bound daemon and connection errors before storage. For `SIGTERM`, `SIGINT`, and `SIGHUP`, set an atomic exit flag in the signal handler. Check the flag during `drive()` and around bounded terminal polls. Exit through `Screen::drop` to restore terminal state.

### 2. `connection.instance_confirmed` for peer reconnects
- **Choice**: Add `instance_confirmed: bool` to `ConnectionState` (cleared in `connected()`, set in `apply_snapshot`). On the first snapshot after reconnect (`!instance_confirmed`), re-stamp `PeerBinding`s matching `control_generation` with `parsed.instance` instead of calling `peers_instance_replaced()` and clearing `link.peer_send`.
- **Rationale**: Preserves live in-flight peer sends on restarted daemons while still clearing genuinely obsolete bindings from prior daemon instances/generations.

### 3. Exhaustive `Link::drain`, feed staging, and `render_workers` offset
- **Choice**: Loop `op.next(Duration::ZERO)` until `Ok(None)` or terminal frame in every `Link::drain` arm and propagate `op.decide` failures visibly. Buffer multi-page Main findings into a staging `Vec` swapped on chain completion/cap, prioritize active `feed_cursor` continuations in `due_requests`, and attach deadlines to `Link::feed` and `Link::page`. Compute `TableState::offset` directly from `model.main.worker_cursor` and `viewport` (rendering headers with explicit non-reversed style).

### 4. `swarm --watch` uniform backoff and out-of-band EOF/stdout monitoring
- **Choice**: Route reconnects through bounded backoff and reset it only after a valid snapshot. Run `Client::connect_bounded` on a spawned thread and poll the wake pipe while it connects. Keep at most one serialized document pending. Use nonblocking partial writes and poll writable stdout, `POLLERR`/`POLLHUP`, and the wake pipe so stdin EOF can cancel a blocked write.

### 5. Atomic `swarm-setup` updates
- **Choice**: Validate the anchor directory chain without writes before creating sidecar directories or opening the advisory lock. Recheck under the lock and reject symlinks on every path component under `app`. Create missing directories with mode `0700`. Treat only `ErrorKind::NotFound` as absent for `members.json`. Write each JSON file to a sibling `O_CREAT | O_EXCL | O_CLOEXEC` `0o600` temp file and sync it before publication. Publish an absent file without replacing a concurrent destination. Atomically rename the temp file over an owned board definition.

## Risks / Trade-offs

- [Draining 256 queued updates in one `drive()` tick] -> Capped at `UPDATE_QUEUE_CAP` (256), finishing in microseconds without stalling keyboard input.
- [Waiting to swap staged Main findings until pagination ends] -> Existing complete findings stay visible on screen during refresh and survive mid-chain faults intact.
- [Backpressured stdout] -> Keep the unfinished document until stdout is writable or the watch exits. Restore inherited stdout flags before waiting.
