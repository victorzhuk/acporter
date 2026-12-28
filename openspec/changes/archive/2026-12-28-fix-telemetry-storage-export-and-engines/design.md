# Design

## Context

See `proposal.md` for defect summary. This change coordinates with `fix-session-supervision-and-acp-isolation` only on adding `controller` to `Fact::Fallback` (keeping `supervisor.rs` edits minimal there). Structural module splits (`cursors.rs`, `fs_safe.rs`, `privacy.rs`, `loss.rs`, test extraction) are deferred to `modularize-core-monoliths`.

## Goals / Non-Goals

**Goals:**
- Keep `events` replay healthy across catalog fallbacks and reopened segments.
- Eliminate the `Journal::stop()` AB-BA deadlock and 1,000 Hz prune busy loops.
- Make `history.rs` match `journal.rs`'s symlink/uid/mode/allowlist security bar and fix pagination dead zones.
- Fix OTLP proto3 wire/chunked decoding and `engine.rs` signal/accounting bugs.

**Non-Goals:**
- Extracting shared telemetry submodules or splitting inline tests (handled by `modularize-core-monoliths`).
- Breaking v1 persisted record/event formats for existing valid entries.

## Decisions

### 1. Formalize `"fallback"` in v1 allowlist + align `Accum::line`
- **Choice**: Add `"fallback"` to `EVENT_KINDS`, allowlist fallback reason codes in `OUTCOMES`, validate `fromSource`/`toSource` via `safe_source`/`known_sources`, and thread `controller` on `Fact::Fallback`. Also apply the same allowlist check in `Accum::line` (or skip unprojectable rows consistently at scan time) so future/corrupt entries cannot brick a 3-day window.
- **Rationale**: Preserves observability of fallbacks per user decision while closing the replay outage and unvalidated-source leak.

### 2. Lock-free `Journal::stop()` and backed-off prune timers
- **Choice**: Track `pending_lost` atomically (or release `self.producer` before `queue.wait_space` and stop locking `self.producer` inside `Writer::next_wait()`). Track `prune_retry_at: Option<Instant>` in both `journal.rs` and `history.rs`; when an expired segment fails removal or root validation fails, sleep until backoff deadline (`IDLE_TICK` -> `idle_ceiling`) instead of returning `1 ms`.

### 3. Synchronous journal recovery and true reopened `max_at_ms`
- **Choice**: Call `writer.recover()` synchronously inside `Journal::build` (matching `history.rs:724`). Return the scanned `max_at_ms` from `read_tail()` (or set `bounds_unknown = true` on reopened segments) so `rotate()` never stores partial `VerifiedBounds` after a backward clock step across restart.

### 4. `history.rs` daemon-anchored retention, FS safety, and strict analyst projection
- **Choice**: Check `page_next` expiry against `daemon`'s oldest retained hour (or `min(daemon, partition)`). Fix `fill_page` (`if rows.is_empty()`) and `dense_chunk_indices` (`if used + entry_cost > budget`). Reuse `segment_accepted` / `check_private_dir` / `O_NOFOLLOW | O_NONBLOCK` / `(dev, ino)` across all `history.rs` file ops and `prune_with_reserve` (`is_dir_empty` returns `false` on error). Run full allowlist checks in `parse_minute_body_str`/`parse_finding_str` or `mask_history_for_analyst`.

### 5. OTLP proto3 and chunked HTTP decoding
- **Choice**: Unconditionally emit `as_int` (field 6) in `number_point` and emit `sum` (field 5) whenever `*count > 0` in `histogram_point`. Add a small bounded `Transfer-Encoding: chunked` decoder in `export.rs::post` and truncate fixed bodies to `Content-Length`.

### 6. `engine.rs` `EINTR`, delivery accounting, and `engine_peer` target
- **Choice**: Return `None` on `ErrorKind::Interrupted` and `Some(false)` on non-`EINTR` errors in `poll_writable`. Advance `findings`/`cited`/`finding_times` only after `self.findings.try_send` succeeds. Reset `state.last_sent = 0` on restart and move undrained queued frames from `delivered` to `dropped`/`pending_lost` on teardown. Keep `engine_peer` out of default release installs (build only when explicitly targeted or under test harness).

## Risks / Trade-offs

- [Skipping unprojectable rows in `Accum::line`] -> Emit/log coverage note rather than failing silently, while keeping healthy events readable.
- [Blocking `Journal::build` on `recover()`] -> Matches `history.rs` behavior and finishes before accepting IPC clients; bounded by 3-day/64-MiB retention.
- [Restricting `engine_peer` binary] -> Ensure `crates/acporter/tests/anomaly.rs` continues locating `engine_peer` cleanly via Cargo target/test metadata.
