# Proposal

## Why

A single catalog agent fallback currently bricks all matching `events` queries for up to 3 days because `Fact::Fallback` emits `kind: "fallback"` and fault codes absent from `journal.rs`'s `EVENT_KINDS`/`OUTCOMES` allowlists. `Journal::stop()` has a deterministic AB-BA deadlock when the 256-entry queue is full, both `journal.rs` and `history.rs` spin in 1,000 Hz filesystem-scanning loops when expired segments cannot be deleted, `engine.rs::poll_writable` inverts `EINTR` (killing anomaly engines on `SIGHUP`), reopened journal segments poison `VerifiedBounds`, `history.rs` rejects valid idle-workspace continuations and truncates dense-minute pages silently, `history.rs` lacks `O_NOFOLLOW`/uid/mode checks and full analyst field allowlisting, and `export.rs` breaks proto3 `oneof`/`optional` zeros and `Transfer-Encoding: chunked` HTTP/1.1 replies.

## What Changes

- **Formalize `"fallback"` in v1 journal/events**: Add `"fallback"` to `EVENT_KINDS`, allowlist fallback fault/reason codes in `OUTCOMES`, sanitize `fromSource`/`toSource` via `safe_source`/`known_sources`, thread `controller` from `supervisor.rs` through `Fact::Fallback`, project cleanly in `journal.rs::project_event`, and align `Accum::line` validation with `project_event` so unrecognized rows never brick an entire query window.
- **Deadlock-free journal stop and prune backoff**: Decouple `self.producer` from `CommandQueue::wait_space` in `Journal::stop()` / `Writer::next_wait()`. Back off `Writer::next_wait` (`journal.rs`) and `Writer::next_expiry_wait` (`history.rs`) when expired segments fail removal or root validation fails instead of waking every 1 ms. Run `Writer::recover()` synchronously in `Journal::build` before spawning the writer thread.
- **Journal bounds and replay budget**: Compute true `max_at_ms` in `read_tail()` (or mark reopened segments `bounds_unknown = true`) so `rotate()` cannot poison `VerifiedBounds`. Include fixed `events` wrapper bytes in `Journal::replay`, raise `PAGE_RESERVE` for modern MCP envelope plus `ID_LIMIT`, cap `safe_source` length, use `saturating_add` in `Accum::line`, and clean dead `Writer::rolled_back` / `QueueState::closed`.
- **History pagination, merging, health, and filesystem security**: Check `page_next` retention against the daemon partition (or earliest across `{daemon, partition}`) rather than exclusively `w-<key>/`. Fix dense-minute page-budget dead zone (`rows.is_empty()`) and `dense_chunk_indices` overshoot (`used + entry_cost > budget`). Enforce `O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK`, `uid`, `mode & 0o077 == 0`, `(dev, ino)` match, size/`WORKSPACE_CAP` bounds, and `partition_accepted` across `register`, `load_workspaces`, `scan_partition` truncation, `prune_with_reserve` (`is_dir_empty` returning `false` on error), and segment opens. Merge duplicate `(minute, bucket)` records, mark `heartbeats` only for `(None, None, None, false)`, reset `health.state = "ok"` when `lost.is_empty()`, push `repaired_gap` before returning write errors, clamp `offline` gap `from` to the 14-day retention floor, keep `recent_findings` hour-ordered, and report `History::register` drops.
- **Analyst allowlist and collector accounting**: Validate disk-loaded `agent`, `controller`, `detector`, `rule`, `outcomes`, `tools`, and `evidence` keys in `history.rs` / `mask_history_for_analyst`; apply `safe_agent`/`safe_controller` in `Fact::Starting`; prevent live `observe` overtaking pending gaps on `Full`; fix `Collector::submit_record` lower bound, `gap_written` reset, and `flush_loss` duplicate `history_lost`; gate `state.loops.tool_call` on `active_turn == Some(turn)`; increment `coverage_tools` beyond `TURN_TOOL_KEYS`; fix `Row::Zero` keys; drop dead `CollectorRuntime.controllers`; shut down `export_loop` cleanly.
- **OTLP exporter fixes**: Always serialize `NumberDataPoint.as_int` (field 6, even when `0`) and `HistogramDataPoint.sum` (field 5, whenever `count > 0`); decode `Transfer-Encoding: chunked` and truncate to `Content-Length`; reject port `0` in `parse_endpoint`.
- **Anomaly engine and bridge/CLI parity**: Fix inverted `EINTR` in `engine.rs::poll_writable`. Only record `state.findings`/`cited`/`finding_times` when `try_send` succeeds. Reset `state.last_sent = 0` on restart and account undrained queued frames on teardown. Fix detached threads/`End::Input`/`stderr_thread.join()`. Check `fcntl` in `engine_peer.rs` and avoid shipping `engine_peer` as a prod binary. In `analyst.rs`/`telemetry_bridge.rs`, add `"unknown_workspace"` to `read_code`, map `ConnectError::Refused` via `read_code`, reject empty `cwd: ""`, fix `"non-negative span"` text, reject inverted `from > to` on `history`, sanitize map keys in `analyst::pairs`, avoid double `to_string()`, and check `emit()` errors.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `native-telemetry`: Add fallback observation allowlist, history filesystem hardening, record merging, accurate `page_next`/budgeting, collector accounting fixes, and complete OTLP proto3 + chunked HTTP encoding.
- `analyst-telemetry-access`: Add allowlisted analyst history and fallback replay, event budget accounting, bridge/CLI parity, deadlock-free `Journal::stop()`, prune backoff, synchronous recovery, and safe reopened `VerifiedBounds`.
- `anomaly-engines`: Fix `EINTR` handling, finding/delivery accounting, restart `last_sent` reset, teardown lifecycle, and `engine_peer` packaging.

## Impact

- Code: `crates/acporter/src/telemetry/{mod,journal,history,engine,detect,export}.rs`, `crates/acporter/src/{analyst,telemetry_bridge}.rs`, `crates/acporter/src/bin/engine_peer.rs`, `crates/acporter-client/src/ipc.rs` (`PAGE_RESERVE`), `crates/session/src/supervisor.rs` (`Fact::Fallback` controller field).
- Tests: `crates/acporter/tests/{telemetry,telemetry_bridge,anomaly}.rs` plus unit tests in `telemetry/*.rs`.
- Docs: `docs/{native-telemetry,telemetry-access,anomaly-engines}.md`.
- Dependencies: None (`Cargo.lock` unchanged).
