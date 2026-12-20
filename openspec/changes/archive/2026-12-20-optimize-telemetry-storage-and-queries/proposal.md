# Proposal

## Why

Live daemon telemetry (PID 1628, `0.1.0` / commit `28b6726`, uptime `2.93d`, `3` turns completed) spends `30m 37s` of `31m 21s` total CPU (`97.6%`) inside `telemetry-history` and `15s` inside `telemetry-journal`, serves `history --all` in `1,084 ms`, and peaks at `VmHWM = 92.1 MB` (`VmPeak = 162.1 MB`, cgroup peak `138.1 MB`, swap peak `75.7 MB`). Every `history` query reloads all 14 days of every partition (`22.8 MB`, `266` files) into `serde_json::Value`/`IndexMap` trees, idle heartbeats write `1,264 B/min` of constant zero arrays, and `journal` executes full directory scans (`read_dir` + `lstat`) on every event append and every 1-second idle tick while `events` replay re-opens and re-parses segments up to `2,000` times per page.

## What Changes

- Restrict `history` segment loading to hourly files intersecting the requested minute range, backed by in-memory `Writer` metadata for `latest_start_minute`, `gaps`, and a per-partition bounded `recent_findings` cache (`<= 65m`, preserving `boundary_rev` and legacy partition order) for board feed refreshes; `page_next()` still checks segment retention on disk so external unlinks return `ExpiredCursor`.
- Stream `history` segment files with `BufReader` into compact hand-written `serde::de::Visitor` parsers without materializing full-archive `serde_json::Value`/`IndexMap` trees or `serde_derive` visitor bloat, fast-skipping non-`f ` lines in workspace segments for unfiltered daemon queries outside the cache, and account page-budget byte sizes in a single serialization pass.
- Persist compact backward- and rollback-compatible `v: 1` minute records: emit `m <minute> {"v":1,"overflow":false}` (`<= 40 B` instead of `1,264 B`) for zero heartbeats and omit zero histograms, zero counters, and empty maps on sparse records while preserving `overflow` (always present), `bounds`/`buckets` on populated histograms (`count > 0`), and identical wire responses.
- Trigger `history::Writer::prune()` on recovery, hour rollover, retention expiry, cap pressure and written-byte watermarks instead of sweeping every directory every minute.
- Track retained journal segments and byte totals in `journal::Writer` memory so appends perform O(1) retention checks without per-line `read_dir`/`lstat`; back the queue with a `Mutex<VecDeque<Command>> + Condvar` and configurable `Caps::idle_ceiling` (`60s` prod, short in fake-clock tests) so producer drops wake without waiting for the idle ceiling while healthy idle periods skip 1-second filesystem polls.
- Stream `Journal::replay()` into a compact hand-written `serde::de::Visitor`, skip segments whose verified `max_at_ms < request.from` or whose segment identity lies beyond the frozen prefix, and vet and open each distinct touched segment once per emission phase with bounded simultaneous opens (separate from scan fds) so mid-replay unlink/tamper still fails closed instead of re-opening a file per emitted row (up to `2,000` times per page).

## Capabilities

### New Capabilities

### Modified Capabilities

- `native-telemetry`: Add `Window-bounded compact history storage` for window-bounded hourly reads, compact rollback-compatible v1 minute persistence, rotation/watermark-driven pruning, and bounded query latency and memory.
- `analyst-telemetry-access`: Add `Bounded-cost journal appends and idle sleep` (fast-path append without per-line directory scans, `Condvar` immediate drop wakeup, quiet idle ceiling) and `Bounded replay descriptor reuse` (independent opens with final identity checks with fail-closed tamper/pruning checks).

## Impact

- Code: `crates/acporter/src/telemetry/history.rs`, `crates/acporter/src/telemetry/journal.rs`, and `crates/acporter/src/telemetry/mod.rs`.
- Compatibility: On-disk minute history stays `v: 1` and readable by both current and predecessor parsers; IPC, CLI, MCP, and OTLP wire formats are unchanged.
- Dependencies and binary size: Zero new external crates (`Cargo.lock` unchanged); compact hand-written `serde::de::Visitor`s avoid `serde_derive` monomorphization bloat. Preserves `opt-level = "z"` and the stripped static `x86_64-unknown-linux-musl` size budget strictly below `3,000,000` bytes (`2,872,128` bytes current baseline).
