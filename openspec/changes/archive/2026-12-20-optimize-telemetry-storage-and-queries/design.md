# Design

## Context

See `proposal.md` - Why for the live measurements on PID 1628. Three code paths dominate telemetry CPU, memory, latency, and disk:

1. `history::Scopes::load` (`crates/acporter/src/telemetry/history.rs`) calls `fs::read` on every hourly `seg-*.jsonl` in `daemon/` and all workspace partitions, parses every line into `serde_json::Value` (backed by `IndexMap` because `preserve_order` is enabled), scans `data.findings` linearly twice per minute, and serializes rows/findings twice (cost measurement and final JSON reply). `board --all` polls this every 10 s.
2. `MinuteBody::to_record_json` writes all four `BOUNDS` arrays and zero `[0; 16]` histograms even on idle daemon heartbeats (`1,264 B/min`, `15 MB` over 14 days for zeros). `history::Writer::prune` runs on every minute rollover (`mod.rs`).
3. `journal::Writer::append` calls `self.prune(now, size)` on every event line (`read_dir` + `symlink_metadata` per segment), `IDLE_TICK = 1s` repeats `prune()` forever while idle, and `Journal::replay` parses every line in all segments into `Value` and then calls `read_line_at` (full `lstat` + `open` + `fstat` + `seek` + `read` + `close` + JSON re-parse) for every emitted row (up to `2,000` opens per page).

Constraints: no new external crates (`Cargo.lock` unchanged), `opt-level = "z"`, stripped static `x86_64-unknown-linux-musl` binary strictly below `3,000,000` bytes (`2,872,128` bytes current baseline, `~128 KB` headroom).

## Goals / Non-Goals

**Goals:**
- Reduce 60-minute `history --all` latency on a 14-day retained archive from `1,084 ms` to `< 50 ms` and cut peak RSS from `92 MB` toward steady-state (`< 20 MB`).
- Eliminate idle `telemetry-history` and `telemetry-journal` filesystem polling and CPU churn while waking immediately on producer loss.
- Shrink idle heartbeat storage by >30x (`1,264 B` -> `<= 40 B`) while keeping 100% rollback compatibility with predecessor `v: 1` readers.
- Eliminate per-row segment re-opens during `Journal::replay` while preserving mid-replay tamper detection.

**Non-Goals:**
- Replacing JSONL with SQLite or a binary database (would break rollback compatibility, add dependencies, and increase binary size).
- Changing IPC/CLI/MCP/OTLP wire schemas.
- Fixing `Collector::reload()` or `board` `Demand::Feed` cursor bugs (covered in `fix-runtime-gaps-and-client-hygiene`).

## Decisions

### 1. Compact `v: 1` minute records (rollback-compatible)
`MinuteBody::parse` already accepts missing optional keys and defaults them to zero/empty; it reads `v == 1` and `load_partition` treats `value.get("overflow").is_some()` as `counters: true`.
- Emit `m <minute> {"v":1,"overflow":false}` (`<= 40 B`) when a heartbeat/minute body is all zero (keeping `source`, `agent`, `controller` only when `Some`).
- `"overflow"` MUST always be emitted (even when `false`) so `load_partition` continues classifying the record as carrying analyst counters (`counters: true`).
- On non-empty records, omit zero numeric counters (`turns`, `promptBytes`, `answerBytes`, `workersStarted`, `workersClosed`), zero arrays (`rejections`, `backpressure`, `decisions`), empty maps (`outcomes`, `tools`), zero `coverage`, zero `traffic` directions, and empty histograms (`count == 0`).
- Populated histograms (`count > 0`) MUST retain both `"bounds"` and `"buckets"` because predecessor `Hist::parse` drops histograms missing them.
- Alternative considered: introducing a `v: 2` record prefix (`h <minute>` = `12 B`). Rejected because predecessor binaries reject unknown record prefixes on rollback, whereas compact `v: 1` saves 97% (`1,264 B` -> `<= 40 B`) with zero rollback hazard.

### 2. Window-bounded `Scopes::load_range` + in-memory `Writer` metadata
Add lightweight state in `history::Writer` populated during `recover()` and updated on `write_record()` and `prune()`:
- `latest_start_minute: Option<u64>` (replaces scanning all `s` records across 14 days to classify `zero` vs `uncovered`).
- Do NOT cache `oldest_hours`: `oldest_segment_hour` is only called in `page_next()`, never on the write or prune hot path, and keeping the disk check preserves `HistoryError::ExpiredCursor` when a segment is removed externally (`cursor_is_bound_to_scope_filter_and_retention`).
- `gaps: BTreeMap<Partition, Vec<(u64, u64, &'static str)>>` (multi-hour `offline`, `storage`, and `truncated` gaps stored in an earlier hourly file `from / 60` remain visible to queries against later hours without loading out-of-window segments).
- `recent_findings: BTreeMap<Partition, VecDeque<FindingEntry>>` capped by minute (`>= now_minute - 65`) and total count (bounded, e.g., `2048` entries; overflows fall back to disk scan for that range). Keeping entries per `Partition` with `rev: Option<u64>` preserves both `boundary_rev` frozen cursors (`continuation_freezes_visibility_against_late_appends`, `loss_recovery_respects_a_frozen_cursor`) and legacy `Scopes::sources()` ordering (daemon first, then workspaces sorted by key, each in stored order). Track complete ranges per partition. Invalidate partial minutes on eviction and treat unknown coverage as a miss. Bind cached data to verified private segments. Update all metadata after successful appends, including loss recovery and tail repair. Invalidate stale entries on removal, replacement or clock rollback. Rebuild on recovery.

For disk reads in `fill_page`:
- Load only hourly files in `[stop / 60 ..= resume.minute / 60]`.
- For unfiltered `Daemon` queries with verified complete cache coverage, skip loading workspace partitions altogether (only load `daemon/` heartbeat rows).
- For unfiltered `Daemon` queries outside `recent_findings` (including partial coverage), still open in-window workspace segments, but fast-skip any line not starting with `b"f "` (skipping `m`/`s`/`g` with zero JSON parsing) so historical workspace findings are never dropped.
- Filtered daemon queries require matching workspace counters even on a findings cache hit. Workspace queries retain daemon coverage and findings. Use one source per range to avoid duplicate rows.
- Stream files through `BufReader` and hand-written `serde::de::Visitor` parsers. Bound line buffers and preserve malformed-line and torn-tail handling.
- Index findings by minute for page sizing. Emit selected entries in partition and stored order, retaining dense-minute skip positions and the frozen revision.
- Format each emitted `Row` and `PageFinding` once into its JSON `String`, compute `ipc::page_bytes(&encoded)` on that string, and assemble the reply from pre-serialized strings.

Alternative considered: keeping an in-memory index of all 14 days of `MinuteBody`. Rejected because 14 days of active workspaces would bloat steady RSS far past the current `1 MB` anon baseline.

### 3. Watermark-driven `history::Writer::prune()`
Move `prune()` out of the per-minute `close_minute()` caller path:
- Run `prune()` on startup `recover()`, whenever `hour` advances in `write_record()` (`24x/day` idle instead of `1,440x/day`), or when cumulative bytes written since the last prune reach a watermark (e.g., `1 MiB`).
- Track retained bytes across all partitions. Check projected size including newline and repair records before each write. Cap pressure overrides the watermark. Deduct only confirmed deletions and reconcile partial writes before retry. Record loss if space remains insufficient.
- Schedule expiry by wall clock independently of successful writes. Recalculate on clock changes. Keep `History::prune()` available for explicit tests/calls.

### 4. In-memory segment inventory + `Condvar`-backed quiet `journal::Writer`
Maintain `segments: Vec<(u64, PathBuf, u64)>` (`(name_ms, path, len)`) and `retained_bytes: u64` inside `journal::Writer`, initialized during `recover()` and updated on `open_segment()`, `append()`, and `prune()`.
- Fast path in `append()`: check rotation (`now / HOUR_MS != active.stamp_ms / HOUR_MS` or rollback) and cap (`retained_bytes + size > caps.journal_bytes`). Check retention expiry even under continuous traffic. When none fires, skip `prune()` completely (zero `read_dir` and zero `lstat` per line).
- Still re-check `root` metadata before opening a new segment or running `prune()`, preserving unsafe-directory/symlink rejection.
- Replace `sync_channel::recv_timeout` with a bounded `Mutex<VecDeque<Command>> + Condvar` queue so enqueue and queue-full producer drops (`pending_lost > 0`) both notify the writer immediately without waiting for a timer.
- Notify on every source of pending loss, including oversized lines. Guard the wake predicate and queue under the same mutex. Keep storage I/O outside it. Preserve sequence order, shutdown drain and a bounded retry interval for blocked gap writes.
- Add `idle_ceiling: Duration` to `Caps` (`60s` in `Caps::PRODUCTION`, short e.g. `<= 100 ms` or `1s` in `start_for_test`) so fake-`Clock` tests (`the_active_segment_ages_out_while_idle`) never hang waiting 60 real seconds.
- In `serve()`, wait via `Condvar::wait_timeout` for the earliest of: `IDLE_TICK (1s)` only when `self.pending_gap.is_some()` or producer loss is pending, next retention expiry (`oldest_ms + retention_ms - now`), or `self.caps.idle_ceiling`.
- Clock jumps backward or external directory replacement are still checked on rotation, segment open and the safety ceiling even when traffic is continuous. Reconcile actual lengths after partial writes.

### 5. Bounded emission descriptors and window skip in `Journal::replay()`
- Maintain per-segment timestamp bounds `HashMap<u64, (u64, u64)>` (`min_at_ms..=max_at_ms`) shared with replay for verified closed segments. Bind bounds to private file identity, size and modification metadata. Invalidate on changes and include gap timestamps. For each page, skip `seg_i` above `prefix.0` and skip `seg_i` below `request.from` only when its verified `max_at_ms < request.from` (falling back to scanning unknown legacy segments so clock rollbacks can never hide rows).
- Group selected offsets by segment, open one private file at a time independently of the scan and restore candidate order before byte budgeting. Retain bounded projections only. Preserve the prefix byte fence, cursor position, remaining match count and exact row costs.
- Compare scan and emission file identities, ownership and mode. Validate offsets, lengths, newlines and selected content against the scan. Recheck paths before returning a page. Allow append-only growth past the frozen prefix. Reject removal, replacement, truncation or changed selected rows with the existing cursor or storage error.
- Count gap coverage before filters. Preserve null loss, tie ordering, typed projection and controller validation from `fix-runtime-gaps-and-client-hygiene`.
- Decode lines during `scan_segment` via a compact hand-written `serde::de::Visitor` (`atMs`, `kind`, `instance`, `seq`, `workspace`, `source`, `agent`, `controller`, `worker`, `measure.lost`) instead of building a full `serde_json::Value` (`IndexMap`) per line or `#[derive(Deserialize)]`.

## Risks / Trade-offs

- **Predecessor `MinuteBody::parse` compatibility** -> Dedicated round-trip unit test feeds every compact record variant through the exact predecessor `Value`-based parser (`v: 1`, `overflow` key presence, missing defaults, `bounds`/`buckets` when `count > 0`).
- **Cached `recent_findings` drift or order mismatch** -> Single daemon owns the telemetry directory (`Endpoint` flock); per-partition `VecDeque<FindingEntry>` retains `rev` and matches `Scopes::sources()` order, falls back to disk on any coverage miss, and clears/rebuilds on `recover()` and `prune()`.
- **External unlink between cursor pages** -> Keeping `oldest_segment_hour` uncached in `page_next()` preserves exact `ExpiredCursor` behavior with zero hot-path cost.
- **Dynamic `journal` idle timeout delaying drops or hanging fake-`Clock` tests** -> `Condvar` notify on queue-full drop wakes without a periodic poll, and `Caps::idle_ceiling` keeps `start_for_test` fast.
- **Binary size growth** -> Hand-written `serde::de::Visitor`s avoid `serde_derive` monomorphization bloat; stripped musl binary measured with `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter` must stay strictly below `3,000,000` bytes.
- **Gap visibility after window-bounded load** -> Store all parsed `(from, to, reason)` gaps per partition in `Writer::gaps` on recovery and append/prune so multi-hour gaps originating before `stop / 60` always classify overlapping minutes accurately.
- **Clock rollback in `journal` segment skipping** -> Never skip a segment solely from its filename `ms < from` without a verified `max_at_ms < from`; fall back to scanning unknown segments.
