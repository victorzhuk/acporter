# Tasks

Use existing-service-strict verification with disposable state. Record the revision, commands, scenario results and any blocked checks.
Run affected ignored tests separately under an isolated user manager with a 900-second process deadline, two build jobs and one test thread.
A required skip, failure or timeout blocks acceptance. Preserve the failure evidence and stop before expanding scope.
Verify the combined build against the runtime change, including labeled traffic, idle disconnect and the shared size limit.

## 1. Gate `exec` Handoff

- [x] 1.1 Replace `command.spawn()` + `child.wait()` in `crates/acporter/src/gate.rs` with `CommandExt::exec` after `released(&names)` succeeds (ensuring the duplicated release fd closes on exec and `exec` errors exit 1 with the existing diagnostic). Keep `gate.rs` self-contained so `crates/session/tests/{supervisor,read_only}.rs` continue compiling via `#[path]`.
- [x] 1.2 Audit `crates/acporter/tests/{gate.rs,daemon.rs,telemetry.rs,anomaly.rs}` for any killed-worker exit-code assertion expecting `exitCode: 1, exitStatus: 137/143` (now native `ExecMainCode=killed`, `exitCode: 2, exitStatus: 9/15`) and `exec`-failure exit `1` (`gate_help_after_the_boundary_is_data`). Verify `gate.rs`, `supervisor.rs`, `read_only.rs`, and `anomaly.rs` pass with no extra `acporter gate` process in worker cgroups.

## 2. Event-Driven Manager and Non-Blocking Sweeper

- [x] 2.1 Replace `Manager::run_systemctl` per-call drain threads and `10 ms` sleep loops in `crates/session/src/manager.rs` with single-thread `libc::poll` over nonblocking `stdout`, `stderr`, and `pidfd_open` (falling back to short-slice `try_wait` on `ENOSYS`/`EINVAL`), keeping `OUTPUT_CAP` (4 MiB) and deadline enforcement intact. Add/run unit tests covering deadline expiry, output cap, simultaneous pipe pressure, hangup, pidfd fallback, child cleanup and closed environment.
- [x] 2.2 Switch `Manager::wait_active` polling sleep from fixed `20 ms` to adaptive backoff (`2 ms -> 5 ms -> 10 ms -> 20 ms`), capped at the remaining deadline, and measure cold-start delta on a test worker.
- [x] 2.3 Move session teardowns triggered by `Shared::expire_unclaimed()` and `Supervisor::reap()` off the 1-second daemon sweeper thread onto a bounded reaper worker/pool joined inside `Supervisor::stop(deadline)` (before `collector.stop()`). Keep `Phase::Closing` in `self.sessions` until after `Fact::Closed` emits. Add tests proving a worker ignoring `SIGTERM` does not stall `collector.sample()` or sibling `expire_unclaimed()`, and daemon shutdown waits for in-flight reaps before stopping telemetry. Stop and join the daemon sweeper before telemetry shutdown. Exercise queue saturation, racing adoption, retry and shutdown timeout.

## 3. Non-Breaking Progress Opt-Out and Leading-Edge Thought Coalescing

- [x] 3.1 Keep `pub enum Request` variants and `ipc::hello_reply` non-breaking in `crates/acporter-client/src/{ipc.rs,client.rs}`; add `ipc::hello_reply_with(...)` (advertising `progressOptOut: true`), `Client::progress_opt_out()` (exact boolean `true` check), `Request::frame_with_progress(id, progress)`, `Client::request_with_progress(request, progress)`, and daemon-side `ipc::parse_with_progress` (omitting `"progress"` on wire unless `false` on a supporting daemon). Add unit tests for `true`/non-boolean/absent hello replies and legacy compatibility. Cover explicit true, invalid types and unsupported operations.
- [x] 3.2 Update `daemon.rs` to suppress all `ipc::update` frames (`Thought`, `ToolCall`, `Other`) when `progress == false`, leaving `Started`, `Permission`, terminal replies, and `Observer` (`Fact::ToolCall`) untouched. When `progress == true`, implement leading-edge flush plus trailing coalesce (`150 ms` or `UPDATE_TEXT_CUT`) for `Update::Thought`, flushing synchronously before `ToolCall`, `Other`, `Permission`, or non-cancel terminal replies and dropping buffered thought on cancel. Add daemon tests covering opt-out, coalescing, and a pause after two chunks, multibyte boundaries, timer races with cancel and ID reuse.
- [x] 3.3 Update `crates/acporter/src/mcp.rs` to pass `progress = context.progress_token.is_some()` and `crates/acporter/src/cli.rs` to pass `progress = io::stderr().is_terminal()` via `Client::request_with_progress` (only emitting `"progress": false` when `client.progress_opt_out()` is true). Verify `bridge` and `cli` tests pass and measure IPC frame reduction on a reasoning-chunk fixture.

## 4. Atomic Streaming ACP Telemetry

- [x] 4.1 Add `Collector`-owned per-worker `WorkerAtomics` (`last_activity_ns` and `acp_in_bytes`, `acp_in_frames`, `acp_out_bytes`, `acp_out_frames` `AtomicU64` counters; keeping `Link::Ipc` on `Collector::traffic`) behind `RwLock<HashMap<WorkerId, Arc<WorkerAtomics>>>` in `crates/acporter/src/telemetry/mod.rs` to avoid acquiring the global `Collector::state` lock on every `Fact::Activity` and `Link::Acp` `Transfer` chunk. Flush deltas strictly before `close_minute()`, on `TurnEnded`, on `Closed` (before removing the worker), and on `snapshot()`/`export_batch()`. Keep shared access through each paired update and drain exclusively.
- [x] 4.2 Verify exact wire-byte and frame parity under concurrent interleaved streaming workers (`two_interleaved_workers_match_independent_wire_counts` and snapshot/minute rollup tests). Race final transfers with retirement and rollover, vary snapshot cadence and check partial writes, monotonic activity and overflow.

## 5. FrameReader Cursor, Cancel-Responsive Sleeps, and Minor Cleanups

- [x] 5.1 Convert `FrameReader` in `crates/acporter-client/src/ipc.rs` from `drain(..end)` + `remove(0)` to a cursor-indexed buffer (`head` offset with lazy compaction) preserving exact `MAX_FRAME`, non-UTF-8, and partial-frame timeout behavior. Run all `ipc.rs` unit tests.
- [x] 5.2 Replace sleep-polling loops in `daemon.rs` (`PERMISSION_TICK` -> `Condvar`), `acp.rs` (`WRITE_RETRY` -> `Condvar`/`poll(POLLOUT)` capped at `<= 50 ms` slices for `cancelled()` responsiveness), `supervisor.rs` (`RELEASE_SLICE`/`reap_child` -> `poll(POLLOUT)` capped at `<= 50 ms` slices and `pidfd_open` fallback), `client.rs` (bounded writer wait -> `Condvar`), and `mcp.rs` (`connected_until` -> `Condvar`). Add a test proving `acp_cancel` interrupts a blocked pipe write within `< 200 ms`.
- [x] 5.3 Optimize `body::read()` (`bytes.truncate(filled)`). Identify spawn by decoded operation and tool names. Test escaped names and nested duplicate keys in IPC and MCP, preserving unrelated request behavior. Thread canonical workspace `PathBuf` through `daemon.rs` -> `supervisor.rs` -> `Collector` to eliminate duplicate `fs::canonicalize` calls. Verify `body`, `ipc`, `mcp`, and `daemon` unit tests pass.

## 6. Verification and Release Budget

- [x] 6.1 Run `timeout 900 make test JOBS=2` and verify all workspace tests pass (plus affected ignored live-manager tests for `daemon`, `anomaly`, `board_release` and `telemetry`).
- [x] 6.2 Run `timeout 900 make build JOBS=2`, inspect with `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter` confirming `sizeTarget=met` (`< 3,000,000` bytes), and run `board_release` confirming warm-status p95 `< 1 ms`. Record before/after cold-start ms and streaming IPC frame counts.
