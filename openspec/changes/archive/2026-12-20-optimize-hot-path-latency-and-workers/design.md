# Design

## Context

See `proposal.md` - Why for measured cold-start, resident-process, wire-amplification, and locking overhead across `gate.rs`, `manager.rs`, `daemon.rs`, `acp.rs`, `supervisor.rs`, `telemetry/mod.rs`, `ipc.rs`, `client.rs`, `mcp.rs`, `cli.rs`, and `body.rs`. Constraints: zero new external crates (`Cargo.lock` unchanged), `opt-level = "z"`, stripped static `x86_64-unknown-linux-musl` binary strictly below `3,000,000` bytes.

## Goals / Non-Goals

**Goals:**
- Remove ~`2.5 MB` RSS and 1 PID per live worker by `exec`-ing out of `acporter gate`, and restore kernel signal exit attribution.
- Remove `15-40 ms` of sleep-polling and 2 reader threads per `systemctl` call in `manager.rs`.
- Keep the daemon 1-second sweeper responsive during concurrent or slow worker teardowns without racing `collector.stop()`.
- Cut unconsumed IPC progress frames (`Thought`, `ToolCall`, `Other`) to zero when callers lack `progressToken` or a TTY, and coalesce rapid `Update::Thought` bursts without stalling on paused streams.
- Eliminate per-chunk global `Collector::state` lock acquisitions on `Link::Acp` streaming and `FrameReader` double-memmoves.
- Replace fixed-interval polling waits in hot loops with `Condvar`/`poll(2)` while preserving prompt cancellation.

**Non-Goals:**
- Replacing `systemctl` with direct `org.freedesktop.systemd1` D-Bus protocol (keep as follow-up only if fork overhead still dominates after `poll(2)` removes sleeps).
- Changing `minute_tools`, `Collector::reload()`, `board` `Demand::Feed`, or idle client wakeups (covered in `fix-runtime-gaps-and-client-hygiene`).
- Changing the `release-musl` `opt-level = "z"` profile.

## Decisions

### 1. `acporter gate` `CommandExt::exec`
In `crates/acporter/src/gate.rs`, after `released(&names)` succeeds (containment checks already completed before the release pipe write), build the `Command` with `env_clear()`, filtered env, and overlay values, then call `command.exec()` instead of `spawn()` + `wait()`.
- Duplicated release pipe fd in `released()` must stay `O_CLOEXEC` (or be dropped before `exec`) so the worker never inherits it.
- Systemd retains the unit's original `ExecStart` for `Manager::owned_units()` ownership verification.
- On `exec` failure, print the same `gate: cannot start ...` error and exit `1` (preserving `gate_help_after_the_boundary_is_data`).
- Because `gate` is no longer between systemd and the worker, `SIGKILL`/`SIGTERM` delivery records `ExecMainCode=killed` and the real signal number (`exitCode: 2, exitStatus: 9/15`) instead of `exit(128 + sig)` (`exitCode: 1, exitStatus: 137/143`). Audit `tests/daemon.rs`, `tests/telemetry.rs`, and `tests/anomaly.rs` for any killed-worker exit-code assertion expecting `1/137|143`.
- Both `crates/session/tests/supervisor.rs` and `crates/session/tests/read_only.rs` include `gate.rs` via `#[path]`, so keeping `gate.rs` free of new binary-crate dependencies keeps them compiling cleanly.

### 2. Single-thread `poll(2)` in `Manager::run_systemctl` + adaptive `wait_active`
Replace the two spawned pipe-draining threads and `10 ms` `try_wait` loop in `crates/session/src/manager.rs`:
- Set `stdout` and `stderr` nonblocking, open a `pidfd` for the child via `libc::syscall(libc::SYS_pidfd_open, pid, 0)` when supported (falling back to short `poll` timeout + `try_wait` on `ENOSYS`/`EINVAL`), and multiplex `[stdout, stderr, pidfd]` in a single `libc::poll` call bounded by `deadline`.
- Enforce the existing `OUTPUT_CAP` (4 MiB) and deadline semantics identically. Drain both streams fairly through hangup, recompute time after interruptions and kill and reap on failure.
- In `wait_active`, start polling at `2 ms`, ramping `2 -> 5 -> 10 -> 20 ms` (capped at remaining deadline).
- Alternative considered: direct D-Bus client to `org.freedesktop.systemd1`. Deferred to keep zero new dependencies and stay comfortably below the 3 MB binary cap; removing sleeps and thread spawns captures most of the cold-start gain first.

### 3. Off-sweeper teardown in `daemon.rs` and `supervisor.rs`
- In `Shared::expire_unclaimed()` and `Supervisor::reap()`, claim due sessions under lock (transitioning `Phase` to `Closing` or `Claim::Reaped` tombstone before releasing lock so no double-close or adoption race can occur), then dispatch teardown onto a bounded reaper worker/pool.
- Keep the `Phase::Closing` entry inside `self.sessions` until **after** `Fact::Closed` is emitted, and stop and join the sampling thread before draining the pool. Join the bounded reaper pool inside `Supervisor::stop(deadline)` (before `daemon.rs` invokes `collector.stop()`) so shutdown can never close journal/history while teardown threads are mid-flight.
- Reserve capacity before claiming work or retain retryable pending ownership on saturation. Keep expired claims ineligible for adoption. Preserve `RetryClose` and never block the sweeper on enqueue. Bound shutdown by one deadline, fence late callbacks on timeout and report failure. `collector.sample()` continues ticking every 1 second even when a worker ignores `SIGTERM`.

### 4. Non-breaking `progressOptOut` capability and leading-edge `Thought` coalescing
- Keep `pub enum Request` variants (`Spawn`, `Send`) and the existing 6-argument `pub fn hello_reply(...)` unchanged so external `acporter-client` Rust consumers keep compiling with zero breaking changes.
- Add `ipc::hello_reply_with(...)` (or `Capabilities` struct with `hello_reply` delegating) advertising `"progressOptOut": true`.
- Add `Client::progress_opt_out(&self) -> bool` (exact `== Some(&Value::Bool(true))` check), `Request::frame_with_progress(&self, id: u64, progress: bool) -> String`, and `Client::request_with_progress(&self, request: Request, progress: bool) -> Result<Op, Failure>`. The client negotiates before encoding. Emit `"progress": false` only for Spawn and Send when `progress == false` and the daemon advertised `progressOptOut: true`.
- Add daemon-side `ipc::parse_with_progress` (or parallel metadata return) defaulting `progress` to `true` when omitted, keeping `ipc::parse` intact. Reject non-booleans and fields on unrelated operations.
- `stdio-bridge` passes `progress = context.progress_token.is_some()`.
- `cli.rs` passes `progress = io::stderr().is_terminal()`.
- When `progress == false`, `IpcSink` suppresses **all** `ipc::update` frames (`Thought`, `ToolCall`, `Other`), because neither tokenless `mcp.rs` nor non-TTY `cli.rs` consumes `ToolCall` updates either. `Started`, `Permission`, terminal replies, answer assembly, and `Observer` (`Fact::ToolCall`) remain completely intact.
- When `progress == true`, `IpcSink` uses **leading-edge flush + trailing coalesce** for `Update::Thought`: emit the first thought chunk after idle immediately (avoiding synchronous-callback stall if the worker pauses for seconds), then coalesce subsequent chunks up to `150 ms` or `UPDATE_TEXT_CUT` chars, flushing synchronously before any `ToolCall`, `Other`, `Permission`, or non-cancel terminal frame (and dropping buffered thought on cancel). Start a timer at the first buffered character. Serialize its flush with writes and invalidate it on cancellation or completion. Split before the 256-character boundary to preserve each update's existing capped text. `Update::Message` stays suppressed on IPC just as today.

### 5. Atomic per-worker `last_activity` and `Link::Acp` transfer counters
- Scope `WorkerAtomics` strictly to `Link::Acp` and `last_activity_ns` (`daemon.rs` `Collector::traffic(Link::Ipc, ...)` has no `WorkerId` for `Status`, `Claim`, pre-start `Spawn`, `Unclassified`, or unresolved `Send`/`Close`; IPC is already quiet once `progressOptOut` + thought coalescing land).
- Maintain a `Collector`-owned `worker_atomics: RwLock<HashMap<WorkerId, Arc<WorkerAtomics>>>` populated at `Fact::Starting` (shared access on the hot path):
  - `last_activity_ns: AtomicU64` (monotonic nanos since daemon `Instant` epoch, `0` = none).
  - `acp_in_bytes`, `acp_in_frames`, `acp_out_bytes`, `acp_out_frames`: `AtomicU64` (`Ordering::Relaxed`).
- Hold shared access through each transfer's byte and frame updates. Take exclusive access for a consistent drain and retirement. Use one lock order and monotonic maximum for activity.
- Drain before minute rollover, turn end, close, snapshots and export. Retain labels through the final drain. Track sample counts for overflow independently of flush frequency. Never publish a transfer into a detached counter.
- Preserves exact directional byte/frame counts and observer-independence without breaking the external `Observer` trait or taking the global `Collector::state` lock per ACP chunk.

### 6. `FrameReader` cursor, cancel-responsive sleeps, and gated `repeated_key`
- `FrameReader` (`crates/acporter-client/src/ipc.rs`): add `head: usize`, track `scanned` relative to `head`, slice `&self.buffer[self.head..end]` once into `String::from_utf8(slice.to_vec())`, advance `self.head = end + 1`, and reset `head = 0; buffer.clear()` when `head == buffer.len()` (or `copy_within` when `head >= buffer.len() / 2` and unread bytes prevent `MAX_FRAME` growth).
- Replace sleep-polling loops:
  - `daemon.rs` `IpcSink::decide`: replace `thread::sleep(PERMISSION_TICK)` with a `Condvar` notified by `Connection::decision`, `Connection::cancel`, `Connection::kill`, and `op.abort`.
  - `acp.rs` `lock_frame`/`lock_receiver`: replace `WRITE_RETRY` sleeps with a `Condvar`; `write_frame` waits on `poll(POLLOUT)` capped at `<= 50 ms` slices so the polled `cancelled: &dyn Fn() -> bool` closure interrupts wedged writes promptly.
  - `supervisor.rs` `write_all`: use `poll(POLLOUT)` capped at `<= 50 ms` slices (or `RELEASE_SLICE`/deadline, whichever is smaller); `reap_child`: use `pidfd_open` + `poll` when available with `try_wait` backoff fallback.
  - `client.rs` `write_frame` bounded wait & `mcp.rs` `connected_until`: replace `5 ms`/`50 ms` sleeps with `Condvar` waiters bounded by `deadline`. Use readiness for socket backpressure. Recheck predicates under the mutex and bound waits for cancellation sources without notifications.
- Minor allocations/syscalls:
  - `body::read()` (`crates/session/src/body.rs`): call `bytes.truncate(filled)` instead of `bytes[..filled].to_vec()`.
  - `repeated_key()` (`crates/acporter-client/src/ipc.rs`): retain duplicate detection for decoded spawn operations. Raw substring checks miss escaped names and misclassify unrelated text. Preserve nested key validation and non-spawn behavior.
  - Thread already-canonicalized workspace `PathBuf` through `daemon.rs` -> `supervisor.rs` -> `Collector` instead of calling `fs::canonicalize` 3-4 times per request.

## Risks / Trade-offs

- **Killed-worker exit codes change under `gate exec`** -> Native `ExecMainCode=killed` (`exitCode: 2, exitStatus: 9/15`) replaces `exit(128 + sig)` (`exitCode: 1, exitStatus: 137/143`). Audit `tests/daemon.rs`, `tests/telemetry.rs`, `tests/anomaly.rs`, and `tests/gate.rs` explicitly during implementation.
- **`pidfd_open` unavailable on older kernels** -> Fallback to short `poll` slices + `try_wait` when `pidfd_open` fails with `ENOSYS`/`EINVAL`.
- **Shutdown race with off-sweeper teardowns** -> Keep `Phase::Closing` in `self.sessions` until after `Fact::Closed` emits and join the bounded reaper pool inside `Supervisor::stop(deadline)` before `collector.stop()`.
- **`POLLOUT` ignoring polled `cancelled()`** -> Capping `poll(POLLOUT)` slices at `<= 50 ms` guarantees prompt `acp_cancel` response even on a wedged worker pipe.
- **Leading-edge thought coalescing delaying trailing chunks** -> Emit first chunk immediately so paused streams never stall; flush trailing buffer synchronously before `ToolCall`, `Other`, `Permission`, or non-cancel terminal frame, and drop on cancel.
- **Binary size budget** -> Avoid extra `serde_derive` visitors; verify stripped static musl binary with `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter` (`< 3,000,000` bytes).
- **Cross-change overlap with `fix-runtime-gaps-and-client-hygiene`** -> Atomic `Link::Acp` traffic flushing carries `(agent, controller)` from `worker_context` so labeled minute traffic in the runtime change composes cleanly.
